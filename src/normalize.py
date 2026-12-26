"""Config-driven schema standardization, SKU normalization, and unit conversion with provenance.

Column names and source units are resolved dynamically from ``config/source_catalog.yaml``
(``column_mapping`` and ``unit_specs``), so renaming CSV columns or changing supported
engineering units requires only a YAML edit — no Python code changes.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import date
from typing import Any, Callable

import duckdb
import pandas as pd
from pydantic import BaseModel, ConfigDict, ValidationError, field_validator

from src.config import SourceCatalog, SourceConfig

logger = logging.getLogger(__name__)

# Exact physical unit conversion constants
BAR_TO_PSI_FACTOR = 14.5037738
KPA_TO_PSI_FACTOR = 0.145037738
MPA_TO_PSI_FACTOR = 145.037738
N_TO_KN_FACTOR = 0.001
LBF_TO_KN_FACTOR = 0.0044482216
MI_TO_KM_FACTOR = 1.609344

_SKU_CLEAN_RE = re.compile(r"[^A-Z0-9]+")
_VERSION_NUM_RE = re.compile(r"\d+")


@dataclass(frozen=True)
class UnitConverter:
    """Definition of a single physical unit conversion with provenance metadata."""

    from_unit: str
    to_unit: str
    factor: float | None
    rule: str
    fn: Callable[[float], float]


def bar_to_psi(bar: float) -> float:
    """Convert pressure from bar to psi."""
    return round(float(bar) * BAR_TO_PSI_FACTOR, 4)


def n_to_kn(newtons: float) -> float:
    """Convert force from Newtons (N) to kilonewtons (kN)."""
    return round(float(newtons) * N_TO_KN_FACTOR, 4)


def f_to_c(fahrenheit: float) -> float:
    """Convert temperature from Fahrenheit (F) to Celsius (C)."""
    return round((float(fahrenheit) - 32.0) * 5.0 / 9.0, 4)


def k_to_c(kelvin: float) -> float:
    """Convert temperature from Kelvin (K) to Celsius (C)."""
    return round(float(kelvin) - 273.15, 4)


# Registry keyed by (from_unit_lower, to_unit_lower)
UNIT_CONVERTERS: dict[tuple[str, str], UnitConverter] = {
    # Force -> kN
    ("kn", "kn"): UnitConverter("kN", "kN", 1.0, "identity (kN -> kN)", lambda v: round(float(v), 4)),
    ("n", "kn"): UnitConverter("N", "kN", N_TO_KN_FACTOR, "N / 1000.0 -> kN", n_to_kn),
    ("lbf", "kn"): UnitConverter(
        "lbf", "kN", LBF_TO_KN_FACTOR, f"lbf * {LBF_TO_KN_FACTOR} -> kN",
        lambda v: round(float(v) * LBF_TO_KN_FACTOR, 4),
    ),
    # Pressure -> psi
    ("psi", "psi"): UnitConverter("psi", "psi", 1.0, "identity (psi -> psi)", lambda v: round(float(v), 4)),
    ("bar", "psi"): UnitConverter("bar", "psi", BAR_TO_PSI_FACTOR, f"bar * {BAR_TO_PSI_FACTOR} -> psi", bar_to_psi),
    ("kpa", "psi"): UnitConverter(
        "kPa", "psi", KPA_TO_PSI_FACTOR, f"kPa * {KPA_TO_PSI_FACTOR} -> psi",
        lambda v: round(float(v) * KPA_TO_PSI_FACTOR, 4),
    ),
    ("mpa", "psi"): UnitConverter(
        "MPa", "psi", MPA_TO_PSI_FACTOR, f"MPa * {MPA_TO_PSI_FACTOR} -> psi",
        lambda v: round(float(v) * MPA_TO_PSI_FACTOR, 4),
    ),
    # Temperature -> C
    ("c", "c"): UnitConverter("C", "C", 1.0, "identity (C -> C)", lambda v: round(float(v), 4)),
    ("f", "c"): UnitConverter("F", "C", None, "(F - 32) * 5/9 -> C", f_to_c),
    ("k", "c"): UnitConverter("K", "C", None, "K - 273.15 -> C", k_to_c),
    # Distance -> km
    ("km", "km"): UnitConverter("km", "km", 1.0, "identity (km -> km)", lambda v: round(float(v), 2)),
    ("mi", "km"): UnitConverter(
        "mi", "km", MI_TO_KM_FACTOR, f"mi * {MI_TO_KM_FACTOR} -> km",
        lambda v: round(float(v) * MI_TO_KM_FACTOR, 2),
    ),
}


def get_unit_converter(from_unit: str, to_unit: str) -> UnitConverter:
    """Resolve a registered converter for (from_unit, to_unit) case-insensitively."""
    key = (from_unit.strip().lower(), to_unit.strip().lower())
    converter = UNIT_CONVERTERS.get(key)
    if converter is None:
        supported = sorted({f"{a}->{b}" for a, b in UNIT_CONVERTERS})
        raise ValueError(
            f"Unsupported unit conversion '{from_unit}' -> '{to_unit}'. "
            f"Supported conversions: {', '.join(supported)}"
        )
    return converter


def _build_canonical_lookup(source: SourceConfig, required_keys: list[str]) -> dict[str, str]:
    """Invert ``source.column_mapping`` ({raw_col: canonical_col} -> {canonical_col: raw_col})."""
    lookup: dict[str, str] = {}
    for raw_col, canonical_col in source.column_mapping.items():
        if canonical_col in lookup:
            raise ValueError(
                f"[{source.name}] Duplicate canonical target '{canonical_col}' in column_mapping "
                f"(mapped from both '{lookup[canonical_col]}' and '{raw_col}')"
            )
        lookup[canonical_col] = raw_col

    missing = [key for key in required_keys if key not in lookup]
    if missing:
        raise ValueError(
            f"[{source.name}] Missing required canonical mapping(s) {missing} in "
            f"config/source_catalog.yaml column_mapping. "
            f"Found canonical targets: {sorted(lookup.keys())}"
        )
    return lookup


def _resolve_source_unit(source: SourceConfig, raw_col: str, default_unit: str) -> str:
    return str(source.unit_specs.get(raw_col, default_unit)).strip()


def normalize_sku(raw_sku: str) -> str:
    """Canonicalize messy SKU strings (trim, uppercase, normalize delimiters)."""
    if raw_sku is None:
        return ""
    cleaned = _SKU_CLEAN_RE.sub("-", raw_sku.strip().upper())
    return cleaned.strip("-")


def parse_semver_tuple(version: str | None) -> tuple[int, ...]:
    """Parse version strings like 'v2.4' or 'v2.10.1' into comparable integer tuples."""
    if not version:
        return (0,)
    nums = [int(match) for match in _VERSION_NUM_RE.findall(str(version))]
    return tuple(nums) if nums else (0,)


def _clean_optional_str(value: Any) -> str | None:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    text = str(value).strip()
    return text if text != "" else None


def _parse_float(value: Any) -> float | None:
    text = _clean_optional_str(value)
    if text is None:
        return None
    return float(text)


def _parse_date(value: Any) -> date | None:
    text = _clean_optional_str(value)
    if text is None:
        return None
    return date.fromisoformat(text)


class BenchRowModel(BaseModel):
    """Pydantic v2 validator for a single bench_tests row."""

    model_config = ConfigDict(extra="ignore")

    record_id: str
    raw_sku: str
    batch_id: str
    event_date: date
    load_orig_value: float
    pressure_orig_value: float
    temp_orig_value: float
    cycles: float

    @field_validator("record_id", "raw_sku", "batch_id", mode="before")
    @classmethod
    def _non_empty(cls, v: Any) -> str:
        text = _clean_optional_str(v)
        if text is None:
            raise ValueError("missing required string value")
        return str(v)


class SimRowModel(BaseModel):
    """Pydantic v2 validator for a single sim_exports row."""

    model_config = ConfigDict(extra="ignore")

    record_id: str
    raw_sku: str
    sim_version: str
    event_date: date
    load_orig_value: float
    pressure_orig_value: float
    temp_orig_value: float
    cycles: float

    @field_validator("record_id", "raw_sku", "sim_version", mode="before")
    @classmethod
    def _non_empty(cls, v: Any) -> str:
        text = _clean_optional_str(v)
        if text is None:
            raise ValueError("missing required string value")
        return str(v)


class FieldClaimRowModel(BaseModel):
    """Pydantic v2 validator for a single field_claims row."""

    model_config = ConfigDict(extra="ignore")

    record_id: str
    raw_sku: str
    event_date: date
    mileage_km: float
    failure_mode: str
    severity: str

    @field_validator("record_id", "raw_sku", "failure_mode", "severity", mode="before")
    @classmethod
    def _non_empty(cls, v: Any) -> str:
        text = _clean_optional_str(v)
        if text is None:
            raise ValueError("missing required string value")
        return str(v)


def _classify_validation_error(err: ValidationError) -> tuple[str, str]:
    details = []
    has_missing = False
    for item in err.errors():
        loc = ".".join(str(part) for part in item.get("loc", ()))
        msg = item.get("msg", "validation error")
        err_type = item.get("type", "")
        if "missing" in msg.lower() or "none_not_allowed" in err_type or item.get("input") in ("", None):
            has_missing = True
        details.append(f"{loc}: {msg}")
    code = "MISSING_REQUIRED_VALUE" if has_missing else "INVALID_DATA_TYPE"
    return code, "; ".join(details)


def _extract_raw_payload(row: dict[str, Any], meta_cols: set[str]) -> dict[str, Any]:
    return {k: v for k, v in row.items() if k not in meta_cols}


def _safe_float(value: Any) -> float | None:
    try:
        return _parse_float(value)
    except (TypeError, ValueError):
        return None


def _normalize_measurement_source(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    source_name: str,
    run_id: str,
    extra_canonical_field: str,
    row_model: type[BenchRowModel] | type[SimRowModel],
) -> pd.DataFrame:
    """Dynamically normalize a measurement source (bench_tests or sim_exports) via YAML config."""
    src = catalog.sources[source_name]
    col_map = _build_canonical_lookup(
        src,
        required_keys=[
            "record_id",
            "raw_sku",
            extra_canonical_field,
            "event_date",
            "load_orig_value",
            "pressure_orig_value",
            "temp_orig_value",
            "cycles",
        ],
    )

    target_load_unit = catalog.canonical_units.get("load", "kN")
    target_pressure_unit = catalog.canonical_units.get("pressure", "psi")
    target_temp_unit = catalog.canonical_units.get("temperature", "C")

    load_conv = get_unit_converter(
        _resolve_source_unit(src, col_map["load_orig_value"], target_load_unit),
        target_load_unit,
    )
    pressure_conv = get_unit_converter(
        _resolve_source_unit(src, col_map["pressure_orig_value"], target_pressure_unit),
        target_pressure_unit,
    )
    temp_conv = get_unit_converter(
        _resolve_source_unit(src, col_map["temp_orig_value"], target_temp_unit),
        target_temp_unit,
    )

    provenance = {
        "load": {"from": load_conv.from_unit, "to": load_conv.to_unit, "factor": load_conv.factor},
        "pressure": {
            "from": pressure_conv.from_unit,
            "to": pressure_conv.to_unit,
            "factor": pressure_conv.factor,
        },
        "temp": {"from": temp_conv.from_unit, "to": temp_conv.to_unit, "formula": temp_conv.rule},
    }
    provenance_json = json.dumps(provenance, separators=(",", ":"))
    any_conversion = (
        load_conv.from_unit.lower() != load_conv.to_unit.lower()
        or pressure_conv.from_unit.lower() != pressure_conv.to_unit.lower()
        or temp_conv.from_unit.lower() != temp_conv.to_unit.lower()
    )

    stg_df = conn.execute(
        f'SELECT * FROM "{src.staging_table}" WHERE _run_id = ? ORDER BY CAST(_raw_row_number AS BIGINT)',
        [run_id],
    ).fetchdf()

    meta_cols = {"_run_id", "_ingested_at", "_source_file", "_raw_row_number", "_raw_row_hash"}
    out_rows: list[dict[str, Any]] = []

    raw_id_col = col_map["record_id"]
    raw_sku_col = col_map["raw_sku"]
    raw_extra_col = col_map[extra_canonical_field]
    raw_date_col = col_map["event_date"]
    raw_load_col = col_map["load_orig_value"]
    raw_pressure_col = col_map["pressure_orig_value"]
    raw_temp_col = col_map["temp_orig_value"]
    raw_cycles_col = col_map["cycles"]

    for row in stg_df.to_dict(orient="records"):
        raw_payload = _extract_raw_payload(row, meta_cols)
        raw_sku = str(row.get(raw_sku_col, ""))
        norm_sku = normalize_sku(raw_sku)
        parse_err_code: str | None = None
        parse_err_detail: str | None = None

        load_orig = _safe_float(row.get(raw_load_col))
        pressure_orig = _safe_float(row.get(raw_pressure_col))
        temp_orig = _safe_float(row.get(raw_temp_col))
        cycles_val = _safe_float(row.get(raw_cycles_col))
        event_date_str = _clean_optional_str(row.get(raw_date_col))
        extra_val = str(row.get(raw_extra_col, "")).strip()

        try:
            validated = row_model(
                record_id=row.get(raw_id_col),
                raw_sku=row.get(raw_sku_col),
                **{extra_canonical_field: row.get(raw_extra_col)},
                event_date=_clean_optional_str(row.get(raw_date_col)),
                load_orig_value=_clean_optional_str(row.get(raw_load_col)),
                pressure_orig_value=_clean_optional_str(row.get(raw_pressure_col)),
                temp_orig_value=_clean_optional_str(row.get(raw_temp_col)),
                cycles=_clean_optional_str(row.get(raw_cycles_col)),
            )
            event_date_str = validated.event_date.isoformat()
            load_orig = validated.load_orig_value
            pressure_orig = validated.pressure_orig_value
            temp_orig = validated.temp_orig_value
            cycles_val = validated.cycles
            extra_raw = getattr(validated, extra_canonical_field).strip()
            extra_val = extra_raw.lower() if extra_canonical_field == "sim_version" else extra_raw
        except ValidationError as exc:
            parse_err_code, parse_err_detail = _classify_validation_error(exc)

        load_kn = load_conv.fn(load_orig) if load_orig is not None else None
        pressure_psi = pressure_conv.fn(pressure_orig) if pressure_orig is not None else None
        temp_c = temp_conv.fn(temp_orig) if temp_orig is not None else None

        out_rows.append(
            {
                "run_id": run_id,
                "source_name": source_name,
                "record_id": str(row.get(raw_id_col, "")).strip(),
                "raw_sku": raw_sku,
                "normalized_sku": norm_sku,
                extra_canonical_field: extra_val,
                "event_date": event_date_str,
                "load_kn": load_kn,
                "pressure_psi": pressure_psi,
                "temp_c": temp_c,
                "cycles": cycles_val,
                "load_orig_value": load_orig,
                "load_orig_unit": load_conv.from_unit,
                "load_conversion_factor": load_conv.factor,
                "load_conversion_rule": load_conv.rule,
                "pressure_orig_value": pressure_orig,
                "pressure_orig_unit": pressure_conv.from_unit,
                "pressure_conversion_factor": pressure_conv.factor,
                "pressure_conversion_rule": pressure_conv.rule,
                "temp_orig_value": temp_orig,
                "temp_orig_unit": temp_conv.from_unit,
                "temp_conversion_formula": temp_conv.rule,
                "unit_conversion_applied": any_conversion,
                "unit_provenance_json": provenance_json,
                "parse_error_code": parse_err_code,
                "parse_error_detail": parse_err_detail,
                "_raw_row_hash": str(row["_raw_row_hash"]),
                "_source_file": str(row["_source_file"]),
                "_raw_row_number": int(row["_raw_row_number"]),
                "_ingested_at": str(row["_ingested_at"]),
                "raw_payload_json": json.dumps(raw_payload, sort_keys=True, separators=(",", ":")),
            }
        )

    df = pd.DataFrame(out_rows)
    _write_normalized_table(conn, src.normalized_table, df, run_id)
    logger.info("[%s] Normalized %d rows into %s", source_name, len(df), src.normalized_table)
    return df


def normalize_bench_tests(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    run_id: str,
) -> pd.DataFrame:
    """Normalize staged bench_tests rows using config/source_catalog.yaml."""
    return _normalize_measurement_source(
        conn=conn,
        catalog=catalog,
        source_name="bench_tests",
        run_id=run_id,
        extra_canonical_field="batch_id",
        row_model=BenchRowModel,
    )


def normalize_sim_exports(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    run_id: str,
) -> pd.DataFrame:
    """Normalize staged sim_exports rows using config/source_catalog.yaml."""
    return _normalize_measurement_source(
        conn=conn,
        catalog=catalog,
        source_name="sim_exports",
        run_id=run_id,
        extra_canonical_field="sim_version",
        row_model=SimRowModel,
    )


def normalize_field_claims(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    run_id: str,
) -> pd.DataFrame:
    """Normalize staged field_claims rows using config/source_catalog.yaml."""
    src = catalog.sources["field_claims"]
    col_map = _build_canonical_lookup(
        src,
        required_keys=[
            "record_id",
            "raw_sku",
            "event_date",
            "mileage_km",
            "failure_mode",
            "severity",
        ],
    )

    target_mileage_unit = catalog.canonical_units.get("mileage", "km")
    mileage_conv = get_unit_converter(
        _resolve_source_unit(src, col_map["mileage_km"], target_mileage_unit),
        target_mileage_unit,
    )

    stg_df = conn.execute(
        f'SELECT * FROM "{src.staging_table}" WHERE _run_id = ? ORDER BY CAST(_raw_row_number AS BIGINT)',
        [run_id],
    ).fetchdf()

    meta_cols = {"_run_id", "_ingested_at", "_source_file", "_raw_row_number", "_raw_row_hash"}
    out_rows: list[dict[str, Any]] = []

    raw_id_col = col_map["record_id"]
    raw_sku_col = col_map["raw_sku"]
    raw_date_col = col_map["event_date"]
    raw_mileage_col = col_map["mileage_km"]
    raw_mode_col = col_map["failure_mode"]
    raw_severity_col = col_map["severity"]

    for row in stg_df.to_dict(orient="records"):
        raw_payload = _extract_raw_payload(row, meta_cols)
        raw_sku = str(row.get(raw_sku_col, ""))
        norm_sku = normalize_sku(raw_sku)
        parse_err_code: str | None = None
        parse_err_detail: str | None = None

        mileage_orig = _safe_float(row.get(raw_mileage_col))
        event_date_str = _clean_optional_str(row.get(raw_date_col))
        failure_mode = str(row.get(raw_mode_col, "")).strip().upper()
        severity = str(row.get(raw_severity_col, "")).strip().upper()

        try:
            validated = FieldClaimRowModel(
                record_id=row.get(raw_id_col),
                raw_sku=row.get(raw_sku_col),
                event_date=_clean_optional_str(row.get(raw_date_col)),
                mileage_km=_clean_optional_str(row.get(raw_mileage_col)),
                failure_mode=row.get(raw_mode_col),
                severity=row.get(raw_severity_col),
            )
            event_date_str = validated.event_date.isoformat()
            mileage_orig = validated.mileage_km
            failure_mode = validated.failure_mode.strip().upper()
            severity = validated.severity.strip().upper()
        except ValidationError as exc:
            parse_err_code, parse_err_detail = _classify_validation_error(exc)

        mileage_km = mileage_conv.fn(mileage_orig) if mileage_orig is not None else None

        out_rows.append(
            {
                "run_id": run_id,
                "source_name": "field_claims",
                "record_id": str(row.get(raw_id_col, "")).strip(),
                "raw_sku": raw_sku,
                "normalized_sku": norm_sku,
                "event_date": event_date_str,
                "mileage_km": mileage_km,
                "mileage_orig_unit": mileage_conv.from_unit,
                "failure_mode": failure_mode,
                "severity": severity,
                "parse_error_code": parse_err_code,
                "parse_error_detail": parse_err_detail,
                "_raw_row_hash": str(row["_raw_row_hash"]),
                "_source_file": str(row["_source_file"]),
                "_raw_row_number": int(row["_raw_row_number"]),
                "_ingested_at": str(row["_ingested_at"]),
                "raw_payload_json": json.dumps(raw_payload, sort_keys=True, separators=(",", ":")),
            }
        )

    df = pd.DataFrame(out_rows)
    _write_normalized_table(conn, src.normalized_table, df, run_id)
    logger.info("[field_claims] Normalized %d rows into %s", len(df), src.normalized_table)
    return df


def _write_normalized_table(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
    df: pd.DataFrame,
    run_id: str,
) -> None:
    if df.empty:
        return
    conn.register("_tmp_norm_df", df)
    try:
        exists = conn.execute(
            """
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_schema = 'main' AND table_name = ?
            """,
            [table_name],
        ).fetchall()[0][0]
        if not exists:
            conn.execute(f'CREATE TABLE "{table_name}" AS SELECT * FROM _tmp_norm_df')
        else:
            conn.execute(f'DELETE FROM "{table_name}" WHERE run_id = ?', [run_id])
            conn.execute(f'INSERT INTO "{table_name}" SELECT * FROM _tmp_norm_df')
    finally:
        conn.unregister("_tmp_norm_df")


def normalize_all_sources(
    conn: duckdb.DuckDBPyConnection,
    catalog: SourceCatalog,
    run_id: str,
) -> dict[str, pd.DataFrame]:
    """Run normalization and unit conversion for all three engineering sources."""
    return {
        "bench_tests": normalize_bench_tests(conn, catalog, run_id),
        "sim_exports": normalize_sim_exports(conn, catalog, run_id),
        "field_claims": normalize_field_claims(conn, catalog, run_id),
    }
