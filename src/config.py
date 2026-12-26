"""Configuration models and YAML source catalog loader."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ConfigDict, Field, field_validator

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_CATALOG_PATH = PROJECT_ROOT / "config" / "source_catalog.yaml"
DEFAULT_DB_PATH = PROJECT_ROOT / "data" / "warehouse.duckdb"
DEFAULT_REPORTS_DIR = PROJECT_ROOT / "reports"
DEFAULT_SQL_VIEWS_PATH = PROJECT_ROOT / "sql" / "analytics_views.sql"


class OperatingConditionTolerance(BaseModel):
    model_config = ConfigDict(extra="forbid")

    load_kn_rel: float = Field(gt=0.0, le=1.0)
    pressure_psi_rel: float = Field(gt=0.0, le=1.0)
    temp_c_abs: float = Field(gt=0.0)


class ReconciliationConfig(BaseModel):
    model_config = ConfigDict(extra="forbid")

    fuzzy_match_threshold: float = Field(ge=0.5, le=1.0)
    fuzzy_auto_accept_threshold: float = Field(ge=0.5, le=1.0)
    operating_condition_tolerance: OperatingConditionTolerance
    drift_tolerance_pct: float = Field(gt=0.0)


class SourceConfig(BaseModel):
    model_config = ConfigDict(extra="ignore")

    name: str
    description: str
    file_path: str
    staging_table: str
    normalized_table: str
    clean_table: str
    primary_keys: list[str]
    refresh_sla_hours: int = Field(gt=0)
    expected_columns: list[str]
    required_columns: list[str]
    column_mapping: dict[str, str]
    data_types: dict[str, str]
    unit_specs: dict[str, str] = Field(default_factory=dict)
    null_thresholds: dict[str, float] = Field(default_factory=dict)
    bounds: dict[str, tuple[float, float]] = Field(default_factory=dict)
    allowed_values: dict[str, list[str]] = Field(default_factory=dict)

    @field_validator("bounds", mode="before")
    @classmethod
    def _validate_bounds(cls, value: Any) -> Any:
        if not isinstance(value, dict):
            return value
        converted: dict[str, tuple[float, float]] = {}
        for k, v in value.items():
            if len(v) != 2 or float(v[0]) > float(v[1]):
                raise ValueError(f"Invalid bounds for {k}: {v}")
            converted[k] = (float(v[0]), float(v[1]))
        return converted

    def resolve_file_path(self, base_dir: Path | None = None) -> Path:
        root = base_dir or PROJECT_ROOT
        path = Path(self.file_path)
        return path if path.is_absolute() else root / path


class SourceCatalog(BaseModel):
    model_config = ConfigDict(extra="ignore")

    schema_version: str
    pipeline_name: str
    as_of_date: date
    canonical_units: dict[str, str]
    reconciliation: ReconciliationConfig
    sources: dict[str, SourceConfig]


def load_catalog(catalog_path: Path | None = None) -> SourceCatalog:
    """Load and validate config/source_catalog.yaml using Pydantic v2."""
    path = catalog_path or DEFAULT_CATALOG_PATH
    if not path.exists():
        raise FileNotFoundError(f"Source catalog not found: {path}")
    with path.open("r", encoding="utf-8") as fh:
        raw = yaml.safe_load(fh)
    if not isinstance(raw, dict):
        raise ValueError(f"Expected YAML mapping in {path}, got {type(raw).__name__}")
    return SourceCatalog.model_validate(raw)

