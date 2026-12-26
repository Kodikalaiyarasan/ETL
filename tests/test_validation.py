"""Unit tests for schema drift detection, ingestion hashing, and DQ validation."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from src.config import SourceCatalog
from src.ingest import SchemaDriftError, compute_row_hash, ingest_source, validate_source_schema


def test_compute_row_hash_is_deterministic() -> None:
    a = {"run_id": "BT-1", "load_kn": "8.5"}
    b = {"load_kn": "8.5", "run_id": "BT-1"}
    c = {"run_id": "BT-1", "load_kn": "8.6"}
    assert compute_row_hash(a) == compute_row_hash(b)
    assert compute_row_hash(a) != compute_row_hash(c)


def test_validate_source_schema_fails_loudly_on_missing_column(catalog: SourceCatalog) -> None:
    src = catalog.sources["bench_tests"]
    broken_cols = [c for c in src.expected_columns if c != "cycles_to_fail"]
    with pytest.raises(SchemaDriftError, match="cycles_to_fail"):
        validate_source_schema(broken_cols, src)


def test_validate_source_schema_warns_or_fails_on_extra_column(catalog: SourceCatalog) -> None:
    src = catalog.sources["field_claims"]
    extra_cols = list(src.expected_columns) + ["dealer_region"]

    # Non-strict mode allows ingestion while reporting extra column drift
    missing, extra = validate_source_schema(extra_cols, src, strict_extra_columns=False)
    assert missing == []
    assert extra == ["dealer_region"]

    # Strict mode raises loudly
    with pytest.raises(SchemaDriftError, match="dealer_region"):
        validate_source_schema(extra_cols, src, strict_extra_columns=True)


def test_ingest_source_aborts_on_broken_csv(tmp_path: Path, catalog: SourceCatalog) -> None:
    bad_csv = tmp_path / "data" / "raw" / "bench_tests.csv"
    bad_csv.parent.mkdir(parents=True)
    bad_csv.write_text("run_id,tire_sku,batch_id\nBT-1,TR-101-A,B1\n", encoding="utf-8")

    conn = duckdb.connect(":memory:")
    try:
        with pytest.raises(SchemaDriftError):
            ingest_source(
                conn=conn,
                source=catalog.sources["bench_tests"],
                run_id="run_broken",
                base_dir=tmp_path,
            )
    finally:
        conn.close()

