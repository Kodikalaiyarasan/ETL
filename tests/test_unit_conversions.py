"""Unit tests for unit conversions, SKU normalization, and Pydantic row validation."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from src.normalize import (
    BAR_TO_PSI_FACTOR,
    BenchRowModel,
    FieldClaimRowModel,
    SimRowModel,
    bar_to_psi,
    f_to_c,
    n_to_kn,
    normalize_sku,
    parse_semver_tuple,
)


def test_bar_to_psi_accuracy() -> None:
    assert bar_to_psi(0.0) == 0.0
    assert bar_to_psi(1.0) == pytest.approx(BAR_TO_PSI_FACTOR, abs=1e-4)
    assert bar_to_psi(2.5) == pytest.approx(36.2594, abs=1e-3)


def test_n_to_kn_accuracy() -> None:
    assert n_to_kn(0.0) == 0.0
    assert n_to_kn(1000.0) == 1.0
    assert n_to_kn(12450.0) == pytest.approx(12.45, abs=1e-6)


def test_f_to_c_accuracy() -> None:
    assert f_to_c(32.0) == 0.0
    assert f_to_c(212.0) == 100.0
    assert f_to_c(-40.0) == -40.0
    assert f_to_c(149.0) == pytest.approx(65.0, abs=1e-4)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("TR-101-A", "TR-101-A"),
        ("  tr-101-a  ", "TR-101-A"),
        ("tr_102_a", "TR-102-A"),
        ("TR  103  B", "TR-103-B"),
        ("--tr--204_hd--", "TR-204-HD"),
        ("", ""),
    ],
)
def test_normalize_sku(raw: str, expected: str) -> None:
    assert normalize_sku(raw) == expected


def test_parse_semver_tuple_ordering() -> None:
    versions = ["v1.2", "v2.10", "v2.4", "v1.11", "v2.5"]
    ordered = sorted(versions, key=parse_semver_tuple)
    assert ordered == ["v1.2", "v1.11", "v2.4", "v2.5", "v2.10"]


def test_pydantic_models_reject_missing_and_bad_types() -> None:
    with pytest.raises(ValidationError):
        BenchRowModel(
            record_id="BT-1",
            raw_sku="TR-101-A",
            batch_id="B1",
            event_date="2025-05-01",
            load_orig_value=8.5,
            pressure_orig_value=2.4,
            temp_orig_value=60.0,
            cycles="",  # invalid float
        )

    with pytest.raises(ValidationError):
        SimRowModel(
            record_id="SIM-1",
            raw_sku="",  # empty required string
            sim_version="v2.4",
            event_date="2025-06-01",
            load_orig_value=8500.0,
            pressure_orig_value=35.0,
            temp_orig_value=145.0,
            cycles=45000.0,
        )

    with pytest.raises(ValidationError):
        FieldClaimRowModel(
            record_id="CLM-1",
            raw_sku="TR-101-A",
            event_date="not-a-date",
            mileage_km=12000.0,
            failure_mode="SIDEWALL_CRACK",
            severity="HIGH",
        )

