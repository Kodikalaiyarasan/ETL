"""Shared pytest fixtures for pipeline unit and integration tests."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from src.config import SourceCatalog, load_catalog
from src.generate_data import generate_all


@pytest.fixture
def catalog() -> SourceCatalog:
    """Load the repository source catalog."""
    return load_catalog()


@pytest.fixture
def synthetic_workspace(tmp_path: Path) -> Path:
    """Create a temporary workspace with generated messy CSV datasets."""
    raw_dir = tmp_path / "data" / "raw"
    generate_all(output_dir=raw_dir, seed=42, as_of=date(2026, 12, 24))
    return tmp_path

