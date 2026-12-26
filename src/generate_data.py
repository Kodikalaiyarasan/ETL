"""Synthetic R&D engineering dataset generator.

Generates three realistic, intentionally messy CSV datasets inside data/raw/:
  1. bench_tests.csv   - Physical endurance test-bench logs
  2. sim_exports.csv   - Finite-element virtual simulation exports
  3. field_claims.csv  - Field warranty and failure reports
"""

from __future__ import annotations

import argparse
import csv
import logging
import random
from datetime import date, timedelta
from pathlib import Path

from src.config import PROJECT_ROOT

logger = logging.getLogger(__name__)

# Master tire SKU engineering catalog:
# (sku, base_load_kn, base_pressure_bar, base_temp_c, base_cycles, launch_date)
SKU_MASTER: list[tuple[str, float, float, float, int, date]] = [
    ("TR-101-A", 8.5, 2.4, 62.0, 48000, date(2025, 1, 15)),
    ("TR-102-A", 9.2, 2.6, 65.0, 52000, date(2025, 2, 10)),
    ("TR-103-B", 10.5, 2.8, 70.0, 44500, date(2025, 3, 5)),
    ("TR-104-B", 7.8, 2.3, 58.0, 61000, date(2025, 4, 1)),
    ("TR-105-C", 11.4, 3.0, 74.0, 39000, date(2025, 5, 12)),
    ("TR-106-C", 8.0, 2.5, 60.0, 55000, date(2025, 6, 8)),
    ("TR-201-EV", 12.2, 3.2, 68.0, 46000, date(2025, 7, 20)),
    ("TR-202-EV", 12.8, 3.1, 71.0, 43000, date(2025, 8, 14)),
    ("TR-203-HD", 14.5, 4.2, 78.0, 36000, date(2025, 9, 1)),
    ("TR-204-HD", 15.2, 4.5, 80.0, 34000, date(2025, 10, 10)),
    ("TR-301-AW", 9.6, 2.7, 55.0, 58500, date(2025, 11, 2)),
    ("TR-302-AW", 9.0, 2.5, 52.0, 60500, date(2025, 12, 1)),
    ("TR-401-LT", 11.8, 3.6, 72.0, 41500, date(2026, 1, 12)),
    ("TR-402-LT", 12.5, 3.8, 75.0, 40000, date(2026, 2, 18)),
    ("TR-501-SP", 7.4, 2.2, 82.0, 32000, date(2026, 3, 25)),
]

BAR_TO_PSI = 14.5037738
C_TO_F = lambda c: c * 9.0 / 5.0 + 32.0  # noqa: E731

FAILURE_MODES = [
    "TREAD_SEPARATION",
    "SIDEWALL_CRACK",
    "BEAD_UNSEATING",
    "UNEVEN_WEAR",
    "PUNCTURE_BELT_DAMAGE",
    "HEAT_BLISTER",
]
SEVERITIES = ["LOW", "MEDIUM", "HIGH", "CRITICAL"]


def _write_csv(path: Path, fieldnames: list[str], rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def generate_bench_tests(rng: random.Random) -> list[dict[str, object]]:
    """Generate physical test-bench CSV rows with a few realistic anomalies."""
    rows: list[dict[str, object]] = []
    run_counter = 1

    for sku, load_kn, pressure_bar, temp_c, cycles, launch_date in SKU_MASTER:
        n_runs = rng.randint(4, 6)
        for batch_idx in range(n_runs):
            run_id = f"BT-{run_counter:04d}"
            run_counter += 1
            test_dt = launch_date + timedelta(days=rng.randint(1, 90))
            batch_id = f"B{test_dt.year}{test_dt.month:02d}-{rng.randint(1, 4):02d}"

            # Slight SKU casing/whitespace noise on a small subset
            sku_val = sku
            if rng.random() < 0.08:
                sku_val = f"  {sku.lower()} "

            rows.append(
                {
                    "run_id": run_id,
                    "tire_sku": sku_val,
                    "batch_id": batch_id,
                    "test_date": test_dt.isoformat(),
                    "load_kn": round(load_kn * rng.uniform(0.95, 1.05), 2),
                    "pressure_bar": round(pressure_bar * rng.uniform(0.96, 1.04), 3),
                    "temp_c": round(temp_c + rng.uniform(-3.0, 3.0), 1),
                    "cycles_to_fail": int(cycles * rng.uniform(0.90, 1.12)),
                }
            )

    # Inject 2 exact duplicates
    exact_dup_1 = dict(rows[2])
    exact_dup_2 = dict(rows[10])
    rows.extend([exact_dup_1, exact_dup_2])

    # Inject 1 conflicting duplicate run_id
    conflict = dict(rows[5])
    conflict["cycles_to_fail"] = int(conflict["cycles_to_fail"]) + 18500
    conflict["batch_id"] = "B202699-ERR"
    rows.append(conflict)

    # Inject missing value
    rows.append(
        {
            "run_id": f"BT-{run_counter:04d}",
            "tire_sku": "TR-103-B",
            "batch_id": "B202504-02",
            "test_date": "2025-04-12",
            "load_kn": 10.4,
            "pressure_bar": 2.8,
            "temp_c": 69.5,
            "cycles_to_fail": "",
        }
    )
    run_counter += 1

    # Inject out-of-bounds negative cycles
    rows.append(
        {
            "run_id": f"BT-{run_counter:04d}",
            "tire_sku": "TR-201-EV",
            "batch_id": "B202508-01",
            "test_date": "2025-08-18",
            "load_kn": 12.1,
            "pressure_bar": 3.2,
            "temp_c": 68.0,
            "cycles_to_fail": -450,
        }
    )
    run_counter += 1

    # Inject out-of-bounds extreme temperature sensor fault
    rows.append(
        {
            "run_id": f"BT-{run_counter:04d}",
            "tire_sku": "TR-203-HD",
            "batch_id": "B202509-03",
            "test_date": "2025-09-25",
            "load_kn": 14.5,
            "pressure_bar": 4.2,
            "temp_c": 412.5,
            "cycles_to_fail": 35100,
        }
    )
    return rows


def generate_sim_exports(rng: random.Random) -> list[dict[str, object]]:
    """Generate simulation exports with unit mismatches, stale versions, dupes, nulls."""
    rows: list[dict[str, object]] = []
    sim_counter = 1

    # Intentionally leave TR-501-SP without a simulation export so coverage < 100%
    sim_skus = SKU_MASTER[:-1]

    for sku, load_kn, pressure_bar, temp_c, cycles, launch_date in sim_skus:
        # Stale earlier simulation version (v1.2 or v1.8)
        if rng.random() < 0.70:
            stale_ver = rng.choice(["v1.2", "v1.8"])
            stale_date = launch_date + timedelta(days=rng.randint(1, 20))
            rows.append(
                {
                    "sim_id": f"SIM-{sim_counter:04d}",
                    "sku_code": sku,
                    "sim_version": stale_ver,
                    "run_date": stale_date.isoformat(),
                    "load_n": round(load_kn * 1000.0 * rng.uniform(0.97, 1.03), 1),
                    "pressure_psi": round(pressure_bar * BAR_TO_PSI * rng.uniform(0.97, 1.03), 2),
                    "temp_f": round(C_TO_F(temp_c + rng.uniform(-2.0, 2.0)), 1),
                    "pred_cycles": int(cycles * rng.uniform(0.72, 1.38)),
                }
            )
            sim_counter += 1

        # Latest simulation version (v2.4 or v2.5)
        latest_ver = rng.choice(["v2.4", "v2.5"])
        latest_date = launch_date + timedelta(days=rng.randint(35, 85))
        # Realistic drift between sim prediction and physical bench baseline
        drift_factor = rng.uniform(0.84, 1.24)
        sku_val = sku if rng.random() > 0.15 else sku.lower().replace("-", "_")
        rows.append(
            {
                "sim_id": f"SIM-{sim_counter:04d}",
                "sku_code": sku_val,
                "sim_version": latest_ver,
                "run_date": latest_date.isoformat(),
                "load_n": round(load_kn * 1000.0 * rng.uniform(0.96, 1.04), 1),
                "pressure_psi": round(pressure_bar * BAR_TO_PSI * rng.uniform(0.96, 1.04), 2),
                "temp_f": round(C_TO_F(temp_c + rng.uniform(-2.5, 2.5)), 1),
                "pred_cycles": int(cycles * drift_factor),
            }
        )
        sim_counter += 1

    # Inject a few unit-mismatch rows:
    # 1) load_n accidentally supplied in kN scale (e.g. 9.2 instead of 9200)
    rows.append(
        {
            "sim_id": f"SIM-{sim_counter:04d}",
            "sku_code": "TR-102-A",
            "sim_version": "v2.6",
            "run_date": "2026-04-10",
            "load_n": 9.2,
            "pressure_psi": 37.7,
            "temp_f": 149.0,
            "pred_cycles": 51200,
        }
    )
    sim_counter += 1

    # 2) pressure_psi accidentally supplied in bar scale (e.g. 2.8 instead of 40.6)
    rows.append(
        {
            "sim_id": f"SIM-{sim_counter:04d}",
            "sku_code": "TR-103-B",
            "sim_version": "v2.6",
            "run_date": "2026-04-12",
            "load_n": 10500.0,
            "pressure_psi": 2.8,
            "temp_f": 158.0,
            "pred_cycles": 43800,
        }
    )
    sim_counter += 1

    # 3) Value conflict: valid bounds, but operating conditions diverge heavily from bench
    rows.append(
        {
            "sim_id": f"SIM-{sim_counter:04d}",
            "sku_code": "TR-104-B",
            "sim_version": "v2.7",
            "run_date": "2026-05-01",
            "load_n": 14500.0,  # bench is ~7.8 kN
            "pressure_psi": 55.0,  # bench is ~33 psi
            "temp_f": 195.0,  # bench is ~58 C (136 F)
            "pred_cycles": 31000,
        }
    )
    sim_counter += 1

    # Inject duplicate sim_id (exact + conflicting)
    rows.append(dict(rows[3]))
    conflict_sim = dict(rows[7])
    conflict_sim["pred_cycles"] = int(conflict_sim["pred_cycles"]) + 9900
    rows.append(conflict_sim)

    # Inject missing pred_cycles and missing load_n
    rows.append(
        {
            "sim_id": f"SIM-{sim_counter:04d}",
            "sku_code": "TR-106-C",
            "sim_version": "v2.6",
            "run_date": "2026-04-20",
            "load_n": 8000.0,
            "pressure_psi": 36.2,
            "temp_f": 140.0,
            "pred_cycles": "",
        }
    )
    sim_counter += 1

    rows.append(
        {
            "sim_id": f"SIM-{sim_counter:04d}",
            "sku_code": "TR-202-EV",
            "sim_version": "v2.6",
            "run_date": "2026-04-22",
            "load_n": "",
            "pressure_psi": 45.0,
            "temp_f": 160.0,
            "pred_cycles": 42100,
        }
    )
    sim_counter += 1

    # Inject orphaned simulation SKU
    rows.append(
        {
            "sim_id": f"SIM-{sim_counter:04d}",
            "sku_code": "TR-888-PROTO",
            "sim_version": "v1.0",
            "run_date": "2026-05-15",
            "load_n": 11000.0,
            "pressure_psi": 40.0,
            "temp_f": 150.0,
            "pred_cycles": 45000,
        }
    )
    return rows


def generate_field_claims(rng: random.Random, as_of: date) -> list[dict[str, object]]:
    """Generate field warranty claims with messy SKUs, orphans, late timestamps, dupes."""
    rows: list[dict[str, object]] = []
    claim_counter = 1

    # Generate valid claims with messy casing/whitespace/delimiter formatting
    for sku, *_rest, launch_date in SKU_MASTER:
        n_claims = rng.randint(2, 5)
        for _ in range(n_claims):
            claim_dt = launch_date + timedelta(days=rng.randint(100, 260))
            if claim_dt > as_of - timedelta(days=2):
                claim_dt = as_of - timedelta(days=rng.randint(3, 30))

            sku_variant = rng.choices(
                population=[
                    sku,
                    f"  {sku.lower()}  ",
                    sku.replace("-", "_"),
                    sku.replace("-", " "),
                    f"{sku.lower()}",
                ],
                weights=[0.45, 0.2, 0.15, 0.1, 0.1],
                k=1,
            )[0]

            rows.append(
                {
                    "claim_id": f"CLM-{claim_counter:04d}",
                    "product_ref": sku_variant,
                    "claim_date": claim_dt.isoformat(),
                    "mileage_km": round(rng.uniform(4500.0, 95000.0), 1),
                    "failure_mode": rng.choice(FAILURE_MODES),
                    "severity": rng.choices(
                        SEVERITIES, weights=[0.25, 0.40, 0.25, 0.10], k=1
                    )[0],
                }
            )
            claim_counter += 1

    # Inject fuzzy-matchable near-miss SKU typos (should match via SequenceMatcher)
    fuzzy_cases = [
        ("TR-104-B1", date(2025, 10, 15), 28400.0, "TREAD_SEPARATION", "HIGH"),
        ("TR-201-EW", date(2026, 2, 10), 41200.0, "SIDEWALL_CRACK", "MEDIUM"),
        ("TR-301-AV", date(2026, 5, 22), 33900.0, "UNEVEN_WEAR", "LOW"),
    ]
    for typo_sku, cdate, km, mode, sev in fuzzy_cases:
        rows.append(
            {
                "claim_id": f"CLM-{claim_counter:04d}",
                "product_ref": typo_sku,
                "claim_date": cdate.isoformat(),
                "mileage_km": km,
                "failure_mode": mode,
                "severity": sev,
            }
        )
        claim_counter += 1

    # Inject orphaned SKUs with no bench match
    orphan_cases = [
        ("TR-999-OBS", date(2026, 3, 10), 62000.0, "HEAT_BLISTER", "HIGH"),
        ("LEGACY-404", date(2026, 4, 5), 88100.0, "BEAD_UNSEATING", "CRITICAL"),
        ("  zz-770-x ", date(2026, 6, 12), 19400.0, "SIDEWALL_CRACK", "MEDIUM"),
        ("TR-950-OLD", date(2026, 7, 1), 73500.0, "UNEVEN_WEAR", "LOW"),
    ]
    for orphan_sku, cdate, km, mode, sev in orphan_cases:
        rows.append(
            {
                "claim_id": f"CLM-{claim_counter:04d}",
                "product_ref": orphan_sku,
                "claim_date": cdate.isoformat(),
                "mileage_km": km,
                "failure_mode": mode,
                "severity": sev,
            }
        )
        claim_counter += 1

    # Inject future/late timestamp violations
    rows.append(
        {
            "claim_id": f"CLM-{claim_counter:04d}",
            "product_ref": "TR-101-A",
            "claim_date": (as_of + timedelta(days=45)).isoformat(),
            "mileage_km": 22500.0,
            "failure_mode": "TREAD_SEPARATION",
            "severity": "HIGH",
        }
    )
    claim_counter += 1

    rows.append(
        {
            "claim_id": f"CLM-{claim_counter:04d}",
            "product_ref": "TR-204-HD",
            "claim_date": (as_of + timedelta(days=120)).isoformat(),
            "mileage_km": 15200.0,
            "failure_mode": "HEAT_BLISTER",
            "severity": "CRITICAL",
        }
    )
    claim_counter += 1

    # Inject monotonic date violation: claim date before earliest bench test date
    rows.append(
        {
            "claim_id": f"CLM-{claim_counter:04d}",
            "product_ref": "TR-402-LT",
            "claim_date": "2024-11-05",
            "mileage_km": 12000.0,
            "failure_mode": "SIDEWALL_CRACK",
            "severity": "MEDIUM",
        }
    )
    claim_counter += 1

    # Inject exact duplicates
    rows.append(dict(rows[1]))
    rows.append(dict(rows[14]))

    # Inject conflicting duplicate claim_id
    conflict_claim = dict(rows[6])
    conflict_claim["mileage_km"] = round(float(conflict_claim["mileage_km"]) + 15000.0, 1)
    conflict_claim["severity"] = "CRITICAL"
    rows.append(conflict_claim)

    # Inject missing value & invalid severity
    rows.append(
        {
            "claim_id": f"CLM-{claim_counter:04d}",
            "product_ref": "TR-105-C",
            "claim_date": "2026-04-18",
            "mileage_km": "",
            "failure_mode": "PUNCTURE_BELT_DAMAGE",
            "severity": "LOW",
        }
    )
    claim_counter += 1

    rows.append(
        {
            "claim_id": f"CLM-{claim_counter:04d}",
            "product_ref": "TR-302-AW",
            "claim_date": "2026-05-09",
            "mileage_km": 31400.0,
            "failure_mode": "UNEVEN_WEAR",
            "severity": "EXTREME_UNKNOWN",
        }
    )
    return rows


def generate_all(output_dir: Path | None = None, seed: int = 42, as_of: date | None = None) -> dict[str, Path]:
    """Generate all three synthetic raw CSV datasets and return file paths."""
    rng = random.Random(seed)
    target_dir = output_dir or (PROJECT_ROOT / "data" / "raw")
    ref_date = as_of or date(2026, 12, 24)

    bench_rows = generate_bench_tests(rng)
    sim_rows = generate_sim_exports(rng)
    claim_rows = generate_field_claims(rng, ref_date)

    bench_path = target_dir / "bench_tests.csv"
    sim_path = target_dir / "sim_exports.csv"
    claim_path = target_dir / "field_claims.csv"

    _write_csv(
        bench_path,
        ["run_id", "tire_sku", "batch_id", "test_date", "load_kn", "pressure_bar", "temp_c", "cycles_to_fail"],
        bench_rows,
    )
    _write_csv(
        sim_path,
        ["sim_id", "sku_code", "sim_version", "run_date", "load_n", "pressure_psi", "temp_f", "pred_cycles"],
        sim_rows,
    )
    _write_csv(
        claim_path,
        ["claim_id", "product_ref", "claim_date", "mileage_km", "failure_mode", "severity"],
        claim_rows,
    )

    logger.info(
        "Generated synthetic datasets in %s: bench_tests=%d, sim_exports=%d, field_claims=%d",
        target_dir,
        len(bench_rows),
        len(sim_rows),
        len(claim_rows),
    )
    return {
        "bench_tests": bench_path,
        "sim_exports": sim_path,
        "field_claims": claim_path,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate synthetic R&D CSV datasets.")
    parser.add_argument("--output-dir", type=Path, default=None, help="Output directory (default: data/raw)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s")
    paths = generate_all(output_dir=args.output_dir, seed=args.seed)
    for name, path in paths.items():
        print(f"Generated {name}: {path}")


if __name__ == "__main__":
    main()

