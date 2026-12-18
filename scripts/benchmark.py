#!/usr/bin/env python3
"""Streaming validation benchmark for DataGuard's Polars engine.

Generates a 250,000-row CSV (streamed to a temp file), validates it against
a realistic rule contract, and reports wall-clock latency, throughput, engine
time, peak memory, and the outcome of all three checks (Strict, Balanced,
Baseline). No server or database is needed.

Usage:
    python scripts/benchmark.py
    python scripts/benchmark.py --rows 250000 --invalid-pct 0.5
    python scripts/benchmark.py --keep /tmp/dataguard_250k.csv
"""

from __future__ import annotations

import argparse
import gc
import platform
import resource
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import polars as pl

from app.schemas.contracts import RuleConfig
from app.services.validator import validate_file

COUNTRIES = ("IN", "US", "DE", "BR", "SG")

RULES = RuleConfig(
    required_columns=["id", "email", "age", "country", "created_at"],
    non_null_columns=["id", "email", "age"],
    unique_columns=["id"],
    regex_rules={"email": r"^[^@\s]+@[^@\s]+\.[^@\s]+$"},
    numeric_ranges={"age": {"min": 0, "max": 120}},
)


def generate_csv(path: Path, rows: int, invalid_pct: float) -> int:
    """Write ``rows`` rows; every Nth row gets a null email + out-of-range age."""
    invalid_every = max(1, round(100 / invalid_pct)) if invalid_pct > 0 else 0
    with path.open("w", encoding="utf-8", newline="") as handle:
        handle.write("id,email,age,country,created_at\n")
        for index in range(1, rows + 1):
            bad = bool(invalid_every) and index % invalid_every == 0
            email = "" if bad else f"user{index}@example.com"
            age = 150 if bad else 18 + (index % 60)
            country = COUNTRIES[index % len(COUNTRIES)]
            handle.write(
                f"{index},{email},{age},{country},2026-12-{1 + (index % 28):02d}\n"
            )
    return invalid_every


def peak_rss_mb() -> float:
    # ru_maxrss is KiB on Linux, bytes on macOS.
    value = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    divisor = 1024 * 1024 if sys.platform == "darwin" else 1024
    return value / divisor


def run_validation(path: Path) -> dict:
    gc.collect()
    tracemalloc.start()
    started = time.perf_counter()
    result = validate_file(path, rule_config=RULES)
    wall_ms = (time.perf_counter() - started) * 1000
    _current, traced_peak = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    checks = {check.key: check.status.value for check in result.checks}
    return {
        "status": result.status.value,
        "strict": checks.get("strict", "-"),
        "balanced": checks.get("balanced", "-"),
        "baseline": checks.get("baseline", "-"),
        "total": result.total_rows,
        "valid": result.valid_rows,
        "invalid": result.invalid_rows,
        "quarantined": len(result.quarantine_rows),
        "engine_ms": result.execution_ms,
        "wall_ms": wall_ms,
        "rows_per_sec": result.total_rows / (wall_ms / 1000) if wall_ms > 0 else 0.0,
        "py_peak_mb": traced_peak / (1024 * 1024),
        "rss_mb": peak_rss_mb(),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rows", type=int, default=250_000, help="number of data rows")
    parser.add_argument(
        "--invalid-pct",
        type=float,
        default=0.5,
        help="percent of soft-invalid rows (null email + out-of-range age)",
    )
    parser.add_argument(
        "--keep",
        type=Path,
        default=None,
        help="write the generated CSV to this path and keep it",
    )
    args = parser.parse_args()

    if args.rows < 1:
        parser.error("--rows must be positive")
    if not 0 <= args.invalid_pct <= 100:
        parser.error("--invalid-pct must be between 0 and 100")

    if args.keep:
        csv_path = args.keep.expanduser().resolve()
        csv_path.parent.mkdir(parents=True, exist_ok=True)
        temp_handle = None
    else:
        temp_handle = tempfile.NamedTemporaryFile(
            prefix="dataguard-benchmark-", suffix=".csv", delete=False
        )
        temp_handle.close()
        csv_path = Path(temp_handle.name)

    try:
        generated_at = time.perf_counter()
        invalid_every = generate_csv(csv_path, args.rows, args.invalid_pct)
        generate_ms = (time.perf_counter() - generated_at) * 1000
        size_mb = csv_path.stat().st_size / (1024 * 1024)

        print("DataGuard validation benchmark (all three checks in one pass)")
        print(
            f"  python {platform.python_version()} · polars {pl.__version__} · "
            f"polars streaming engine"
        )
        print(
            f"  file: {args.rows:,} rows · {size_mb:.1f} MB · "
            f"generated in {generate_ms:.0f} ms"
        )
        if invalid_every:
            print(
                f"  injected: every {invalid_every}th row is soft-invalid "
                f"(null email + age 150) ≈ {100 / invalid_every:.2f}%"
            )
        print(f"  csv: {csv_path}")
        print()

        stats = run_validation(csv_path)
        header = (
            f"{'Overall':<8} {'Strict':<8} {'Balanced':<8} {'Baseline':<8} "
            f"{'Rows':>9} {'Valid':>9} {'Invalid':>8} {'Quar':>6} "
            f"{'Engine ms':>10} {'Wall ms':>9} {'Rows/s':>11} "
            f"{'Py peak':>9} {'RSS':>8}"
        )
        print(header)
        print("-" * len(header))
        print(
            f"{stats['status']:<8} {stats['strict']:<8} {stats['balanced']:<8} "
            f"{stats['baseline']:<8} {stats['total']:>9,} {stats['valid']:>9,} "
            f"{stats['invalid']:>8,} {stats['quarantined']:>6,} "
            f"{stats['engine_ms']:>10.1f} {stats['wall_ms']:>9.1f} "
            f"{stats['rows_per_sec']:>11,.0f} {stats['py_peak_mb']:>7.1f}MB "
            f"{stats['rss_mb']:>6.1f}MB"
        )
        print()
        print(
            "Notes: Engine ms is validate_file() time; Wall ms adds Python call overhead. "
            "Py peak is tracemalloc's Python-allocation peak (Polars works in Rust, so the "
            "process RSS column is the better memory signal). Every run evaluates Strict "
            "(any failure blocks), Balanced (up to 2% soft failures warn, hard failures block), "
            "and Baseline (required columns + at least one row). Overall status follows Balanced."
        )
    finally:
        if temp_handle is not None:
            csv_path.unlink(missing_ok=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
