"""Low-memory, vectorized CSV/Parquet validation engine.

Uploads are streamed to a temporary file in bounded chunks (never
``await file.read()``), then scanned lazily with Polars. Only the invalid
subset needed for quarantine is materialized, capped by configuration.

Every file is evaluated against all three checks in one pass:
- Strict   — every row must pass; any failing row blocks the run.
- Balanced — hard failures (schema, unique, regex) block; soft failures
             (nulls, numeric ranges) up to 2% of rows warn instead of
             blocking, above 2% they block.
- Baseline — required columns exist and the file has at least one row.

The overall run status follows the Balanced gate. Quarantined rows and
quality alerts are produced whenever the overall status is WARNED or BLOCKED.
"""

from __future__ import annotations

import asyncio
import re
import tempfile
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import polars as pl
from fastapi import UploadFile

from app.models.db import RunStatus
from app.schemas.contracts import CheckOutcome, RuleConfig

BALANCED_SOFT_FAILURE_PERCENT = 2
LIVE_SAMPLE_ROWS = 50
PROFILE_TOP_VALUES_MAX_DISTINCT = 20
PROFILE_TOP_VALUES_LIMIT = 5
PROFILE_SAMPLE_VALUES_LIMIT = 4
UNSUPPORTED_EXTENSION_MESSAGE = (
    "only .csv, .parquet, and .json files are supported "
    "(save Excel (.xlsx) files as .csv first)"
)
_COPY_CHUNK_BYTES = 1024 * 1024
_NULL_TOKENS = ["", "null", "none"]
_DATE_LIKE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}([Tt ]\d{2}:\d{2}.*)?$|^\d{1,2}/\d{1,2}/\d{2,4}$")

CHECK_DEFINITIONS: tuple[tuple[str, str, str], ...] = (
    (
        "strict",
        "Strict",
        "Every row must pass. Any failing row blocks the run.",
    ),
    (
        "balanced",
        "Balanced",
        "Hard failures block. Up to 2% soft failures (nulls or out-of-range values) warn instead of blocking.",
    ),
    (
        "baseline",
        "Baseline",
        "Required columns exist and the file contains at least one row.",
    ),
)


class ValidationError(Exception):
    """User-correctable validation/parsing error (mapped to HTTP 422)."""


class FileTooLargeError(Exception):
    """Upload exceeded ``MAX_UPLOAD_MB`` (mapped to HTTP 413)."""


@dataclass(slots=True)
class QuarantineSample:
    row_number: int
    raw_data: dict[str, Any]
    failure_reason: str


@dataclass(slots=True)
class ValidationResult:
    status: RunStatus
    total_rows: int
    valid_rows: int
    invalid_rows: int
    execution_ms: float
    failure_summary: dict[str, int] = field(default_factory=dict)
    quarantine_rows: list[QuarantineSample] = field(default_factory=list)
    quarantine_truncated: bool = False
    columns: list[str] = field(default_factory=list)
    missing_columns: list[str] = field(default_factory=list)
    checks: list[CheckOutcome] = field(default_factory=list)
    sample_rows: list[dict[str, Any]] = field(default_factory=list)
    column_profile: list[dict[str, Any]] = field(default_factory=list)


def _check(
    key: str,
    *,
    status: RunStatus,
    total: int,
    invalid: int,
    hard: int = 0,
    soft: int = 0,
    failures: dict[str, int] | None = None,
) -> CheckOutcome:
    name, description = next((n, d) for k, n, d in CHECK_DEFINITIONS if k == key)
    valid = max(total - invalid, 0)
    return CheckOutcome(
        key=key,  # type: ignore[arg-type]
        name=name,
        description=description,
        status=status,
        total_rows=total,
        valid_rows=valid,
        invalid_rows=invalid,
        hard_failures=hard,
        soft_failures=soft,
        failure_summary=dict(failures or {}),
    )


# --------------------------------------------------------------------- upload
def _copy_limited(src, dst, max_bytes: int) -> int:
    total = 0
    while True:
        chunk = src.read(_COPY_CHUNK_BYTES)
        if not chunk:
            break
        total += len(chunk)
        if total > max_bytes:
            raise FileTooLargeError(
                f"file exceeds the {max_bytes // (1024 * 1024)} MB upload limit"
            )
        dst.write(chunk)
    return total


async def stream_upload_to_temp(upload: UploadFile, max_bytes: int) -> tuple[Path, int]:
    """Copy an UploadFile to a named temp file in 1 MiB chunks.

    The blocking file copy runs in a worker thread so the event loop stays
    responsive while a 300k-row file is being persisted.
    """
    suffix = Path(upload.filename or "").suffix.lower()
    if suffix not in {".csv", ".parquet", ".json"}:
        raise ValidationError(UNSUPPORTED_EXTENSION_MESSAGE)

    await upload.seek(0)
    tmp = tempfile.NamedTemporaryFile(
        prefix="dataguard-", suffix=suffix, delete=False
    )
    path = Path(tmp.name)
    try:
        with tmp:
            size = await asyncio.to_thread(_copy_limited, upload.file, tmp, max_bytes)
        return path, size
    except Exception:
        path.unlink(missing_ok=True)
        raise


# --------------------------------------------------------------------- engine
def _is_null(column: str) -> pl.Expr:
    """True for empty/whitespace, ``null`` and ``none`` (case-insensitive)."""
    return (
        pl.col(column).is_null()
        | pl.col(column).str.strip_chars().str.to_lowercase().is_in(_NULL_TOKENS)
    ).fill_null(True)


def _collect(plan: pl.LazyFrame) -> pl.DataFrame:
    """Prefer the streaming engine, fall back for unsupported operators."""
    try:
        return plan.collect(engine="streaming")
    except Exception as streaming_error:
        try:
            return plan.collect()
        except Exception as exc:
            raise ValidationError(f"could not parse file: {exc}") from streaming_error


def _scan(path: Path) -> tuple[pl.LazyFrame, list[str]]:
    suffix = path.suffix.lower()
    try:
        if suffix == ".parquet":
            raw = pl.scan_parquet(path)
            headers = list(raw.collect_schema().names())
            # Uniform string values make every rule work identically on CSV
            # and Parquet (nulls are preserved by strict=False casts).
            lf = raw.with_columns(
                [pl.col(column).cast(pl.String, strict=False).alias(column) for column in headers]
            )
            return lf, headers
        if suffix == ".csv":
            lf = pl.scan_csv(path, infer_schema=False, encoding="utf8-lossy")
            headers = list(lf.collect_schema().names())
            return lf, headers
    except pl.exceptions.NoDataError:
        return pl.LazyFrame(), []
    except Exception as exc:
        raise ValidationError(f"could not read {suffix.lstrip('.')} file: {exc}") from exc
    raise ValidationError(UNSUPPORTED_EXTENSION_MESSAGE)


def _internal_name(headers: list[str], base: str) -> str:
    """Avoid clobbering a real input column with an internal flag."""
    name = base
    existing = set(headers)
    index = 0
    while name in existing:
        index += 1
        name = f"{base}_{index}"
    return name


def _empty_file_result(
    missing_columns: list[str], execution_ms: float
) -> ValidationResult:
    schema_label = (
        f"SCHEMA(missing: {', '.join(missing_columns)})" if missing_columns else None
    )
    failures: dict[str, int] = (
        {schema_label: 0} if schema_label else {"ROW_COUNT(0)": 0}
    )
    checks = [
        _check(
            "strict",
            status=RunStatus.BLOCKED,
            total=0,
            invalid=0,
            failures=failures,
        ),
        _check(
            "balanced",
            status=RunStatus.BLOCKED,
            total=0,
            invalid=0,
            failures=failures,
        ),
        _check(
            "baseline",
            status=RunStatus.BLOCKED,
            total=0,
            invalid=0,
            failures=failures,
        ),
    ]
    return ValidationResult(
        status=RunStatus.BLOCKED,
        total_rows=0,
        valid_rows=0,
        invalid_rows=0,
        execution_ms=execution_ms,
        failure_summary=failures,
        columns=[],
        missing_columns=missing_columns,
        checks=checks,
    )


def _is_null_text(value: Any) -> bool:
    if value is None:
        return True
    return str(value).strip().lower() in _NULL_TOKENS


def _sample_values_for(column: str, sample_rows: list[dict[str, Any]]) -> list[str]:
    values: list[str] = []
    seen: set[str] = set()
    for record in sample_rows:
        raw = record.get(column)
        if _is_null_text(raw):
            continue
        text = str(raw)
        if text not in seen:
            seen.add(text)
            values.append(text)
        if len(values) >= PROFILE_SAMPLE_VALUES_LIMIT:
            break
    return values


def _empty_profile_entry(name: str) -> dict[str, Any]:
    return {
        "name": name,
        "inferred_type": "string",
        "dominant_type_share_pct": 0.0,
        "null_count": 0,
        "null_pct": 0.0,
        "distinct_count": 0,
        "min_value": None,
        "max_value": None,
        "max_length": None,
        "sample_values": [],
        "top_values": [],
    }


def _profile_from_samples(
    headers: list[str], sample_rows: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Sample-based fallback profile if the full-scan aggregate fails."""
    entries: list[dict[str, Any]] = []
    total = len(sample_rows)
    for column in headers:
        entry = _empty_profile_entry(column)
        distinct: list[str] = []
        seen: set[str] = set()
        numbers: list[float] = []
        all_numeric = True
        all_bool = True
        integers = True
        kinds = {"boolean": 0, "number": 0, "date": 0, "text": 0}
        for record in sample_rows:
            raw = record.get(column)
            if _is_null_text(raw):
                entry["null_count"] += 1
                continue
            text = str(raw).strip()
            if text not in seen:
                seen.add(text)
                distinct.append(text)
            if text.lower() in {"true", "false"}:
                kinds["boolean"] += 1
            else:
                try:
                    float(text)
                    kinds["number"] += 1
                except ValueError:
                    kinds["date" if _DATE_LIKE_RE.match(text) else "text"] += 1
            if text.lower() not in {"true", "false"}:
                all_bool = False
            try:
                number = float(text)
            except ValueError:
                all_numeric = False
                all_bool = False
                continue
            numbers.append(number)
            if not number.is_integer():
                integers = False
            entry["max_length"] = max(entry["max_length"] or 0, len(text))
        non_null = total - entry["null_count"]
        entry["dominant_type_share_pct"] = (
            round(max(kinds.values()) * 100 / non_null, 1) if non_null > 0 else 0.0
        )
        entry["distinct_count"] = len(distinct)
        entry["null_pct"] = round(entry["null_count"] * 100 / total, 2) if total else 0.0
        entry["sample_values"] = distinct[:PROFILE_SAMPLE_VALUES_LIMIT]
        if non_null > 0 and all_bool:
            entry["inferred_type"] = "boolean"
        elif non_null > 0 and all_numeric and numbers:
            entry["inferred_type"] = "integer" if integers else "number"
            entry["min_value"] = min(numbers)
            entry["max_value"] = max(numbers)
        entries.append(entry)
    return entries


def _build_column_profile(
    lf: pl.LazyFrame,
    headers: list[str],
    *,
    total_rows: int,
    sample_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Full-scan per-column profile: type, nulls, distinct, range, top values.

    Columns are scanned as strings, so the type is inferred from the values
    (boolean / integer / number / string) using the same null tokens as the
    quality rules. Top values are only computed for low-cardinality columns.
    """
    if total_rows <= 0:
        return [_empty_profile_entry(column) for column in headers]

    aggregations: list[pl.Expr] = []
    for index, column in enumerate(headers):
        numeric = pl.col(column).str.strip_chars().cast(pl.Float64, strict=False)
        integer = pl.col(column).str.strip_chars().cast(pl.Int64, strict=False)
        lower = pl.col(column).str.strip_chars().str.to_lowercase()
        prefix = f"p{index}"
        aggregations.extend(
            [
                _is_null(column).sum().alias(f"{prefix}_nulls"),
                numeric.is_not_null().sum().alias(f"{prefix}_numeric"),
                integer.is_not_null().sum().alias(f"{prefix}_integer"),
                lower.is_in(["true", "false"]).fill_null(False).sum().alias(f"{prefix}_bool"),
                (
                    pl.col(column)
                    .str.strip_chars()
                    .str.contains(_DATE_LIKE_RE.pattern, strict=False)
                    .fill_null(False)
                    & numeric.is_null()
                    & ~_is_null(column)
                )
                .sum()
                .alias(f"{prefix}_date"),
                pl.when(_is_null(column))
                .then(pl.lit(None, dtype=pl.String))
                .otherwise(pl.col(column))
                .n_unique()
                .alias(f"{prefix}_distinct"),
                numeric.min().alias(f"{prefix}_min"),
                numeric.max().alias(f"{prefix}_max"),
                pl.when(_is_null(column))
                .then(pl.lit(None, dtype=pl.UInt32))
                .otherwise(pl.col(column).str.len_chars())
                .max()
                .alias(f"{prefix}_len"),
            ]
        )

    try:
        row = _collect(lf.select(aggregations)).row(0, named=True)
    except Exception:
        return _profile_from_samples(headers, sample_rows)

    entries: list[dict[str, Any]] = []
    for index, column in enumerate(headers):
        prefix = f"p{index}"
        null_count = int(row[f"{prefix}_nulls"] or 0)
        non_null = max(total_rows - null_count, 0)
        numeric_count = int(row[f"{prefix}_numeric"] or 0)
        integer_count = int(row[f"{prefix}_integer"] or 0)
        bool_count = int(row[f"{prefix}_bool"] or 0)
        date_count = int(row[f"{prefix}_date"] or 0)
        text_count = max(non_null - bool_count - numeric_count - date_count, 0)
        dominant_share = (
            round(max(bool_count, numeric_count, date_count, text_count) * 100 / non_null, 1)
            if non_null > 0
            else 0.0
        )
        # n_unique counts the null placeholder as one distinct value.
        distinct_count = int(row[f"{prefix}_distinct"] or 0) - (1 if null_count > 0 else 0)
        inferred_type = "string"
        min_value = max_value = None
        if non_null > 0 and bool_count == non_null:
            inferred_type = "boolean"
        elif non_null > 0 and integer_count == non_null:
            inferred_type = "integer"
            min_value = row[f"{prefix}_min"]
            max_value = row[f"{prefix}_max"]
        elif non_null > 0 and numeric_count == non_null:
            inferred_type = "number"
            min_value = row[f"{prefix}_min"]
            max_value = row[f"{prefix}_max"]
        max_length = row[f"{prefix}_len"]
        entries.append(
            {
                "name": column,
                "inferred_type": inferred_type,
                "dominant_type_share_pct": dominant_share,
                "null_count": null_count,
                "null_pct": round(null_count * 100 / total_rows, 2),
                "distinct_count": max(distinct_count, 0),
                "min_value": float(min_value) if min_value is not None else None,
                "max_value": float(max_value) if max_value is not None else None,
                "max_length": int(max_length) if max_length is not None else None,
                "sample_values": _sample_values_for(column, sample_rows),
                "top_values": [],
            }
        )

    for entry in entries:
        distinct_count = entry["distinct_count"]
        if not (0 < distinct_count <= PROFILE_TOP_VALUES_MAX_DISTINCT):
            continue
        column = entry["name"]
        try:
            frame = _collect(
                lf.select([pl.col(column)]).filter(~_is_null(column))
            )
            counts = frame[column].value_counts(sort=True).head(PROFILE_TOP_VALUES_LIMIT)
            entry["top_values"] = [
                {"value": str(value), "count": int(count)}
                for value, count in zip(
                    counts[column].to_list(), counts["count"].to_list(), strict=False
                )
                if value is not None
            ]
        except Exception:
            entry["top_values"] = []
    return entries


def validate_file(
    path: str | Path,
    *,
    rule_config: RuleConfig | dict[str, Any],
    max_quarantine_rows: int = 10_000,
) -> ValidationResult:
    """Validate one CSV/Parquet file against all three checks in one pass."""
    started = time.perf_counter()
    config = (
        rule_config
        if isinstance(rule_config, RuleConfig)
        else RuleConfig.model_validate(rule_config)
    )
    path = Path(path)
    lf, headers = _scan(path)

    if not headers:
        missing = list(config.required_columns)
        return _empty_file_result(
            missing, round((time.perf_counter() - started) * 1000, 3)
        )

    missing_columns = [column for column in config.required_columns if column not in headers]
    row_col = _internal_name(headers, "__dg_row")
    invalid_col = _internal_name(headers, "__dg_invalid")
    hard_col = _internal_name(headers, "__dg_hard")
    soft_col = _internal_name(headers, "__dg_soft")

    flags: list[tuple[str, str, str]] = []  # (flag column, label, severity)
    expressions: list[pl.Expr] = []

    def add_flag(expr: pl.Expr, label: str, severity: str) -> None:
        flag_name = _internal_name(headers + [f[0] for f in flags], f"__dg_f{len(flags)}")
        flags.append((flag_name, label, severity))
        expressions.append(expr.fill_null(False).alias(flag_name))

    plan = lf.with_row_index(row_col, offset=2)

    if missing_columns:
        label = f"SCHEMA(missing: {', '.join(missing_columns)})"
        add_flag(pl.lit(True), label, "hard")

    for column in config.non_null_columns:
        if column in headers:
            add_flag(_is_null(column), f"NOT_NULL({column})", "soft")

    for column in config.unique_columns:
        if column in headers:
            duplicate = pl.col(column).is_duplicated() & ~_is_null(column)
            add_flag(duplicate, f"UNIQUE({column})", "hard")

    for column, pattern in config.regex_rules.items():
        if column in headers:
            try:
                matched = pl.col(column).str.contains(pattern, strict=False)
            except Exception as exc:
                raise ValidationError(
                    f"regex for '{column}' is not supported by the engine: {exc}"
                ) from exc
            add_flag(~_is_null(column) & ~matched.fill_null(False), f"REGEX({column})", "hard")

    for column, bounds in config.numeric_ranges.items():
        if column not in headers:
            continue
        numeric = pl.col(column).str.strip_chars().cast(pl.Float64, strict=False)
        failed = numeric.is_null()
        if bounds.min is not None:
            failed = failed | (numeric < bounds.min)
        if bounds.max is not None:
            failed = failed | (numeric > bounds.max)
        add_flag(~_is_null(column) & failed, f"RANGE({column})", "soft")

    flag_names = [name for name, _, _ in flags]
    hard_flags = [name for name, _, severity in flags if severity == "hard"]
    soft_flags = [name for name, _, severity in flags if severity == "soft"]

    def any_flag(names: list[str]) -> pl.Expr:
        if not names:
            return pl.lit(False)
        return pl.any_horizontal([pl.col(name) for name in names])

    plan = plan.with_columns(
        expressions or [pl.lit(False).alias(_internal_name(headers, "__dg_noop"))]
    )
    plan = plan.with_columns(
        [
            any_flag(flag_names).alias(invalid_col),
            any_flag(hard_flags).alias(hard_col),
            any_flag(soft_flags).alias(soft_col),
        ]
    )

    aggregations: list[pl.Expr] = [
        pl.len().alias("total"),
        pl.col(invalid_col).sum().alias("invalid"),
        pl.col(hard_col).sum().alias("hard"),
        pl.col(soft_col).sum().alias("soft"),
    ]
    for name, _label, _severity in flags:
        safe = f"count_{len(aggregations)}"
        aggregations.append(pl.col(name).sum().alias(safe))

    try:
        agg = _collect(plan.select(aggregations))
    except Exception as exc:
        if isinstance(exc, ValidationError):
            raise
        raise ValidationError(f"validation failed: {exc}") from exc
    row = agg.row(0, named=True)
    total = int(row["total"] or 0)
    invalid = int(row["invalid"] or 0)
    hard = int(row["hard"] or 0)
    soft = int(row["soft"] or 0)

    failure_summary: dict[str, int] = {}
    for index, (_, label, _) in enumerate(flags):
        count = int(row[f"count_{4 + index}"] or 0)
        failure_summary[label] = count
    if total == 0:
        failure_summary["ROW_COUNT(0)"] = 0
    failure_summary = {
        key: value
        for key, value in failure_summary.items()
        if value > 0 or key.startswith(("SCHEMA(", "ROW_COUNT("))
    }

    schema_label = (
        f"SCHEMA(missing: {', '.join(missing_columns)})" if missing_columns else None
    )
    schema_failures: dict[str, int] = {}
    if schema_label:
        schema_failures[schema_label] = total
    if total == 0:
        schema_failures["ROW_COUNT(0)"] = 0

    # ---- three checks on the same pass ----------------------------------
    strict_status = (
        RunStatus.BLOCKED
        if (missing_columns or total == 0 or invalid > 0)
        else RunStatus.PASSED
    )
    over_threshold = (
        total > 0 and soft * 100 > total * BALANCED_SOFT_FAILURE_PERCENT
    )
    if missing_columns or total == 0 or hard > 0 or over_threshold:
        balanced_status = RunStatus.BLOCKED
    elif soft > 0:
        balanced_status = RunStatus.WARNED
    else:
        balanced_status = RunStatus.PASSED
    baseline_status = (
        RunStatus.BLOCKED if (missing_columns or total == 0) else RunStatus.PASSED
    )
    baseline_invalid = total if missing_columns else 0

    checks = [
        _check(
            "strict",
            status=strict_status,
            total=total,
            invalid=invalid,
            hard=hard,
            soft=soft,
            failures=failure_summary,
        ),
        _check(
            "balanced",
            status=balanced_status,
            total=total,
            invalid=invalid,
            hard=hard,
            soft=soft,
            failures=failure_summary,
        ),
        _check(
            "baseline",
            status=baseline_status,
            total=total,
            invalid=baseline_invalid,
            failures=schema_failures,
        ),
    ]

    status = balanced_status
    valid = max(total - invalid, 0)

    # ---- live tracking sample (first N rows) ----------------------------
    sample_rows: list[dict[str, Any]] = []
    if total > 0:
        try:
            sample_df = _collect(
                lf.select([pl.col(column) for column in headers]).head(LIVE_SAMPLE_ROWS)
            )
            sample_rows = [
                {column: record.get(column) for column in headers}
                for record in sample_df.iter_rows(named=True)
            ]
        except Exception:
            sample_rows = []

    # ---- full-scan column profile (schema, nulls, values) ----------------
    column_profile = _build_column_profile(
        lf, headers, total_rows=total, sample_rows=sample_rows
    )

    # ---- quarantine ------------------------------------------------------
    quarantine_rows: list[QuarantineSample] = []
    truncated = False
    if status in {RunStatus.BLOCKED, RunStatus.WARNED} and invalid > 0:
        limit = max(0, max_quarantine_rows)
        selected = plan.filter(pl.col(invalid_col))
        columns_to_select = [row_col, *headers, *flag_names]
        try:
            invalid_df = _collect(selected.select(columns_to_select).head(limit))
        except Exception as exc:
            raise ValidationError(f"could not extract quarantined rows: {exc}") from exc
        for record in invalid_df.iter_rows(named=True):
            reasons = [label for name, label, _ in flags if bool(record.get(name))]
            raw_data = {column: record.get(column) for column in headers}
            quarantine_rows.append(
                QuarantineSample(
                    row_number=int(record[row_col]),
                    raw_data=raw_data,
                    failure_reason="; ".join(reasons) or "QUALITY_CHECK_FAILED",
                )
            )
        truncated = invalid > len(quarantine_rows)

    execution_ms = round((time.perf_counter() - started) * 1000, 3)
    return ValidationResult(
        status=status,
        total_rows=total,
        valid_rows=valid,
        invalid_rows=invalid,
        execution_ms=execution_ms,
        failure_summary=failure_summary,
        quarantine_rows=quarantine_rows,
        quarantine_truncated=truncated,
        columns=headers,
        missing_columns=missing_columns,
        checks=checks,
        sample_rows=sample_rows,
        column_profile=column_profile,
    )
