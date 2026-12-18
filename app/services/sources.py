"""Fetch data from configured external sources (Live data API pulls).

Responses are streamed to a bounded temp file. JSON responses (auto-detected
from the ``format`` hint, ``Content-Type``, URL suffix, or body sniffing) are
converted to CSV before validation so the same Polars engine handles every
source. Supported JSON shapes: arrays of objects, single objects, objects
wrapping an array (``{"data": [...]}`` — sibling fields such as ``status``
or ``latitude`` are broadcast onto every row, never discarded), arrays of
arrays (a first row is a header only when every cell is a non-numeric,
non-date label), arrays of scalars, and columnar objects of parallel
arrays (``{"hourly": {"time": [...], ...}}``, expanded into one row per
index). Nested objects are flattened with ``.`` keys; flattened header
collisions are suffixed (``a.b``, ``a.b_2``) so no value is overwritten.
"""

from __future__ import annotations

import csv
import json
import os
import re
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import httpx

from app.services.validator import FileTooLargeError


class SourceFetchError(Exception):
    """The configured external source could not be fetched (mapped to HTTP 502)."""


def _new_temp(suffix: str) -> Path:
    fd, name = tempfile.mkstemp(prefix="dataguard-api-", suffix=suffix)
    os.close(fd)
    return Path(name)


def _looks_like_json(path: Path) -> bool:
    try:
        with path.open("rb") as handle:
            head = handle.read(512)
    except OSError:
        return False
    head = head.lstrip(b"\xef\xbb\xbf \t\r\n")
    return head[:1] in {b"{", b"["}


def _detect_format(
    url: str, content_type: str, format_hint: str, path: Path
) -> str:
    """Resolve the payload format: explicit hint > headers/URL > body sniff."""
    if format_hint in {"csv", "parquet", "json"}:
        return format_hint
    content = (content_type or "").lower()
    url_path = urlsplit(url).path.lower()
    if "parquet" in content or url_path.endswith(".parquet"):
        return "parquet"
    if "json" in content or url_path.endswith(".json"):
        return "json"
    if "csv" in content or url_path.endswith(".csv"):
        return "csv"
    if _looks_like_json(path):
        return "json"
    return "csv"


def _cell_text(value: Any) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return str(value)


def _set_cell(out: dict[str, str], name: str, text: str) -> None:
    """Set a flattened cell, suffixing (_2, _3, ...) on header collisions.

    Collisions happen when a literal dotted key meets a nested path to the
    same column (``{"a.b": 1, "a": {"b": 2}}``); neither value may be lost.
    """
    key = name
    suffix = 2
    while key in out:
        key = f"{name}_{suffix}"
        suffix += 1
    out[key] = text


def _flatten_mapping(value: dict[str, Any], prefix: str, out: dict[str, str]) -> None:
    for key, item in value.items():
        name = f"{prefix}.{key}" if prefix else str(key)
        if isinstance(item, dict):
            if item:
                _flatten_mapping(item, name, out)
            else:
                _set_cell(out, name, "")
        else:
            _set_cell(out, name, _cell_text(item))


def _is_scalar_list(value: Any) -> bool:
    return isinstance(value, list) and all(
        not isinstance(item, (dict, list)) for item in value
    )


def _is_columnar_block(value: Any) -> bool:
    """True for parallel scalar arrays such as Open-Meteo's ``hourly`` block."""
    if not isinstance(value, dict) or not value:
        return False
    return all(_is_scalar_list(item) for item in value.values()) and any(
        len(item) > 0 for item in value.values()
    )


def _dict_has_number(value: dict[str, Any]) -> bool:
    return any(
        isinstance(item, (int, float)) and not isinstance(item, bool)
        for item in value.values()
    )


def _flatten_value(key: str, value: Any, out: dict[str, str]) -> None:
    if isinstance(value, dict):
        if value:
            _flatten_mapping(value, key, out)
        else:
            _set_cell(out, key, "")
    else:
        _set_cell(out, key, _cell_text(value))


def _add_columnar_rows(
    data: dict[str, Any],
    blocks: list[tuple[str, dict[str, list[Any]]]],
    add_row: Callable[[dict[str, str]], None],
    *,
    root_block: bool = False,
) -> None:
    """Expand parallel arrays into one row per index.

    Sibling dicts with numeric values (e.g. Open-Meteo's ``current``) come
    right after the expanded columns, then top-level scalars, then all-string
    metadata dicts (e.g. ``current_units``). All sibling fields are broadcast
    across every expanded row.
    """
    ordered_blocks = sorted(
        enumerate(blocks),
        key=lambda pair: (
            -max((len(series) for series in pair[1][1].values()), default=0),
            pair[0],
        ),
    )
    block_columns: list[tuple[str, list[Any]]] = []
    for _, (name, block) in ordered_blocks:
        for column, series in block.items():
            header = f"{name}.{column}" if name else str(column)
            block_columns.append((header, series))
    height = max((len(series) for _, series in block_columns), default=0)

    record_dicts: list[tuple[str, dict[str, Any]]] = []
    metadata_dicts: list[tuple[str, dict[str, Any]]] = []
    scalar_items: list[tuple[str, Any]] = []
    if not root_block:
        block_ids = {id(block) for _, block in blocks}
        for key, value in data.items():
            if id(value) in block_ids:
                continue
            if isinstance(value, dict):
                target = record_dicts if _dict_has_number(value) else metadata_dicts
                target.append((str(key), value))
            else:
                scalar_items.append((str(key), value))

    broadcast: dict[str, str] = {}
    for key, value in record_dicts:
        _flatten_value(key, value, broadcast)
    for key, value in scalar_items:
        _set_cell(broadcast, key, _cell_text(value))
    for key, value in metadata_dicts:
        _flatten_value(key, value, broadcast)

    for index in range(height):
        row: dict[str, str] = {}
        for header, series in block_columns:
            row[header] = _cell_text(series[index]) if index < len(series) else ""
        for key, text in broadcast.items():
            row.setdefault(key, text)
        add_row(row)


_WRAPPER_KEYS = ("data", "items", "results", "records", "rows", "symbols", "values")

_DATE_TEXT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}([Tt ]\d{2}:\d{2}.*)?$|^\d{1,2}/\d{1,2}/\d{2,4}$")


def _is_number_text(value: str) -> bool:
    try:
        float(value.strip())
    except ValueError:
        return False
    return True


def _looks_like_header(first: list[Any], has_more_rows: bool) -> bool:
    """A first row is a header only if every cell is a distinct non-numeric label.

    Data rows such as ``["2024-01-01", "20.5"]`` must stay data: a cell that
    parses as a number or a date disqualifies the row as a header.
    """
    if not has_more_rows or not first:
        return False
    if not all(isinstance(cell, str) and cell.strip() for cell in first):
        return False
    if len(set(first)) != len(first):
        return False
    return not any(
        _is_number_text(cell) or _DATE_TEXT_RE.match(cell.strip()) for cell in first
    )


def _matrix_rows(data: list[list[Any]]) -> tuple[list[str], list[list[Any]]]:
    """Split an array-of-arrays into (headers, body rows) with header detection."""
    width = max((len(item) for item in data), default=0)
    if _looks_like_header(data[0], len(data) >= 2):
        headers = [str(cell) for cell in data[0]]
        if width > len(headers):
            headers.extend(
                f"column_{index}" for index in range(len(headers) + 1, width + 1)
            )
        return headers, data[1:]
    return [f"column_{index}" for index in range(1, width + 1)], data


def _primary_array(data: dict[str, Any]) -> tuple[str, list[Any]] | None:
    """Find the main records array in a wrapping object, if there is one.

    Wrapper keys (``data``, ``results``, ...) win; otherwise the largest
    list-of-objects / list-of-lists value is primary. Sibling fields are
    handled by the caller (broadcast onto every row), never discarded.
    Scalar lists are not primary: ``{"name": "x", "values": [1, 2]}`` is a
    single record, not three rows.
    """
    candidates: list[tuple[str, list[Any]]] = []
    for key, value in data.items():
        if not isinstance(value, list) or not value:
            continue
        if all(isinstance(item, dict) for item in value) or all(
            isinstance(item, list) for item in value
        ):
            candidates.append((str(key), value))
    if not candidates:
        return None
    for wrapper in _WRAPPER_KEYS:
        for key, value in candidates:
            if key == wrapper:
                return key, value
    return max(candidates, key=lambda pair: len(pair[1]))


def json_records_to_csv(raw_path: Path, csv_path: Path) -> int:
    """Convert a JSON document on disk to a CSV file, returning its size."""
    try:
        text = raw_path.read_text(encoding="utf-8-sig")
    except UnicodeDecodeError as exc:
        raise SourceFetchError("JSON payload is not valid UTF-8") from exc
    try:
        data = json.loads(text)
    except json.JSONDecodeError as exc:
        raise SourceFetchError(f"invalid JSON: {exc.msg}") from exc

    headers: list[str] = []
    rows: list[dict[str, str]] = []

    def add_row(flat: dict[str, str]) -> None:
        for key in flat:
            if key not in headers:
                headers.append(key)
        rows.append(flat)

    if isinstance(data, list):
        if data and all(isinstance(item, dict) for item in data):
            for item in data:
                flat: dict[str, str] = {}
                _flatten_mapping(item, "", flat)
                add_row(flat)
        elif data and all(isinstance(item, list) for item in data):
            headers, body = _matrix_rows(data)
            for item in body:
                rows.append(
                    {
                        headers[index]: _cell_text(item[index])
                        if index < len(item)
                        else ""
                        for index in range(len(headers))
                    }
                )
        else:
            for item in data:
                if isinstance(item, dict):
                    flat = {}
                    _flatten_mapping(item, "", flat)
                    add_row(flat)
                else:
                    add_row({"value": _cell_text(item)})
    elif isinstance(data, dict):
        if _is_columnar_block(data):
            _add_columnar_rows(data, [("", data)], add_row, root_block=True)
        else:
            blocks = [
                (str(key), value)
                for key, value in data.items()
                if _is_columnar_block(value)
            ]
            if blocks:
                _add_columnar_rows(data, blocks, add_row)
            else:
                primary = _primary_array(data)
                if primary is not None:
                    primary_key, primary_values = primary
                    siblings: dict[str, str] = {}
                    _flatten_mapping(
                        {
                            key: value
                            for key, value in data.items()
                            if str(key) != primary_key
                        },
                        "",
                        siblings,
                    )
                    if all(isinstance(item, dict) for item in primary_values):
                        for item in primary_values:
                            flat = {}
                            _flatten_mapping(item, "", flat)
                            for sib_key, sib_text in siblings.items():
                                _set_cell(flat, sib_key, sib_text)
                            add_row(flat)
                    else:
                        m_headers, body = _matrix_rows(
                            [item for item in primary_values if isinstance(item, list)]
                        )
                        for item in body:
                            flat = {
                                m_headers[index]: _cell_text(item[index])
                                if index < len(item)
                                else ""
                                for index in range(len(m_headers))
                            }
                            for sib_key, sib_text in siblings.items():
                                _set_cell(flat, sib_key, sib_text)
                            add_row(flat)
                elif len(data) == 1:
                    sole_key, sole_value = next(iter(data.items()))
                    if str(sole_key) in _WRAPPER_KEYS and isinstance(sole_value, list):
                        for item in sole_value:
                            add_row({"value": _cell_text(item)})
                    else:
                        flat = {}
                        _flatten_mapping(data, "", flat)
                        add_row(flat)
                else:
                    flat = {}
                    _flatten_mapping(data, "", flat)
                    add_row(flat)
    else:
        add_row({"value": _cell_text(data)})

    try:
        with csv_path.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.writer(handle)
            if headers:
                writer.writerow(headers)
                for row in rows:
                    writer.writerow([row.get(header, "") for header in headers])
    except OSError as exc:
        raise SourceFetchError(f"could not convert JSON response to CSV: {exc}") from exc
    return csv_path.stat().st_size


async def fetch_source_to_temp(
    *,
    url: str,
    headers: dict[str, str] | None = None,
    max_bytes: int,
    format_hint: str = "auto",
) -> tuple[Path, int]:
    """Stream a URL to a bounded temp file, returning ``(path, size)``.

    JSON responses are converted to a temporary ``.csv`` file and the raw
    download is removed; the returned path always ends in ``.csv`` or
    ``.parquet`` so the validator can scan it directly.
    """
    if urlsplit(url).scheme not in {"http", "https"}:
        raise SourceFetchError("source endpoint must be an http:// or https:// URL")

    raw_path: Path | None = None
    final_path: Path | None = None
    try:
        timeout = httpx.Timeout(30.0, connect=10.0)
        async with (
            httpx.AsyncClient(follow_redirects=True, timeout=timeout) as client,
            client.stream("GET", url, headers=headers or {}) as response,
        ):
            if response.status_code >= 400:
                raise SourceFetchError(
                    f"source API returned HTTP {response.status_code} — "
                    "check the endpoint URL in Settings and try Pull now again"
                )
            raw_path = _new_temp(".download")
            total = 0
            with raw_path.open("wb") as handle:
                async for chunk in response.aiter_bytes(64 * 1024):
                    total += len(chunk)
                    if total > max_bytes:
                        raise FileTooLargeError(
                            f"source file exceeds the {max_bytes // (1024 * 1024)} MB upload limit"
                        )
                    handle.write(chunk)
            resolved = _detect_format(
                str(response.url),
                response.headers.get("content-type", ""),
                format_hint,
                raw_path,
            )

        if resolved == "json":
            final_path = _new_temp(".csv")
            csv_size = json_records_to_csv(raw_path, final_path)
            if csv_size > max_bytes:
                raise FileTooLargeError(
                    f"source file exceeds the {max_bytes // (1024 * 1024)} MB upload limit"
                )
            raw_path.unlink(missing_ok=True)
            raw_path = None
            result = (final_path, csv_size)
            final_path = None
            return result

        suffix = ".parquet" if resolved == "parquet" else ".csv"
        final_path = raw_path.with_suffix(suffix)
        os.replace(raw_path, final_path)
        raw_path = None
        result = (final_path, total)
        final_path = None
        return result
    except (SourceFetchError, FileTooLargeError):
        if raw_path is not None:
            raw_path.unlink(missing_ok=True)
        if final_path is not None:
            final_path.unlink(missing_ok=True)
        raise
    except httpx.HTTPError as exc:
        if raw_path is not None:
            raw_path.unlink(missing_ok=True)
        if final_path is not None:
            final_path.unlink(missing_ok=True)
        raise SourceFetchError(f"could not reach source API: {exc}") from exc
    except Exception:
        if raw_path is not None:
            raw_path.unlink(missing_ok=True)
        if final_path is not None:
            final_path.unlink(missing_ok=True)
        raise
