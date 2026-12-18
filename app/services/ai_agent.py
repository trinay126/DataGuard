"""AI helpers: plain-English rule contracts + user-scoped SLA Copilot.

Both features work without an API key through deterministic local logic,
and upgrade to any OpenAI-compatible LLM (Groq by default, OpenRouter, …)
when ``LLM_API_KEY`` is configured. Copilot tools always filter by the
authenticated ``user_id``; the model never supplies or overrides it.
"""

from __future__ import annotations

import json
import logging
import re
from collections import Counter
from typing import Any

import httpx
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.models.db import Dataset, IngestionRun, LiveSnapshot, QuarantineRow, RunStatus
from app.schemas.contracts import (
    ChatResponse,
    ContractGenerateResponse,
    NumericRange,
    RuleConfig,
    ToolCallOut,
)
from app.services.ingestion import checks_from_json
from app.services.llm_providers import (
    LLMConfig,
    build_llm_request,
    env_llm_config,
    parse_llm_response,
    resolve_llm_config,
)
from app.services.sla import compute_sla_snapshot
from app.services.validator import _profile_from_samples

logger = logging.getLogger(__name__)

EMAIL_REGEX = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
PHONE_REGEX = r"^\+?[0-9 ()-]{7,20}$"


class ContractParseError(Exception):
    """Plain-English description could not be mapped to any rule."""


class ToolArgumentError(Exception):
    """The model proposed a tool call that failed schema validation."""


# =====================================================================
# Local rule-based contract generator
# =====================================================================
_TOKEN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_AND_SPLIT_RE = re.compile(
    r"\s+and\s+(?=[A-Za-z_][A-Za-z0-9_]*\s+(?:must|should|cannot|can't|matches|between|within|"
    r"is\s+(?:unique|not\s+null|non[-\s]?null|a\s+primary\s+key|required\s+to\s+be)|"
    r"are\s+(?:unique|not\s+null|non[-\s]?null|required\s+to\s+be)))",
    re.IGNORECASE,
)

_STOPWORDS = {
    "a", "an", "the", "and", "or", "but", "with", "without", "for", "from", "to", "in",
    "on", "of", "at", "by", "as", "is", "are", "was", "were", "be", "been", "being",
    "must", "should", "shall", "will", "can", "could", "may", "might", "need", "needs",
    "has", "have", "had", "do", "does", "did", "not", "no", "non", "null", "nulls",
    "none", "empty", "blank", "missing", "present", "required", "require", "requires",
    "mandatory", "column", "columns", "field", "fields", "dataset", "datasets", "data",
    "table", "schema", "row", "rows", "record", "records", "value", "values", "unique",
    "duplicate", "duplicates", "distinct", "primary", "key", "between", "within", "range",
    "min", "minimum", "max", "maximum", "least", "most", "more", "less", "than", "greater",
    "lower", "upper", "above", "below", "under", "over", "up", "positive", "negative",
    "nonnegative", "integer", "int", "float", "number", "numeric", "string", "text",
    "date", "datetime", "bool", "boolean", "regex", "pattern", "match", "matches",
    "format", "valid", "proper", "correct", "standard", "address", "allowed", "allow",
    "only", "all", "every", "each", "any", "some", "if", "then", "when", "it", "its",
    "this", "that", "these", "those", "their", "there", "here", "we", "you", "i", "our",
    "your", "ensure", "check", "validate", "verify", "make", "sure", "also", "plus",
    "well", "like", "looks", "look", "tier", "t1", "t2", "t3", "mission", "critical",
    "operational", "experimental", "strict", "soft", "baseline", "percent", "percentage",
    "pct", "zero", "one", "two", "three", "equal", "equals", "exactly", "approximately",
    "around", "about", "per", "cent", "both", "either", "neither", "nor", "so", "such",
    "via", "using", "use", "used", "contains", "contain", "include", "includes",
    "including", "containing", "exist", "exists", "found", "accept", "accepts",
    "accepted", "reject", "rejects", "rejected", "outside", "inside", "limit", "limits",
    "bounded", "bounds", "bound", "rule", "rules", "contract", "contracts", "policy",
    "policies", "quality", "fill", "filled", "non-empty", "non-null", "digits", "letters",
    "characters", "older", "younger", "higher", "smaller", "whatever", "anywhere",
}

_REQUIRED_HINT = re.compile(
    r"(?:\b(?:required|require|requires|mandatory|must\s+(?:contain|include|have)|"
    r"should\s+(?:contain|include|have))\b|"
    r"\b(?:columns?|fields?)\s*(?::|are\b|include\b))",
    re.IGNORECASE,
)
_NON_NULL_HINT = re.compile(
    r"(?:no\s+nulls?|no\s+null\s+values?|not\s+null|non[-\s]?null|no\s+empt(?:y|ies)|"
    r"non[-\s]?empty|not\s+empty|cannot\s+be\s+(?:null|empty|blank|missing)|"
    r"can't\s+be\s+(?:null|empty|blank|missing)|"
    r"must\s+not\s+be\s+(?:null|empty|blank|missing)|must\s+be\s+(?:present|filled)|"
    r"no\s+missing\s+values?|without\s+nulls?|"
    r"nulls?\s+(?:are|is)\s+not\s+allowed|"
    r"empty\s+values?\s+(?:are|is)\s+not\s+allowed|"
    r"forbid\s+nulls?|disallow\s+nulls?)",
    re.IGNORECASE,
)
_UNIQUE_HINT = re.compile(
    r"\b(?:unique|no\s+duplicates?|no\s+duplicate\s+values?|without\s+duplicates?|"
    r"distinct|dedup\w*|primary\s+key)\b",
    re.IGNORECASE,
)
_VALID_HINT = re.compile(
    r"\b(?:valid|format|regex|pattern|matches?|proper|correct|standard|looks?\s+like)\b",
    re.IGNORECASE,
)
# A regex token may contain commas/braces/parentheses, e.g. ^[0-9]{10,15}$
_PATTERN_TOKEN = r"((?:[^\s,;{}\[\]()]|\[[^\]]*\]|\{[^}]*\}|\([^)]*\))+)"
_QUOTED_PATTERN_RE = re.compile(
    r"(?:matches|match|regex(?:\s+pattern)?|pattern)\b[^`'\"]*?[`'\"]([^`'\"]+)[`'\"]",
    re.IGNORECASE,
)
_PATTERN_AFTER_MATCH_RE = re.compile(
    rf"(?:matches|match)\s+(?:the\s+)?(?:regex|pattern)\s*(?:of|is|:|=)?\s*{_PATTERN_TOKEN}",
    re.IGNORECASE,
)
_PLAIN_MATCH_RE = re.compile(
    rf"(?:matches|match)\s+(?:the\s+)?(?:regex\s+|pattern\s+)?{_PATTERN_TOKEN}",
    re.IGNORECASE,
)
_REGEX_CLAUSE_RE = re.compile(
    rf"\bregex\s*(?:is|:|=)?\s*{_PATTERN_TOKEN}", re.IGNORECASE
)
_PATTERN_META_RE = re.compile(r"[\^$.*+?()\[\]{}|\\]")

_NUM = r"-?\d+(?:\.\d+)?"
_BETWEEN_WITH_COL_RE = re.compile(
    rf"([A-Za-z_][A-Za-z0-9_]*)\s+(?:must\s+|should\s+)?(?:be\s+)?"
    rf"(?:between|within|from|in\s+the\s+range(?:\s+of)?)\s+({_NUM})\s*(?:and|to|-)\s*({_NUM})",
    re.IGNORECASE,
)
_BETWEEN_NO_COL_RE = re.compile(
    rf"(?:between|within|from)\s+({_NUM})\s*(?:and|to|-)\s*({_NUM})", re.IGNORECASE
)
_DASH_RANGE_RE = re.compile(
    rf"([A-Za-z_][A-Za-z0-9_]*)\s+(?:must\s+|should\s+)?(?:be\s+)?({_NUM})\s*(?:-|to)\s*({_NUM})",
    re.IGNORECASE,
)
_MIN_COL_PATTERNS = [
    (
        rf"([A-Za-z_][A-Za-z0-9_]*)\s+(?:must\s+|should\s+)?(?:be\s+)?"
        rf"(?:>=|at\s+least|min(?:imum)?(?:\s+of)?|no\s+less\s+than|greater\s+than\s+or\s+equal\s+to)\s*({_NUM})"
    ),
    rf"(?:min|minimum)\s+(?:value\s+)?(?:for\s+|of\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*(?:is|=|:|of)?\s*({_NUM})",
    rf"([A-Za-z_][A-Za-z0-9_]*)\s+(?:min|minimum)\s*(?:is|=|:)?\s*({_NUM})",
    rf"([A-Za-z_][A-Za-z0-9_]*)\s+(?:must\s+|should\s+)?be\s+({_NUM})\s+or\s+(?:older|more|higher|above|greater)",
]
_MIN_GENERIC_RE = re.compile(
    rf"(?<![A-Za-z0-9_])(?:>=|at\s+least|min(?:imum)?(?:\s+of)?|no\s+less\s+than)\s*({_NUM})",
    re.IGNORECASE,
)
_MAX_COL_PATTERNS = [
    (
        rf"([A-Za-z_][A-Za-z0-9_]*)\s+(?:must\s+|should\s+)?(?:be\s+)?"
        rf"(?:<=|at\s+most|max(?:imum)?(?:\s+of)?|no\s+more\s+than|less\s+than\s+or\s+equal\s+to|up\s+to)\s*({_NUM})"
    ),
    rf"(?:max|maximum)\s+(?:value\s+)?(?:for\s+|of\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*(?:is|=|:|of)?\s*({_NUM})",
    rf"([A-Za-z_][A-Za-z0-9_]*)\s+(?:max|maximum)\s*(?:is|=|:)?\s*({_NUM})",
    rf"([A-Za-z_][A-Za-z0-9_]*)\s+(?:must\s+|should\s+)?be\s+({_NUM})\s+or\s+(?:younger|less|lower|below|smaller)",
]
_MAX_GENERIC_RE = re.compile(
    rf"(?<![A-Za-z0-9_])(?:<=|at\s+most|max(?:imum)?(?:\s+of)?|no\s+more\s+than|up\s+to)\s*({_NUM})",
    re.IGNORECASE,
)
_POSITIVE_RE = re.compile(
    r"([A-Za-z_][A-Za-z0-9_]*)\s+(?:must\s+|should\s+)?(?:be\s+)?(?:positive|non[-\s]?negative)\b",
    re.IGNORECASE,
)
_NEGATIVE_RE = re.compile(
    r"([A-Za-z_][A-Za-z0-9_]*)\s+(?:must\s+|should\s+)?(?:be\s+)?negative\b",
    re.IGNORECASE,
)


def _dedupe(values: list[str]) -> list[str]:
    result: list[str] = []
    for value in values:
        if value not in result:
            result.append(value)
    return result


def _extract_columns(text: str) -> list[str]:
    columns: list[str] = []
    for token in _TOKEN_RE.findall(text):
        lowered = token.lower()
        if lowered in _STOPWORDS or len(lowered) > 60:
            continue
        if lowered not in columns:
            columns.append(lowered)
    return columns


def _split_clauses(description: str) -> list[str]:
    normalized = description.replace("\r", "\n")
    rough = re.split(r"[;\n]+|\.(?=\s|$)", normalized)
    clauses: list[str] = []
    for part in rough:
        for sub in _AND_SPLIT_RE.split(part):
            cleaned = sub.strip(" ,\t")
            if cleaned:
                clauses.append(cleaned)
    return clauses


def _clean_pattern(token: str) -> str:
    return token.strip().strip("`'\"").rstrip(",;")


def _explicit_pattern(clause: str) -> str | None:
    match = _QUOTED_PATTERN_RE.search(clause)
    if match:
        return _clean_pattern(match.group(1))
    match = _PATTERN_AFTER_MATCH_RE.search(clause)
    if match:
        candidate = _clean_pattern(match.group(1))
        if candidate.lower() not in {"the", "a", "an", "regex", "pattern"}:
            return candidate
    match = _PLAIN_MATCH_RE.search(clause)
    if match:
        candidate = _clean_pattern(match.group(1))
        if _PATTERN_META_RE.search(candidate):
            return candidate
    match = _REGEX_CLAUSE_RE.search(clause)
    if match:
        candidate = _clean_pattern(match.group(1))
        if _PATTERN_META_RE.search(candidate):
            return candidate
    return None


def _strip_pattern_text(clause: str) -> str:
    """Remove regex literals before extracting column-name candidates."""
    text = clause
    for pattern_re in (
        _QUOTED_PATTERN_RE,
        _PATTERN_AFTER_MATCH_RE,
        _PLAIN_MATCH_RE,
        _REGEX_CLAUSE_RE,
    ):
        text = pattern_re.sub(" ", text)
    return text


_LABEL_PREFIX_RE = re.compile(
    r"^(?:(?:tier\s*[123]|t[123])\s+)?[A-Za-z0-9_ -]{1,60}:\s*"
    r"(?=(?:require|required|columns?|fields?|no\b|not\b|must\b|should\b|unique\b|regex\b|pattern\b))",
    re.IGNORECASE,
)


def _merge_range(
    ranges: dict[str, dict[str, float]], column: str, low: float | None, high: float | None
) -> None:
    if low is None and high is None:
        return
    entry = ranges.setdefault(column, {})
    if low is not None:
        entry["min"] = float(low)
    if high is not None:
        entry["max"] = float(high)


def _parse_numeric_ranges(clause: str, columns: list[str]) -> dict[str, dict[str, float]]:
    ranges: dict[str, dict[str, float]] = {}
    if not columns:
        return ranges
    primary = columns[0]

    def resolve(candidate: str | None) -> str:
        if candidate and candidate.lower() in columns:
            return candidate.lower()
        return primary

    between = _BETWEEN_WITH_COL_RE.search(clause)
    if between:
        column = resolve(between.group(1))
        _merge_range(ranges, column, float(between.group(2)), float(between.group(3)))
    else:
        between = _BETWEEN_NO_COL_RE.search(clause)
        if between:
            _merge_range(ranges, primary, float(between.group(1)), float(between.group(2)))
        else:
            dash = _DASH_RANGE_RE.search(clause)
            if dash:
                _merge_range(
                    ranges, resolve(dash.group(1)), float(dash.group(2)), float(dash.group(3))
                )

    for pattern in _MIN_COL_PATTERNS:
        for match in re.finditer(pattern, clause, re.IGNORECASE):
            _merge_range(ranges, resolve(match.group(1)), float(match.group(2)), None)
    for match in _MIN_GENERIC_RE.finditer(clause):
        _merge_range(ranges, primary, float(match.group(1)), None)

    for pattern in _MAX_COL_PATTERNS:
        for match in re.finditer(pattern, clause, re.IGNORECASE):
            _merge_range(ranges, resolve(match.group(1)), None, float(match.group(2)))
    for match in _MAX_GENERIC_RE.finditer(clause):
        _merge_range(ranges, primary, None, float(match.group(1)))

    for match in _POSITIVE_RE.finditer(clause):
        _merge_range(ranges, resolve(match.group(1)), 0.0, None)
    for match in _NEGATIVE_RE.finditer(clause):
        _merge_range(ranges, resolve(match.group(1)), None, 0.0)
    return ranges


def parse_rule_description(description: str) -> RuleConfig:
    """Deterministically convert common plain-English contracts to RuleConfig."""
    required: list[str] = []
    non_null: list[str] = []
    unique: list[str] = []
    regex_rules: dict[str, str] = {}
    numeric_ranges: dict[str, dict[str, float]] = {}
    seen_columns: list[str] = []

    for raw_clause in _split_clauses(description):
        clause = _LABEL_PREFIX_RE.sub("", raw_clause)
        pattern = _explicit_pattern(clause)
        columns = _extract_columns(_strip_pattern_text(clause))
        for column in columns:
            if column not in seen_columns:
                seen_columns.append(column)

        if _REQUIRED_HINT.search(clause) and columns:
            required.extend(columns)

        if _NON_NULL_HINT.search(clause):
            targets = columns
            if not targets and re.search(r"\b(?:anywhere|all\s+columns?|every\s+column)\b", clause, re.IGNORECASE):
                targets = required or seen_columns
            non_null.extend(targets)

        if _UNIQUE_HINT.search(clause) and columns:
            unique.extend(columns)

        if pattern and columns:
            for column in columns:
                regex_rules[column] = pattern
        elif columns:
            email_columns = [column for column in columns if "email" in column]
            if email_columns and _VALID_HINT.search(clause):
                for column in email_columns:
                    regex_rules[column] = EMAIL_REGEX
            phone_columns = [column for column in columns if "phone" in column]
            if phone_columns and _VALID_HINT.search(clause):
                for column in phone_columns:
                    regex_rules[column] = PHONE_REGEX

        for column, bounds in _parse_numeric_ranges(clause, columns).items():
            _merge_range(
                numeric_ranges, column, bounds.get("min"), bounds.get("max")
            )

    if not any([required, non_null, unique, regex_rules, numeric_ranges]):
        raise ContractParseError(
            "Could not derive any rules from that description. Try naming columns and rules, "
            "for example: 'Required columns id, email, age; email must be valid and not null; "
            "age between 0 and 120; id must be unique.'"
        )

    payload: dict[str, Any] = {
        "required_columns": _dedupe(required),
        "non_null_columns": _dedupe(non_null),
        "unique_columns": _dedupe(unique),
        "regex_rules": regex_rules,
        "numeric_ranges": {
            column: NumericRange(**bounds) for column, bounds in numeric_ranges.items()
        },
    }
    try:
        return RuleConfig.model_validate(payload)
    except ValidationError as exc:
        raise ContractParseError(f"generated rules were invalid: {exc.errors()[0]['msg']}") from exc


def _has_rules(config: RuleConfig) -> bool:
    return bool(
        config.required_columns
        or config.non_null_columns
        or config.unique_columns
        or config.regex_rules
        or config.numeric_ranges
    )


def explain_rule_config(config: RuleConfig, prefix: str = "Parsed rules") -> str:
    parts: list[str] = []
    if config.required_columns:
        parts.append("required columns: " + ", ".join(config.required_columns))
    if config.non_null_columns:
        parts.append("not null: " + ", ".join(config.non_null_columns))
    if config.unique_columns:
        parts.append("unique: " + ", ".join(config.unique_columns))
    if config.regex_rules:
        parts.append("regex: " + ", ".join(sorted(config.regex_rules)))
    if config.numeric_ranges:
        bounds: list[str] = []
        for column, item in config.numeric_ranges.items():
            low = "-∞" if item.min is None else f"{item.min:g}"
            high = "∞" if item.max is None else f"{item.max:g}"
            bounds.append(f"{column} in [{low}, {high}]")
        parts.append("ranges: " + "; ".join(bounds))
    return f"{prefix}: " + "; ".join(parts) + "." if parts else prefix + "."


# =====================================================================
# OpenAI-compatible client
# =====================================================================
async def _llm_chat(
    config: LLMConfig | None,
    messages: list[dict[str, Any]],
    *,
    tools: list[dict[str, Any]] | None = None,
    tool_choice: str | None = None,
    response_format: dict[str, Any] | None = None,
    temperature: float = 0.1,
    max_tokens: int = 1024,
) -> dict[str, Any] | None:
    """Call the configured provider; returns a normalized response or None."""
    if config is None:
        return None
    url, headers, payload = build_llm_request(
        config,
        messages,
        tools=tools,
        tool_choice=tool_choice,
        response_format=response_format,
        temperature=temperature,
        max_tokens=max_tokens,
    )
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(30.0, connect=10.0)) as client:
            response = await client.post(url, headers=headers, json=payload)
            response.raise_for_status()
            return parse_llm_response(config, response.json())
    except Exception as exc:  # pragma: no cover - network dependent
        logger.warning("LLM request failed; using deterministic fallback: %s", exc)
        return None


def _message_content(response: dict[str, Any]) -> str:
    if isinstance(response, dict) and isinstance(response.get("content"), str):
        return response["content"]
    try:
        content = response["choices"][0]["message"].get("content")
    except (KeyError, IndexError, TypeError):
        return ""
    return content if isinstance(content, str) else ""


def _extract_json_object(content: str) -> dict[str, Any]:
    text = content.strip()
    if text.startswith("```"):
        text = re.sub(r"^```[a-zA-Z0-9_-]*\s*", "", text)
        text = re.sub(r"\s*```$", "", text)
    start, end = text.find("{"), text.rfind("}")
    if start == -1 or end == -1 or end <= start:
        raise ValueError("no JSON object found")
    data = json.loads(text[start : end + 1])
    if not isinstance(data, dict):
        raise TypeError("LLM response must be a JSON object")
    return data


_CONTRACT_SYSTEM_PROMPT = """You convert plain-English data-quality requirements into a strict JSON rule contract.
Return ONLY JSON with this shape:
{"rule_config": {"required_columns": [str], "non_null_columns": [str], "unique_columns": [str],
 "regex_rules": {column: regex}, "numeric_ranges": {column: {"min": number|null, "max": number|null}}},
 "explanation": "one short sentence"}
Rules:
- Use only the five RuleConfig keys; omit nothing.
- Column names are snake_case identifiers taken from the description.
- Regexes use Rust/RE2 syntax (no lookarounds or backreferences); anchor with ^...$ for full-match validation.
- numeric_ranges bounds are inclusive; at least one of min/max must be a number.
- Every column referenced by a rule must also appear in required_columns.
- Do not invent columns that are not mentioned."""


async def _llm_contract(
    description: str, config: LLMConfig
) -> ContractGenerateResponse | None:
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": _CONTRACT_SYSTEM_PROMPT},
        {"role": "user", "content": description},
    ]
    for attempt in range(2):
        response = await _llm_chat(
            config,
            messages,
            response_format={"type": "json_object"},
            temperature=0.0,
            max_tokens=2048,
        )
        if response is None:
            return None
        content = _message_content(response)
        try:
            data = _extract_json_object(content)
            raw_config = data.get("rule_config", data)
            config = RuleConfig.model_validate(raw_config)
            if not _has_rules(config):
                raise ValueError("rule_config is empty")
            explanation = data.get("explanation")
            if not isinstance(explanation, str) or not explanation.strip():
                explanation = explain_rule_config(config, "AI-generated contract")
            return ContractGenerateResponse(
                rule_config=config, source="llm", explanation=explanation.strip()
            )
        except (ValueError, TypeError, ValidationError) as exc:
            if attempt == 0:
                messages.extend(
                    [
                        {"role": "assistant", "content": content or "{}"},
                        {
                            "role": "user",
                            "content": f"That JSON failed validation ({exc}). Return corrected JSON only.",
                        },
                    ]
                )
                continue
            logger.warning("LLM contract invalid after retry: %s", exc)
            return None
    return None


async def generate_rule_contract(
    description: str, settings: Settings, llm_config: LLMConfig | None = None
) -> ContractGenerateResponse:
    """Use the LLM when configured, otherwise the deterministic parser."""
    config = llm_config if llm_config is not None else env_llm_config(settings)
    if config is not None:
        result = await _llm_contract(description, config)
        if result is not None:
            return result
    config = parse_rule_description(description)
    return ContractGenerateResponse(
        rule_config=config,
        source="rules",
        explanation=explain_rule_config(config, "Parsed locally (rule-based fallback)"),
    )


# =====================================================================
# User-scoped Copilot tools
# =====================================================================
TOOL_DEFINITIONS: list[dict[str, Any]] = [
    {
        "type": "function",
        "function": {
            "name": "get_dataset_sla_stats",
            "description": (
                "Get the caller's SLA compliance %, active breaches, unresolved alerts, "
                "per-check metrics (Strict, Balanced, Baseline), and per-dataset freshness status."
            ),
            "parameters": {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_recent_failed_runs",
            "description": (
                "Get the caller's most recent WARNED or BLOCKED ingestion runs with "
                "invalid-row counts and top failure reasons."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 20,
                        "description": "How many runs to return (default 5).",
                    }
                },
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_column_profile",
            "description": (
                "Get the latest full-scan column profile per dataset: schema (column names and "
                "inferred types), null counts and percentages, distinct counts, numeric ranges, "
                "and sample/top values from the most recent ingestion snapshot."
            ),
            "parameters": {
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_quarantine_samples",
            "description": (
                "Get the caller's most recent quarantined rows with failure reasons and raw row data."
            ),
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 20,
                        "description": "How many rows to return (default 5).",
                    }
                },
                "additionalProperties": False,
            },
        },
    },
]

TOOL_NAMES = {tool["function"]["name"] for tool in TOOL_DEFINITIONS}


def _clamp_limit(args: dict[str, Any]) -> int:
    if set(args) - {"limit"}:
        raise ToolArgumentError("unexpected tool arguments")
    limit = args.get("limit", 5)
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ToolArgumentError("limit must be an integer")
    if not 1 <= limit <= 20:
        raise ToolArgumentError("limit must be between 1 and 20")
    return limit


async def _tool_sla_stats(
    db: AsyncSession,
    user_id: str,
    settings: Settings,
    dataset_id: str | None = None,
) -> tuple[dict[str, Any], str]:
    snapshot = await compute_sla_snapshot(
        db,
        user_id,
        cache_ttl_seconds=settings.sla_cache_ttl_seconds,
        dataset_id=dataset_id,
    )
    payload = snapshot.model_dump(mode="json")
    summary = (
        f"{snapshot.total_datasets} dataset(s), {snapshot.compliance_pct:g}% compliant, "
        f"{snapshot.active_breaches} active breach(es), "
        f"{snapshot.unresolved_alerts} unresolved alert(s)"
    )
    return payload, summary


async def _tool_recent_failed_runs(
    db: AsyncSession,
    user_id: str,
    limit: int,
    dataset_id: str | None = None,
) -> tuple[dict[str, Any], str]:
    stmt = (
        select(IngestionRun, Dataset)
        .join(Dataset, IngestionRun.dataset_id == Dataset.id)
        .where(
            Dataset.owner_id == user_id,
            IngestionRun.status.in_([RunStatus.WARNED, RunStatus.BLOCKED]),
        )
    )
    if dataset_id is not None:
        stmt = stmt.where(IngestionRun.dataset_id == dataset_id)
    rows = (
        await db.execute(
            stmt.order_by(IngestionRun.created_at.desc(), IngestionRun.id.desc()).limit(limit)
        )
    ).all()
    run_ids = [run.id for run, _ in rows]
    reasons_by_run: dict[str, list[str]] = {run_id: [] for run_id in run_ids}
    if run_ids:
        reasons = (
            await db.execute(
                select(QuarantineRow.run_id, QuarantineRow.failure_reason).where(
                    QuarantineRow.run_id.in_(run_ids)
                )
            )
        ).all()
        for run_id, reason in reasons:
            reasons_by_run.setdefault(run_id, []).append(reason)

    runs: list[dict[str, Any]] = []
    for run, dataset in rows:
        tag_counts: Counter[str] = Counter()
        for reason in reasons_by_run.get(run.id, []):
            for tag in reason.split("; "):
                if tag:
                    tag_counts[tag] += 1
        runs.append(
            {
                "run_id": run.id,
                "dataset_id": dataset.id,
                "dataset_name": dataset.name,
                "source_type": run.source_type.value,
                "status": run.status.value,
                "total_rows": run.total_rows,
                "valid_rows": run.valid_rows,
                "invalid_rows": run.invalid_rows,
                "execution_ms": run.execution_ms,
                "checks": {
                    check.key: check.status.value
                    for check in checks_from_json(run.check_results)
                },
                "created_at": run.created_at.isoformat() if run.created_at else None,
                "top_failures": [
                    {"tag": tag, "rows": count}
                    for tag, count in tag_counts.most_common(5)
                ],
            }
        )
    return {"runs": runs, "count": len(runs)}, f"{len(runs)} recent warned/blocked run(s)"


async def _tool_quarantine_samples(
    db: AsyncSession,
    user_id: str,
    limit: int,
    dataset_id: str | None = None,
) -> tuple[dict[str, Any], str]:
    stmt = (
        select(QuarantineRow, IngestionRun, Dataset)
        .join(IngestionRun, QuarantineRow.run_id == IngestionRun.id)
        .join(Dataset, QuarantineRow.dataset_id == Dataset.id)
        .where(Dataset.owner_id == user_id)
    )
    if dataset_id is not None:
        stmt = stmt.where(QuarantineRow.dataset_id == dataset_id)
    rows = (
        await db.execute(
            stmt.order_by(IngestionRun.created_at.desc(), QuarantineRow.row_number.asc()).limit(
                limit
            )
        )
    ).all()
    samples = [
        {
            "id": row.id,
            "run_id": row.run_id,
            "dataset_name": dataset.name,
            "source_type": run.source_type.value,
            "run_status": run.status.value,
            "row_number": row.row_number,
            "failure_reason": row.failure_reason,
            "raw_data": row.raw_data,
            "replayed": row.replayed,
            "created_at": run.created_at.isoformat() if run.created_at else None,
        }
        for row, run, dataset in rows
    ]
    return {"samples": samples, "count": len(samples)}, f"{len(samples)} quarantined sample row(s)"


async def _tool_column_profile(
    db: AsyncSession,
    user_id: str,
    dataset_id: str | None = None,
) -> tuple[dict[str, Any], str]:
    stmt = select(Dataset).where(Dataset.owner_id == user_id)
    if dataset_id is not None:
        stmt = stmt.where(Dataset.id == dataset_id)
    else:
        stmt = stmt.order_by(Dataset.created_at.desc(), Dataset.id.desc()).limit(10)
    datasets = (await db.execute(stmt)).scalars().all()

    entries: list[dict[str, Any]] = []
    for dataset in datasets:
        snapshot = (
            await db.execute(
                select(LiveSnapshot)
                .where(LiveSnapshot.dataset_id == dataset.id)
                .order_by(LiveSnapshot.created_at.desc(), LiveSnapshot.id.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        base: dict[str, Any] = {
            "dataset_id": dataset.id,
            "dataset_name": dataset.name,
            "source_type": dataset.source_type.value,
            "has_snapshot": snapshot is not None,
        }
        if snapshot is None:
            entries.append(
                {**base, "columns": [], "profile": [], "total_null_cells": 0, "worst_columns": []}
            )
            continue
        sampled = not snapshot.column_profile
        profile = snapshot.column_profile or _profile_from_samples(
            list(snapshot.columns or []), list(snapshot.rows or [])
        )
        worst = sorted(
            profile, key=lambda entry: float(entry.get("null_pct") or 0), reverse=True
        )[:5]
        entries.append(
            {
                **base,
                "sampled": sampled,
                "run_id": snapshot.run_id,
                "status": snapshot.status.value,
                "total_rows": snapshot.total_rows,
                "valid_rows": snapshot.valid_rows,
                "invalid_rows": snapshot.invalid_rows,
                "columns": list(snapshot.columns or []),
                "total_null_cells": sum(int(entry.get("null_count") or 0) for entry in profile),
                "worst_columns": [
                    {
                        "name": entry.get("name"),
                        "inferred_type": entry.get("inferred_type"),
                        "null_count": entry.get("null_count"),
                        "null_pct": entry.get("null_pct"),
                        "distinct_count": entry.get("distinct_count"),
                    }
                    for entry in worst
                ],
                "profile": profile,
            }
        )
    return {"datasets": entries, "count": len(entries)}, (
        f"column profile(s) for {len(entries)} dataset(s)"
    )


async def execute_tool(
    db: AsyncSession,
    user_id: str,
    name: str,
    arguments: dict[str, Any],
    settings: Settings,
    *,
    dataset_id: str | None = None,
) -> tuple[dict[str, Any], str]:
    """Validate and execute one whitelisted tool with mandatory user scoping.

    ``dataset_id`` is supplied by the trusted request context (never by the
    model) and narrows every tool to a single owned dataset.
    """
    if not isinstance(arguments, dict):
        raise ToolArgumentError("arguments must be an object")
    if name == "get_dataset_sla_stats":
        if arguments:
            raise ToolArgumentError("get_dataset_sla_stats takes no arguments")
        return await _tool_sla_stats(db, user_id, settings, dataset_id=dataset_id)
    if name == "get_recent_failed_runs":
        return await _tool_recent_failed_runs(
            db, user_id, _clamp_limit(arguments), dataset_id=dataset_id
        )
    if name == "get_quarantine_samples":
        return await _tool_quarantine_samples(
            db, user_id, _clamp_limit(arguments), dataset_id=dataset_id
        )
    if name == "get_column_profile":
        if arguments:
            raise ToolArgumentError("get_column_profile takes no arguments")
        return await _tool_column_profile(db, user_id, dataset_id=dataset_id)
    raise ToolArgumentError(f"unknown tool '{name}'")


_COPILOT_SYSTEM_PROMPT = (
    "You are DataGuard's SLA Copilot. Answer using ONLY facts returned by the tools.\n"
    "Call tools to inspect the authenticated user's datasets, SLA status, recent failed runs, "
    "and quarantine samples.\n"
    "Every validation run evaluates three checks: Strict, Balanced, and Baseline. The overall "
    "run status follows the Balanced gate (up to 2% soft failures warn; hard failures block).\n"
    "If the user asks about failures, warnings, alerts, breaches, root causes, or quarantined "
    "rows, call get_recent_failed_runs and get_quarantine_samples in addition to "
    "get_dataset_sla_stats.\n"
    "If the user asks about schema, columns, data types, null counts, distinct values, "
    "sample/top values, or live/auto-pulled data, call get_column_profile and report the "
    "actual column names, types, and null counts it returns.\n"
    "Be concise (under 180 words), explain the likely root cause and the next action, and never "
    "invent dataset names or numbers. Use short bullet lists where helpful."
)


async def _llm_copilot(
    db: AsyncSession,
    user_id: str,
    message: str,
    settings: Settings,
    dataset_id: str | None = None,
    llm_config: LLMConfig | None = None,
) -> ChatResponse | None:
    if llm_config is None:
        return None
    messages: list[dict[str, Any]] = [
        {"role": "system", "content": _COPILOT_SYSTEM_PROMPT},
        {"role": "user", "content": message},
    ]
    first = await _llm_chat(
        llm_config,
        messages,
        tools=TOOL_DEFINITIONS,
        tool_choice="auto",
        temperature=0.1,
    )
    if first is None:
        return None
    tool_calls = first.get("tool_calls") or []
    if not isinstance(tool_calls, list) or not tool_calls:
        # AI-only Copilot: a direct text answer from the model is used as-is
        # (some providers/models answer without tool calls); never fall back
        # to the local engine.
        direct = (first.get("content") or "").strip() if isinstance(first, dict) else ""
        if direct:
            return ChatResponse(answer=direct, tools_used=[], source="llm")
        return None
    if len(tool_calls) > 6:
        return None

    messages.append(
        {
            "role": "assistant",
            "content": first.get("content") or None,
            "tool_calls": [
                {
                    "id": call.get("id", call.get("name", "")),
                    "type": "function",
                    "function": {
                        "name": call.get("name", ""),
                        "arguments": json.dumps(call.get("arguments") or {}),
                    },
                }
                for call in tool_calls
            ],
        }
    )
    tools_used: list[ToolCallOut] = []
    for call in tool_calls:
        name = call.get("name")
        arguments = call.get("arguments") or {}
        if name not in TOOL_NAMES:
            return None
        try:
            if not isinstance(arguments, dict):
                raise ToolArgumentError("arguments must be an object")
            result, summary = await execute_tool(
                db, user_id, name, arguments, settings, dataset_id=dataset_id
            )
        except ToolArgumentError:
            return None
        tools_used.append(ToolCallOut(name=name, arguments=arguments, summary=summary))
        messages.append(
            {
                "role": "tool",
                "tool_call_id": call.get("id", name),
                "name": name,
                "content": json.dumps(result, default=str),
            }
        )

    second = await _llm_chat(llm_config, messages, temperature=0.2)
    if second is None:
        return None
    answer = _message_content(second).strip()
    if not answer:
        return None
    return ChatResponse(answer=answer, tools_used=tools_used, source="llm")


def _ai_unavailable_answer(config: LLMConfig | None) -> ChatResponse:
    if config is None:
        answer = (
            "AI Copilot is not configured. Add your own AI key using AI settings "
            "at the top of Copilot (OpenAI, Gemini, Claude, Groq, NVIDIA, or DeepSeek), "
            "or set a server LLM_API_KEY. Copilot chat is AI-only and does not fall "
            "back to the local rules engine."
        )
    else:
        answer = (
            f"The AI provider ({config.provider} · {config.model}) could not complete "
            "this request. Check your key and model in AI settings, then try again. "
            "Copilot chat does not fall back to the local rules engine."
        )
    return ChatResponse(answer=answer, tools_used=[], source="unavailable")


async def chat_copilot(
    db: AsyncSession,
    user_id: str,
    message: str,
    settings: Settings,
    dataset_id: str | None = None,
) -> ChatResponse:
    """Answer an SLA question with AI only — no local-engine fallback."""
    llm_config, _source = await resolve_llm_config(db, user_id, settings)
    if llm_config is None:
        return _ai_unavailable_answer(None)
    try:
        result = await _llm_copilot(
            db, user_id, message, settings, dataset_id, llm_config=llm_config
        )
        if result is not None:
            return result
    except Exception as exc:  # pragma: no cover - network/model dependent
        logger.warning("LLM copilot failed: %s", exc)
    return _ai_unavailable_answer(llm_config)
