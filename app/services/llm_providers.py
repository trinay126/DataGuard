"""BYOK LLM providers: registry, encrypted key storage, request translation.

Providers fall into two wire formats:
- ``openai``: OpenAI-compatible ``POST {base}/chat/completions`` (OpenAI,
  Gemini via its OpenAI-compatible endpoint, Groq, NVIDIA, DeepSeek, and
  the server env fallback).
- ``anthropic``: Claude's native ``POST {base}/messages`` with
  ``x-api-key``/``anthropic-version`` headers and tool_use blocks.

Per-user BYOK keys are Fernet-encrypted with a key derived from the JWT
secret and stored on the user row; they are never returned by the API
(only a masked last-4 hint). Resolution order: the user's BYOK settings,
then the deployment env key (``LLM_API_KEY``/``LLM_BASE_URL``/``LLM_MODEL``),
then the deterministic local agent.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

import httpx
from cryptography.fernet import Fernet, InvalidToken
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.models.db import User

logger = logging.getLogger(__name__)

PROVIDER_REGISTRY: dict[str, dict[str, Any]] = {
    "openai": {
        "label": "OpenAI",
        "base_url": "https://api.openai.com/v1",
        "default_model": "gpt-4o-mini",
        "models": ["gpt-4o-mini", "gpt-4o", "gpt-4.1-mini", "gpt-4.1", "gpt-5-mini", "gpt-5"],
        "kind": "openai",
    },
    "gemini": {
        "label": "Google Gemini",
        "base_url": "https://generativelanguage.googleapis.com/v1beta/openai",
        "default_model": "gemini-2.5-flash",
        "models": ["gemini-2.5-flash", "gemini-2.5-pro", "gemini-2.0-flash", "gemini-2.0-flash-lite"],
        "kind": "openai",
    },
    "claude": {
        "label": "Claude (Anthropic)",
        "base_url": "https://api.anthropic.com/v1",
        "default_model": "claude-sonnet-4-5",
        "models": ["claude-sonnet-4-5", "claude-opus-4-1", "claude-3-5-sonnet-latest", "claude-3-5-haiku-latest"],
        "kind": "anthropic",
    },
    "groq": {
        "label": "Groq",
        "base_url": "https://api.groq.com/openai/v1",
        "default_model": "openai/gpt-oss-120b",
        "models": ["openai/gpt-oss-120b", "openai/gpt-oss-20b", "qwen/qwen3.8-27b"],
        "kind": "openai",
    },
    "nvidia": {
        "label": "NVIDIA",
        "base_url": "https://integrate.api.nvidia.com/v1",
        "default_model": "qwen/qwen4-35b-a3b",
        "models": [
            "qwen/qwen4-35b-a3b",
            "moonshotai/kimi-k3.1-pro",
            "minimaxai/minimax-m3.1-flash",
            "z-ai/glm-5.3-flash",
            "nvidia/nemotron-3-ultra-550b-a55b",
        ],
        "kind": "openai",
    },
    "deepseek": {
        "label": "DeepSeek",
        "base_url": "https://api.deepseek.com/v1",
        "default_model": "deepseek-chat",
        "models": ["deepseek-chat", "deepseek-reasoner"],
        "kind": "openai",
    },
}
PROVIDER_ORDER = ["openai", "gemini", "claude", "groq", "nvidia", "deepseek"]

# NVIDIA retired these chat models (HTTP 410/404 from the live endpoint in
# 2026); users who saved one before the registry update are remapped to the
# current default instead of failing every Copilot call.
NVIDIA_EOL_MODELS = {
    "meta/llama-3.3-70b-instruct",
    "meta/llama-3.1-8b-instruct",
    "mistralai/mistral-large",
    "deepseek-ai/deepseek-r1",
}

# Groq no longer serves these (absent from the live models list for a real
# key in Dec 2026); saved Groq settings using them remap to the default.
GROQ_EOL_MODELS = {
    "llama-3.3-70b-versatile",
    "llama-3.1-8b-instruct",
}


@dataclass(slots=True)
class LLMConfig:
    provider: str
    base_url: str
    api_key: str
    model: str
    kind: str = "openai"  # openai | anthropic


def provider_public_list() -> list[dict[str, Any]]:
    return [
        {
            "id": provider_id,
            "label": PROVIDER_REGISTRY[provider_id]["label"],
            "base_url": PROVIDER_REGISTRY[provider_id]["base_url"],
            "default_model": PROVIDER_REGISTRY[provider_id]["default_model"],
            "models": list(PROVIDER_REGISTRY[provider_id]["models"]),
        }
        for provider_id in PROVIDER_ORDER
    ]


def _fernet(settings: Settings) -> Fernet:
    digest = hashlib.sha256(settings.jwt_secret.encode()).digest()
    return Fernet(base64.urlsafe_b64encode(digest))


def encrypt_api_key(settings: Settings, plaintext: str) -> str:
    return _fernet(settings).encrypt(plaintext.encode()).decode()


def decrypt_api_key(settings: Settings, token: str | None) -> str | None:
    if not token:
        return None
    try:
        return _fernet(settings).decrypt(token.encode()).decode()
    except (InvalidToken, ValueError):
        return None


def key_last4(api_key: str | None) -> str | None:
    if api_key and len(api_key) >= 4:
        return api_key[-4:]
    return None


def _provider_id_for_base(base_url: str) -> str:
    host = urlsplit(base_url).netloc.lower()
    if "openai.com" in host:
        return "openai"
    if "googleapis.com" in host:
        return "gemini"
    if "anthropic.com" in host:
        return "claude"
    if "nvidia.com" in host:
        return "nvidia"
    if "deepseek.com" in host:
        return "deepseek"
    if "groq.com" in host:
        return "groq"
    return "custom"


def env_llm_config(settings: Settings) -> LLMConfig | None:
    """Deployment-level LLM config from env vars (OpenAI-compatible)."""
    if not settings.llm_enabled:
        return None
    provider = _provider_id_for_base(settings.llm_base_url)
    kind = "anthropic" if provider == "claude" else "openai"
    return LLMConfig(
        provider=provider,
        base_url=settings.llm_base_url.rstrip("/"),
        api_key=settings.llm_api_key.strip(),
        model=settings.llm_model,
        kind=kind,
    )


async def resolve_llm_config(
    db: AsyncSession, user_id: str, settings: Settings
) -> tuple[LLMConfig | None, str]:
    """Effective LLM config for a user: BYOK first, then the env key."""
    user = await db.get(User, user_id)
    if user is not None and user.llm_api_key_encrypted:
        key = decrypt_api_key(settings, user.llm_api_key_encrypted)
        if key:
            provider = user.llm_provider if user.llm_provider in PROVIDER_REGISTRY else "groq"
            spec = PROVIDER_REGISTRY[provider]
            base_url = (user.llm_base_url or spec["base_url"]).rstrip("/")
            model = user.llm_model or spec["default_model"]
            if (provider == "nvidia" and model in NVIDIA_EOL_MODELS) or (
                provider == "groq" and model in GROQ_EOL_MODELS
            ):
                model = spec["default_model"]
            return LLMConfig(provider, base_url, key, model, spec["kind"]), "byok"
        logger.warning("Stored BYOK key for user %s could not be decrypted", user_id)
    env = env_llm_config(settings)
    if env is not None:
        return env, "env"
    return None, "none"


def _to_anthropic_messages(
    messages: list[dict[str, Any]],
) -> tuple[str, list[dict[str, Any]]]:
    system_parts: list[str] = []
    converted: list[dict[str, Any]] = []
    for message in messages:
        role = message.get("role")
        if role == "system":
            content = message.get("content")
            if isinstance(content, str) and content:
                system_parts.append(content)
            continue
        if role == "tool":
            converted.append(
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": message.get("tool_call_id", ""),
                            "content": str(message.get("content") or ""),
                        }
                    ],
                }
            )
            continue
        if role == "assistant":
            blocks: list[dict[str, Any]] = []
            content = message.get("content")
            if isinstance(content, str) and content:
                blocks.append({"type": "text", "text": content})
            for call in message.get("tool_calls") or []:
                function = call.get("function") or {}
                raw = function.get("arguments") or {}
                if isinstance(raw, str):
                    try:
                        arguments = json.loads(raw)
                    except (ValueError, TypeError):
                        arguments = {}
                else:
                    arguments = raw
                blocks.append(
                    {
                        "type": "tool_use",
                        "id": call.get("id", ""),
                        "name": function.get("name", ""),
                        "input": arguments if isinstance(arguments, dict) else {},
                    }
                )
            converted.append(
                {"role": "assistant", "content": blocks if blocks else (content or "")}
            )
            continue
        converted.append({"role": "user", "content": message.get("content") or ""})
    return "\n\n".join(system_parts), converted


def build_llm_request(
    config: LLMConfig,
    messages: list[dict[str, Any]],
    *,
    tools: list[dict[str, Any]] | None = None,
    tool_choice: str | None = None,
    response_format: dict[str, Any] | None = None,
    temperature: float = 0.1,
    max_tokens: int = 1024,
) -> tuple[str, dict[str, str], dict[str, Any]]:
    """Build (url, headers, payload) for the config's provider wire format."""
    if config.kind == "anthropic":
        system, converted = _to_anthropic_messages(messages)
        payload: dict[str, Any] = {
            "model": config.model,
            "max_tokens": max_tokens,
            "temperature": temperature,
            "messages": converted,
        }
        if system:
            payload["system"] = system
        if tools:
            payload["tools"] = [
                {
                    "name": (tool.get("function") or {}).get("name", ""),
                    "description": (tool.get("function") or {}).get("description", ""),
                    "input_schema": (tool.get("function") or {}).get("parameters")
                    or {"type": "object", "properties": {}},
                }
                for tool in tools
            ]
        headers = {
            "x-api-key": config.api_key,
            "anthropic-version": "2023-06-01",
            "content-type": "application/json",
        }
        return f"{config.base_url}/messages", headers, payload

    payload = {
        "model": config.model,
        "messages": messages,
        "temperature": temperature,
    }
    if tools:
        payload["tools"] = tools
        if tool_choice:
            payload["tool_choice"] = tool_choice
    if response_format:
        payload["response_format"] = response_format
    headers = {
        "Authorization": f"Bearer {config.api_key}",
        "Content-Type": "application/json",
    }
    if config.provider == "gemini":
        headers["x-goog-api-key"] = config.api_key
    return f"{config.base_url}/chat/completions", headers, payload


def parse_llm_response(config: LLMConfig, data: Any) -> dict[str, Any]:
    """Normalize a provider response to {content: str, tool_calls: [{id, name, arguments}]}."""
    if not isinstance(data, dict):
        return {"content": "", "tool_calls": []}
    if config.kind == "anthropic":
        texts: list[str] = []
        calls: list[dict[str, Any]] = []
        for block in data.get("content") or []:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "text":
                texts.append(str(block.get("text") or ""))
            elif block.get("type") == "tool_use":
                arguments = block.get("input")
                calls.append(
                    {
                        "id": block.get("id", ""),
                        "name": block.get("name", ""),
                        "arguments": arguments if isinstance(arguments, dict) else {},
                    }
                )
        return {"content": "".join(texts), "tool_calls": calls}

    try:
        message = data["choices"][0]["message"]
    except (KeyError, IndexError, TypeError):
        return {"content": "", "tool_calls": []}
    calls = []
    for call in message.get("tool_calls") or []:
        function = (call or {}).get("function") or {}
        raw = function.get("arguments") or "{}"
        if isinstance(raw, str):
            try:
                arguments = json.loads(raw)
            except (ValueError, TypeError):
                arguments = {}
        else:
            arguments = raw
        calls.append(
            {
                "id": call.get("id", function.get("name", "")),
                "name": function.get("name", ""),
                "arguments": arguments if isinstance(arguments, dict) else {},
            }
        )
    content = message.get("content")
    return {"content": content if isinstance(content, str) else "", "tool_calls": calls}


async def probe_llm_config(config: LLMConfig) -> tuple[bool, str, int]:
    """One tiny request to verify a key/provider/model actually works."""
    url, headers, payload = build_llm_request(
        config,
        [{"role": "user", "content": "Reply with OK"}],
        temperature=0.0,
        max_tokens=32,
    )
    start = time.monotonic()
    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(20.0, connect=10.0)
        ) as client:
            response = await client.post(url, headers=headers, json=payload)
        latency = int((time.monotonic() - start) * 1000)
        if response.status_code >= 400:
            snippet = response.text[:200].replace("\n", " ")
            return False, f"HTTP {response.status_code}: {snippet}", latency
        parsed = parse_llm_response(config, response.json())
        if parsed.get("content") or parsed.get("tool_calls"):
            return True, "Connected — the model replied successfully.", latency
        return True, "Connected — provider accepted the key (empty reply).", latency
    except Exception as exc:  # network/timeout dependent
        latency = int((time.monotonic() - start) * 1000)
        return False, f"Could not reach provider: {exc}", latency
