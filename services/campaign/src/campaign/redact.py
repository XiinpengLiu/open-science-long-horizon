"""Log redaction, feature flag (CAMPAIGN_ENABLED), and shadow-mode helpers (PR8)."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from typing import Any

CAMPAIGN_ENABLED_ENV = "CAMPAIGN_ENABLED"
CAMPAIGN_SHADOW_ENV = "CAMPAIGN_SHADOW_MODE"

_TRUTHY = frozenset({"1", "true", "yes", "on"})

_SENSITIVE_KEYS = frozenset(
    {
        "api_key",
        "apikey",
        "authorization",
        "bearer",
        "cookie",
        "email",
        "password",
        "passwd",
        "private_key",
        "prompt",
        "raw_output",
        "secret",
        "secret_key",
        "token",
        "access_token",
        "refresh_token",
    }
)

# Order matters: secrets & emails before generic paths
_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    # Bearer tokens
    (re.compile(r"(?i)\b(Bearer\s+)[A-Za-z0-9._\-+/=]{8,}"), r"\1[REDACTED_SECRET]"),
    # Common API key prefixes (OpenAI, Anthropic, GitHub, AWS, Google, Slack)
    (
        re.compile(r"\b(?:sk-[A-Za-z0-9_\-]{12,}|gh[pousr]_[A-Za-z0-9]{12,}|AKIA[0-9A-Z]{16}|AIza[0-9A-Za-z\-_]{20,}|xox[baprs]-[A-Za-z0-9\-]{10,})\b"),
        "[REDACTED_SECRET]",
    ),
    # Inline key=value secrets
    (
        re.compile(r"(?i)\b(api[_-]?key|token|secret|password|passwd)\s*([=:])\s*([^\s,'\";]+)"),
        r"\1\2[REDACTED_SECRET]",
    ),
    # Email addresses (personal identifier)
    (
        re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"),
        "[REDACTED_EMAIL]",
    ),
    # User home paths (macOS / Linux / Windows)
    (
        re.compile(r"(/Users/|/home/)[A-Za-z0-9._-]+(?:/[^\s'\",;\]\)]*)?"),
        "[REDACTED_PATH]",
    ),
    (
        re.compile(r"[A-Za-z]:\\Users\\[^\s'\",;\]\)]+"),
        "[REDACTED_PATH]",
    ),
    # Other absolute Unix filesystem paths (e.g. /var/..., /opt/..., /tmp/..., /etc/...)
    (
        re.compile(r"(?<![A-Za-z0-9_:/])/(?:var|tmp|opt|etc|mnt|srv|data|scratch|proj|project)/[^\s'\",;\]\)]+"),
        "[REDACTED_PATH]",
    ),
)


class FeatureDisabledError(RuntimeError):
    """Raised when a campaign operation is invoked while CAMPAIGN_ENABLED is off."""


def is_campaign_enabled(env: Mapping[str, str] | None = None) -> bool:
    """Return True only when CAMPAIGN_ENABLED is explicitly set to a truthy value (default False)."""
    source = os.environ if env is None else env
    val = source.get(CAMPAIGN_ENABLED_ENV, "")
    return val.strip().lower() in _TRUTHY


def is_shadow_mode(env: Mapping[str, str] | None = None) -> bool:
    """Return True when CAMPAIGN_SHADOW_MODE is explicitly enabled (read-only reconcile, no dispatch)."""
    source = os.environ if env is None else env
    val = source.get(CAMPAIGN_SHADOW_ENV, "")
    return val.strip().lower() in _TRUTHY


def require_campaign_enabled(env: Mapping[str, str] | None = None) -> None:
    """Guard entry points that must not run when CAMPAIGN_ENABLED is off."""
    if not is_campaign_enabled(env):
        raise FeatureDisabledError(
            f"Campaign mode is disabled by default. Set {CAMPAIGN_ENABLED_ENV}=1 to enable."
        )


def redact_text(text: str) -> str:
    """Mask secrets, personal identifiers, and filesystem paths in log/diagnostic text."""
    out = text
    for pattern, repl in _SECRET_PATTERNS:
        out = pattern.sub(repl, out)
    return out


def redact_obj(obj: Any) -> Any:
    """Recursively redact sensitive keys and string values in a JSON-compatible object."""
    if isinstance(obj, str):
        return redact_text(obj)
    if isinstance(obj, dict):
        cleaned: dict[str, Any] = {}
        for k, v in obj.items():
            key_str = str(k)
            if key_str.lower() in _SENSITIVE_KEYS:
                cleaned[key_str] = "[REDACTED]"
            else:
                cleaned[key_str] = redact_obj(v)
        return cleaned
    if isinstance(obj, list):
        return [redact_obj(item) for item in obj]
    if isinstance(obj, tuple):
        return [redact_obj(item) for item in obj]
    return obj


__all__ = [
    "CAMPAIGN_ENABLED_ENV",
    "CAMPAIGN_SHADOW_ENV",
    "FeatureDisabledError",
    "is_campaign_enabled",
    "is_shadow_mode",
    "redact_obj",
    "redact_text",
    "require_campaign_enabled",
]
