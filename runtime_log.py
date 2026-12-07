"""Small, dependency-free runtime event logger for Render/Discord services."""

from __future__ import annotations

import re
from typing import Any


_CREDENTIAL_URL = re.compile(
    r"(?i)\b(https?|socks5?)://([^\s/@:]+):([^\s/@]+)@"
)
_CONTROL_CHARS = re.compile(r"[\r\n\t]+")


def _safe(value: Any) -> str:
    if value is None:
        return "none"
    if isinstance(value, bool):
        return "yes" if value else "no"
    text = _CONTROL_CHARS.sub(" ", str(value)).strip()
    text = _CREDENTIAL_URL.sub(r"\1://***:***@", text)
    if len(text) > 500:
        text = text[:497] + "..."
    return text or "none"


def event(component: str, action: str, **fields: Any) -> None:
    """Write one human-readable, grep-friendly event line.

    Render already prefixes timestamps, so this intentionally avoids adding a
    second timestamp. Field order is retained to keep the important outcome
    first at each call site.
    """
    prefix = f"[{_safe(component).upper()}] {_safe(action).upper()}"
    details = " | ".join(f"{_safe(key)}={_safe(value)}" for key, value in fields.items())
    print(f"{prefix} | {details}" if details else prefix, flush=True)
