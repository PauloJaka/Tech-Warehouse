"""Smartwatch-specific NER post-processing helpers."""
from __future__ import annotations

_APPLE_WATCH_RE_PATTERN = r"apple\s+watch\s+(?:series\s+)?(\w+)"


def detect_apple_watch(title: str) -> str | None:
    """Return normalised model name for Apple Watch titles."""
    import re
    m = re.search(_APPLE_WATCH_RE_PATTERN, title, re.IGNORECASE)
    if m:
        return f"Apple Watch {m.group(1)}"
    if "apple watch" in title.lower():
        return "Apple Watch"
    return None
