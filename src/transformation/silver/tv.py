"""TV-specific NER post-processing helpers."""
from __future__ import annotations

_VALID_RESOLUTIONS = {"hd", "full hd", "4k", "8k", "fhd", "uhd", "qhd"}
_VALID_TECHNOLOGIES = {"oled", "qled", "led", "lcd", "neo qled", "mini led", "nanocell", "crystal"}


def validate_resolution(resolution: str | None) -> str | None:
    """Return resolution only if it matches known values."""
    if not resolution:
        return None
    return resolution if resolution.lower() in _VALID_RESOLUTIONS else None


def validate_technology(technology: str | None) -> str | None:
    """Return technology only if it matches known display types."""
    if not technology:
        return None
    return technology if technology.lower() in _VALID_TECHNOLOGIES else None


def validate_screen_size(size: float | None) -> float | None:
    """Accept only realistic TV sizes (20–100 inches)."""
    if size is None:
        return None
    return size if 20.0 <= size <= 100.0 else None
