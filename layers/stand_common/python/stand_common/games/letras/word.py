"""Shared LETRAS helpers (game meta type.LETRAS). Used by assign, validate, game, and public lambdas."""
import re

DEFAULT_LETRAS_WORD = "STAND"
DEFAULT_LETRAS_PRIMARY_COLOR = "#1B7F5C"
DEFAULT_LETRAS_ACCENT_COLOR = "#D4A037"

_HEX_COLOR_RE = re.compile(r"^#[0-9A-Fa-f]{6}$")


def normalize_letras_hex_color(raw) -> str | None:
    """Validate and normalize an optional #RRGGBB hex color, or return None if empty."""
    if raw is None:
        return None
    if not isinstance(raw, str):
        raise ValueError("Color must be a #RRGGBB string.")
    trimmed = raw.strip()
    if not trimmed:
        return None
    if not _HEX_COLOR_RE.fullmatch(trimmed):
        raise ValueError("Color must be a valid #RRGGBB hex code.")
    return trimmed.upper()


def letras_word_from_game_meta(meta: dict) -> str:
    """Objective word from games_table item (type.LETRAS), always A–Z uppercase."""
    blob = (meta.get("type") or {}).get("LETRAS") or {}
    raw = str(blob.get("objectiveWord") or DEFAULT_LETRAS_WORD).strip()
    letters_only = "".join(c for c in raw if c.isalpha())
    if not letters_only:
        letters_only = DEFAULT_LETRAS_WORD
    return letters_only.upper()


def letras_letters_from_game_meta(meta: dict) -> list[str]:
    return list(letras_word_from_game_meta(meta))


def letras_public_config(meta: dict) -> dict:
    """Sanitized public configuration for LETRAS stage (objective word + optional client stage colors)."""
    blob = (meta.get("type") or {}).get("LETRAS") or {}
    primary = blob.get("primaryColor")
    accent = blob.get("accentColor")
    try:
        primary = normalize_letras_hex_color(primary) or DEFAULT_LETRAS_PRIMARY_COLOR
    except ValueError:
        primary = DEFAULT_LETRAS_PRIMARY_COLOR
    try:
        accent = normalize_letras_hex_color(accent) or DEFAULT_LETRAS_ACCENT_COLOR
    except ValueError:
        accent = DEFAULT_LETRAS_ACCENT_COLOR
    return {
        "objectiveWord": letras_word_from_game_meta(meta),
        "primaryColor": primary,
        "accentColor": accent,
    }
