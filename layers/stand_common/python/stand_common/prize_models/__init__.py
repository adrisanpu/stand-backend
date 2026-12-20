"""Catalog of reusable 3D prize model identifiers and packaged static PNG previews."""
from functools import lru_cache
from pathlib import Path

PRIZE_MODEL_IDS = (
    "chupito",
    "cubata",
    "camiseta",
    "vale_descuento",
    "entrada",
)
VALID_PRIZE_MODEL_IDS = frozenset(PRIZE_MODEL_IDS)
_ASSETS_DIR = Path(__file__).resolve().parent


def normalize_model_id(value):
    """Validate an incoming optional modelId; None or '' clears it, unknown values raise ValueError."""
    if value is None or value == "":
        return None
    if not isinstance(value, str) or value not in VALID_PRIZE_MODEL_IDS:
        raise ValueError("Invalid prize modelId.")
    return value


def valid_model_id(value):
    """Return the modelId if it belongs to the closed catalog, otherwise None."""
    return value if isinstance(value, str) and value in VALID_PRIZE_MODEL_IDS else None


@lru_cache(maxsize=len(PRIZE_MODEL_IDS))
def _read_model_png(model_id: str) -> bytes:
    path = _ASSETS_DIR / f"{model_id}.png"
    data = path.read_bytes()
    if not data.startswith(b"\x89PNG\r\n\x1a\n"):
        raise ValueError(f"Packaged prize preview for {model_id} is not a valid PNG.")
    return data


def load_model_png(model_id):
    """Return packaged PNG bytes for a valid modelId, or None if unset/unknown."""
    normalized = valid_model_id(model_id)
    if not normalized:
        return None
    return _read_model_png(normalized)
