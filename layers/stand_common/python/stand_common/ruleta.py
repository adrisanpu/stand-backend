"""Canonical RULETA panel configuration; counts are probability weights, not stock."""
from decimal import Decimal
import re


MAX_PANELS = 32
MAX_TOTAL_WEIGHT = 360
MAX_RESERVATION_UNITS = 9007199254740991
DEFAULT_CONFIG = {
    "panels": [
        {"id": "1", "label": "Rojo", "color": "#DC2626", "count": 4},
        {"id": "2", "label": "Negro", "color": "#000000", "count": 4},
        {"id": "3", "label": "Verde", "color": "#22C55E", "count": 1},
    ]
}


def _valid_non_negative_int(value) -> bool:
    if isinstance(value, bool) or not isinstance(value, (int, Decimal)):
        return False
    if isinstance(value, Decimal) and not value.is_finite():
        return False
    return value == int(value) and 0 <= int(value) <= MAX_RESERVATION_UNITS


def _validate(config, *, shared_catalog=None):
    if (
        not isinstance(config, dict)
        or "panels" not in config
        or set(config) - {"panels", "prizeReservations"}
    ):
        raise ValueError("RULETA configuration must contain panels and optional prizeReservations.")
    panels = config["panels"]
    if not isinstance(panels, list) or not 1 <= len(panels) <= MAX_PANELS:
        raise ValueError(f"RULETA must contain between 1 and {MAX_PANELS} panels.")

    shared_by_id = None
    if shared_catalog is not None:
        shared_by_id = {
            entry["id"]: entry
            for entry in shared_catalog
            if isinstance(entry, dict) and isinstance(entry.get("id"), str)
        }

    result, ids, total = [], set(), 0
    referenced_prizes = set()
    for panel in panels:
        if not isinstance(panel, dict) or set(panel) - {"id", "label", "color", "count", "sharedPrizeId"}:
            raise ValueError("RULETA panels only support id, label, color, count and sharedPrizeId.")
        panel_id = panel.get("id")
        if not isinstance(panel_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,64}", panel_id) or panel_id in ids:
            raise ValueError("RULETA panel ids must be unique, 1–64 letters, digits, underscores or hyphens.")
        label = panel.get("label")
        if not isinstance(label, str) or not 1 <= len(label.strip()) <= 80:
            raise ValueError("RULETA panel labels must contain 1–80 characters.")
        color = panel.get("color", "#DC2626")
        if not isinstance(color, str) or not re.fullmatch(r"#[0-9A-Fa-f]{6}", color):
            raise ValueError("RULETA panel colors must be #RRGGBB.")
        count = panel.get("count")
        if isinstance(count, bool) or not isinstance(count, (int, Decimal)):
            raise ValueError("RULETA panel counts must be positive integer weights.")
        if isinstance(count, Decimal) and not count.is_finite():
            raise ValueError("RULETA panel counts must be finite integer weights.")
        if not 1 <= count <= MAX_TOTAL_WEIGHT or count != int(count):
            raise ValueError(f"RULETA panel counts must be integer weights between 1 and {MAX_TOTAL_WEIGHT}.")

        raw_shared_id = panel.get("sharedPrizeId")
        shared_prize_id = None
        if raw_shared_id is not None and raw_shared_id != "":
            if (
                not isinstance(raw_shared_id, str)
                or not 1 <= len(raw_shared_id) <= 80
                or any(ord(c) < 32 for c in raw_shared_id)
            ):
                raise ValueError("RULETA panel sharedPrizeId must be a valid prize identifier.")
            if shared_by_id is not None and raw_shared_id not in shared_by_id:
                raise ValueError("RULETA panel sharedPrizeId is not in the shared catalog.")
            shared_prize_id = raw_shared_id
            referenced_prizes.add(shared_prize_id)

        total += int(count)
        ids.add(panel_id)
        normalized_panel = {
            "id": panel_id,
            "label": label.strip(),
            "color": color.upper(),
            "count": int(count),
        }
        if shared_prize_id is not None:
            normalized_panel["sharedPrizeId"] = shared_prize_id
        result.append(normalized_panel)

    if total > MAX_TOTAL_WEIGHT:
        raise ValueError(f"RULETA total panel weight must not exceed {MAX_TOTAL_WEIGHT}.")

    raw_reservations = config.get("prizeReservations")
    if raw_reservations is None:
        raw_reservations = {}
    if not isinstance(raw_reservations, dict):
        raise ValueError("RULETA prizeReservations must be an object.")

    unknown_reservations = set(raw_reservations) - referenced_prizes
    if unknown_reservations:
        raise ValueError("RULETA prizeReservations contains unreferenced prize identifiers.")

    reservations = {}
    for pid in sorted(referenced_prizes):
        if pid not in raw_reservations:
            raise ValueError("RULETA prize-linked panels require an event reservation quantity.")
        units = raw_reservations[pid]
        if not _valid_non_negative_int(units):
            raise ValueError("RULETA prizeReservations values must be non-negative integers.")
        reservations[pid] = int(units)

    out = {"panels": result}
    if reservations:
        out["prizeReservations"] = reservations
    return out


def validate_config(config=None, *, base=None, shared_catalog=None):
    """Default absent creation config; merge edits only with an explicit validated base."""
    if config is None:
        return _validate(DEFAULT_CONFIG if base is None else base, shared_catalog=shared_catalog)
    if not isinstance(config, dict) or set(config) - {"panels", "prizeReservations"}:
        raise ValueError("settings.ruleta must be an object containing panels and optional prizeReservations.")
    if base is None:
        return _validate(config, shared_catalog=shared_catalog)
    validated_base = _validate(base)
    merged = {**validated_base, **config}
    if "panels" in config and "prizeReservations" not in config:
        # Prune reservations for prizes removed by a panels-only update.
        referenced = {
            panel.get("sharedPrizeId")
            for panel in config["panels"]
            if isinstance(panel, dict) and panel.get("sharedPrizeId")
        }
        merged["prizeReservations"] = {
            pid: qty for pid, qty in (validated_base.get("prizeReservations") or {}).items()
            if pid in referenced
        }
    return _validate(merged, shared_catalog=shared_catalog)


def game_config(meta):
    """Return fresh validated defaults only when canonical stored config is absent."""
    if not isinstance(meta, dict):
        raise ValueError("RULETA game metadata must be an object.")
    if "type" not in meta:
        return _validate(DEFAULT_CONFIG)
    types = meta["type"]
    if not isinstance(types, dict):
        raise ValueError("RULETA game type must be an object.")
    if "RULETA" not in types:
        return _validate(DEFAULT_CONFIG)
    return _validate(types["RULETA"])


def public_config(config: dict) -> dict:
    """Strip internal prize linkage and reservation totals for public participant payloads."""
    validated = _validate(config)
    return {
        "panels": [
            {
                "id": panel["id"],
                "label": panel["label"],
                "color": panel["color"],
                "count": panel["count"],
            }
            for panel in validated["panels"]
        ]
    }
