"""Validation and compatibility defaults for the editable game Home canvas."""
import hashlib
import json
import re
import uuid

from stand_common.utils import _json_sanitize


VERSION = 1
TEMPLATE_VERSION = 2
RANKING_GAMES = {"T1MER", "STACK", "CROSS"}
LANDSCAPE = (32, 18)
PORTRAIT = (18, 32)
MAX_ITEMS = 40
MAX_TEXT_LENGTH = 1000
MIN_SIZE = {
    "qr": (4, 5),
    "logo": (3, 2),
    "players": (4, 2),
    "ranking": (4, 5),
    "raffle": (4, 4),
    "prizes": (4, 2),
    "text": (2, 1),
    "demo": (6, 6),
}
ITEM_TYPES = set(MIN_SIZE)
_ID = re.compile(r"[A-Za-z0-9_-]{1,64}\Z")
_COLOR = re.compile(r"#[0-9a-fA-F]{6}\Z")
STYLE_FIELDS = {"backgroundColor", "accentColor", "color", "fontSize", "bold"}


class HomeCanvasError(ValueError):
    pass


def _validate_style(style, transparent=False):
    if "bold" in style and type(style["bold"]) is not bool:
        raise HomeCanvasError("InvalidHomeCanvasBold")
    for field in ("backgroundColor", "accentColor", "color"):
        if field not in style:
            continue
        color = style[field]
        if not isinstance(color, str) or not (
            (transparent and field == "backgroundColor" and color == "transparent")
            or _COLOR.fullmatch(color)
        ):
            error = "InvalidHomeCanvasBackgroundColor" if field == "backgroundColor" else "InvalidHomeCanvasColor"
            raise HomeCanvasError(error)
    if "fontSize" in style and (type(style["fontSize"]) is not int or not 16 <= style["fontSize"] <= 160):
        raise HomeCanvasError("InvalidHomeCanvasFontSize")


def empty():
    return {
        "version": VERSION,
        "landscape": {"background": None, "items": []},
        "portrait": {"background": None, "items": []},
    }


def _seed_item(item_type, x, y, w, h, **style):
    return {"id": f"home-{item_type}", "type": item_type, "x": x, "y": y, "w": w, "h": h, **style}


def initial():
    """The prompt follows the display language until an operator edits its text."""
    landscape = [
        _seed_item("logo", 2, 1, 12, 4, backgroundColor="transparent"),
        _seed_item("text", 1, 5, 14, 3, bold=True, fontSize=34),
        _seed_item("qr", 3, 8, 10, 9),
        _seed_item("demo", 16, 0, 16, 18),
    ]
    portrait = [
        _seed_item("logo", 3, 0, 12, 4, backgroundColor="transparent"),
        _seed_item("text", 1, 4, 16, 2, bold=True),
        _seed_item("qr", 4, 6, 10, 9),
        _seed_item("demo", 0, 16, 18, 16),
    ]
    return {
        "version": VERSION,
        "landscape": {"background": None, "items": landscape},
        "portrait": {"background": None, "items": portrait},
    }


def validate(value, owner_user_id=None):
    if not isinstance(value, dict) or set(value) != {"version", "landscape", "portrait"}:
        raise HomeCanvasError("InvalidHomeCanvas")
    if type(value["version"]) is not int or value["version"] != VERSION:
        raise HomeCanvasError("InvalidHomeCanvasVersion")

    normalized = {"version": VERSION}
    for orientation, (columns, rows) in (("landscape", LANDSCAPE), ("portrait", PORTRAIT)):
        composition = value[orientation]
        if (not isinstance(composition, dict) or not {"background", "items"} <= set(composition)
                or set(composition) - ({"background", "items"} | STYLE_FIELDS)):
            raise HomeCanvasError("InvalidHomeCanvasComposition")
        _validate_style(composition)
        background = composition["background"]
        if background is not None:
            if not isinstance(background, dict) or set(background) != {"key", "type"}:
                raise HomeCanvasError("InvalidHomeCanvasBackground")
            key, media_type = background["key"], background["type"]
            if (not isinstance(key, str) or len(key) > 1024 or ".." in key
                    or not isinstance(media_type, str) or media_type not in {"image", "video"}):
                raise HomeCanvasError("InvalidHomeCanvasBackground")
            if owner_user_id is not None and not key.startswith(f"users/{owner_user_id}/home-backgrounds/"):
                raise HomeCanvasError("InvalidHomeCanvasBackground")
            background = {"key": key, "type": media_type}

        items = composition["items"]
        if not isinstance(items, list) or len(items) > MAX_ITEMS:
            raise HomeCanvasError("InvalidHomeCanvasItems")
        normalized_items, ids, singleton_types = [], set(), set()
        for item in items:
            if not isinstance(item, dict):
                raise HomeCanvasError("InvalidHomeCanvasItem")
            allowed = {"id", "type", "x", "y", "w", "h"} | STYLE_FIELDS
            if item.get("type") == "text":
                allowed |= {"text", "align"}
            if item.get("type") == "demo":
                allowed.add("showPhoneFrame")
            if set(item) - allowed or not {"id", "type", "x", "y", "w", "h"} <= set(item):
                raise HomeCanvasError("InvalidHomeCanvasItem")
            item_id, item_type = item["id"], item["type"]
            if not isinstance(item_id, str) or not _ID.fullmatch(item_id) or item_id in ids:
                raise HomeCanvasError("InvalidHomeCanvasItemId")
            if not isinstance(item_type, str) or item_type not in ITEM_TYPES:
                raise HomeCanvasError("InvalidHomeCanvasItemType")
            if item_type != "text":
                if item_type in singleton_types:
                    raise HomeCanvasError("DuplicateHomeCanvasItem")
                singleton_types.add(item_type)
            coords = [item[field] for field in ("x", "y", "w", "h")]
            if any(type(number) is not int for number in coords):
                raise HomeCanvasError("InvalidHomeCanvasBounds")
            x, y, w, h = coords
            min_w, min_h = MIN_SIZE[item_type]
            if x < 0 or y < 0 or w < min_w or h < min_h or x + w > columns or y + h > rows:
                raise HomeCanvasError("InvalidHomeCanvasBounds")
            _validate_style(item, transparent=True)
            if "showPhoneFrame" in item and type(item["showPhoneFrame"]) is not bool:
                raise HomeCanvasError("InvalidHomeCanvasPhoneFrame")
            if item_type == "text":
                text = item.get("text", "")
                if not isinstance(text, str) or len(text) > MAX_TEXT_LENGTH:
                    raise HomeCanvasError("InvalidHomeCanvasText")
                align = item.get("align")
                if align is not None and (
                    not isinstance(align, str) or align not in {"left", "center", "right"}
                ):
                    raise HomeCanvasError("InvalidHomeCanvasAlign")
            ids.add(item_id)
            normalized_items.append(dict(item))

        for index, first in enumerate(normalized_items):
            for second in normalized_items[index + 1:]:
                if (first["x"] < second["x"] + second["w"]
                        and second["x"] < first["x"] + first["w"]
                        and first["y"] < second["y"] + second["h"]
                        and second["y"] < first["y"] + first["h"]):
                    raise HomeCanvasError("HomeCanvasOverlap")
        normalized[orientation] = {"background": background, "items": normalized_items}
        normalized[orientation].update({key: composition[key] for key in STYLE_FIELDS if key in composition})
    return normalized


def resolved(meta, owner_user_id=None):
    canvas = meta.get("homeCanvas")
    return validate(_json_sanitize(canvas) if canvas is not None else initial(), owner_user_id)


def validate_availability(canvas, meta):
    allowed_ranking = (meta.get("gameType") or "").upper() in RANKING_GAMES
    raffle_enabled = meta.get("showRaffleOnHome", True) is not False
    for orientation in ("landscape", "portrait"):
        for item in canvas[orientation]["items"]:
            if item["type"] == "ranking" and not allowed_ranking:
                raise HomeCanvasError("HomeCanvasRankingUnavailable")
            if item["type"] == "raffle" and not raffle_enabled:
                raise HomeCanvasError("HomeCanvasRaffleUnavailable")


def revision(canvas):
    canonical = json.dumps(canvas, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def next_revision(canvas):
    canonical = json.dumps(canvas, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(f"{canonical}:{uuid.uuid4()}".encode("utf-8")).hexdigest()


def background_urls(canvas, owner_user_id, bucket, s3):
    result = {"landscape": None, "portrait": None}
    for orientation in result:
        background = canvas[orientation]["background"]
        if not background:
            continue
        key = background["key"]
        if not key.startswith(f"users/{owner_user_id}/home-backgrounds/") or not bucket:
            continue
        try:
            result[orientation] = s3.generate_presigned_url(
                "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600,
            )
        except Exception:
            result[orientation] = None
    return result
