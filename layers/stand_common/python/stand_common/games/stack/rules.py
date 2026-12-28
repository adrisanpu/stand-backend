"""Shared STACK configuration, exact geometry replay and ranking."""
import hashlib
import json
import math
from decimal import Decimal, InvalidOperation

from stand_common import leaderboard
from stand_common.utils import get_game_type_blob, mask_email


CONFIG_VERSION = "1"
DEFAULT_CONFIG = {
    "initialSpeed": Decimal("2"),
    "speedIncrement": Decimal("0.08"),
    "maxSpeed": Decimal("5"),
    "perfectTolerance": Decimal("0.06"),
    "initialWidth": Decimal("3"),
    "initialDepth": Decimal("2"),
    "layerHeight": Decimal("0.24"),
    "movementRange": Decimal("4"),
    "configVersion": CONFIG_VERSION,
    "skin": "blocks",
    "scenario": "blocks",
}
SKINS = frozenset({"blocks", "pizza", "baklava"})
SCENARIOS = frozenset({"blocks", "pizza", "baklava"})
EDITABLE_FIELDS = frozenset({"initialSpeed", "speedIncrement", "maxSpeed", "perfectTolerance", "skin", "scenario"})
_RANGES = {
    "initialSpeed": (Decimal("0.1"), Decimal("10")),
    "speedIncrement": (Decimal("0"), Decimal("1")),
    "maxSpeed": (Decimal("0.1"), Decimal("10")),
    "perfectTolerance": (Decimal("0"), Decimal("0.25")),
    "initialWidth": (Decimal("0.5"), Decimal("10")),
    "initialDepth": (Decimal("0.5"), Decimal("10")),
    "layerHeight": (Decimal("0.05"), Decimal("1")),
    "movementRange": (Decimal("0.5"), Decimal("20")),
}


def validate_config(settings: dict | None = None, *, base: dict | None = None) -> dict:
    """Return a full, DynamoDB-safe configuration; partial edits merge with base."""
    if settings is not None and not isinstance(settings, dict):
        raise ValueError("settings.stack must be an object.")
    if set(settings or {}) - EDITABLE_FIELDS:
        raise ValueError("settings.stack only supports initialSpeed, speedIncrement, maxSpeed, perfectTolerance, skin and scenario.")
    config = dict(DEFAULT_CONFIG if base is None else base)
    if base is None:
        config["scenario"] = (settings or {}).get("skin", DEFAULT_CONFIG["scenario"])
    else:
        config.setdefault("scenario", config.get("skin", DEFAULT_CONFIG["skin"]))
    return _validate_complete_config({**config, **(settings or {})})


def _validate_complete_config(raw_config: dict) -> dict:
    if not isinstance(raw_config, dict):
        raise ValueError("STACK configuration must contain every required field, with no unknown fields.")
    # Games and attempt snapshots stored before skins existed default to blocks.
    config = {"skin": DEFAULT_CONFIG["skin"], **raw_config}
    config.setdefault("scenario", config["skin"])
    if set(config) != set(DEFAULT_CONFIG):
        raise ValueError("STACK configuration must contain every required field, with no unknown fields.")
    if config["configVersion"] != CONFIG_VERSION:
        raise ValueError("STACK configVersion must be '1'.")
    if not isinstance(config["skin"], str) or config["skin"] not in SKINS:
        raise ValueError("settings.stack.skin must be one of: baklava, blocks, pizza.")
    if not isinstance(config["scenario"], str) or config["scenario"] not in SCENARIOS:
        raise ValueError("settings.stack.scenario must be one of: baklava, blocks, pizza.")
    for field, (low, high) in _RANGES.items():
        raw = config[field]
        if isinstance(raw, bool) or not isinstance(raw, (int, float, Decimal)):
            raise ValueError(f"settings.stack.{field} must be a finite number.")
        try:
            value = Decimal(str(raw))
        except InvalidOperation:
            raise ValueError(f"settings.stack.{field} must be a finite number.") from None
        if not value.is_finite() or not low <= value <= high:
            raise ValueError(f"settings.stack.{field} must be between {low} and {high}.")
        if field not in EDITABLE_FIELDS and value != DEFAULT_CONFIG[field]:
            raise ValueError(f"STACK {field} is fixed at {DEFAULT_CONFIG[field]}.")
        config[field] = value
    if config["initialSpeed"] > config["maxSpeed"]:
        raise ValueError("settings.stack.initialSpeed must not exceed maxSpeed.")
    if config["movementRange"] <= max(config["initialWidth"], config["initialDepth"]):
        raise ValueError("settings.stack.movementRange must exceed initialWidth and initialDepth.")
    if config["perfectTolerance"] >= min(config["initialWidth"], config["initialDepth"]) / 2:
        raise ValueError("settings.stack.perfectTolerance must be below half the smallest side.")
    return config


def game_config(game: dict) -> dict:
    if "type" not in game or (isinstance(game["type"], dict) and "STACK" not in game["type"]):
        return validate_config(None)
    return _validate_complete_config(get_game_type_blob(game, "STACK"))


def display_name(player: dict) -> str:
    name = (player.get("username") or "").strip()
    if name:
        return name
    return f"Jugador {player.get('playerId', '')}"


def public_assignment(player: dict, gp_table=None, profile_pic_url_fn=None, *, game_type="STACK") -> dict:
    blob = get_game_type_blob(player, game_type)
    attempt = blob.get("attempt")
    email = (player.get("email") or "").strip()
    display = (player.get("username") or "").strip() or (
        mask_email(email) if email else f"Jugador {player.get('playerId', '')}"
    )
    result = {
        "gameType": game_type,
        "playerId": player.get("playerId"),
        "displayName": display,
        "attempt": None,
    }
    pic = profile_pic_url_fn(player) if profile_pic_url_fn else None
    if pic:
        result["profilePicUrl"] = pic
    if attempt:
        result["attempt"] = {
            key: attempt[key] for key in ("attemptId", "status", "startedAt", "configVersion")
        }
        if attempt.get("finishedAt"):
            result["attempt"]["finishedAt"] = attempt["finishedAt"]
    if blob.get("score") is not None:
        result["score"] = blob["score"]
        result.update(leaderboard.position(player["gameId"], game_type, gp_table, player["playerId"])
                      if gp_table else {"rank": None})
        if blob.get("scoreUpdatedAt"):
            result["scoreUpdatedAt"] = blob["scoreUpdatedAt"]
    return result


def replay(placements: list, snapshot: dict) -> tuple[int, float, str]:
    """Replay JS binary64 rectangle operations, returning score, minimum seconds, hash."""
    config = {key: float(value) for key, value in _validate_complete_config(snapshot).items() if key in _RANGES}
    if not isinstance(placements, list) or not placements:
        raise ValueError("InvalidPlacements")
    support = {"x": 0.0, "z": 0.0, "width": config["initialWidth"], "depth": config["initialDepth"]}
    score, minimum = 0, 0.0
    digest = hashlib.sha256()
    failed = False
    for placement in placements:
        if failed or not isinstance(placement, dict) or set(placement) != {"axis", "offset", "perfect"}:
            raise ValueError("InvalidPlacements")
        axis, raw_offset, perfect = placement["axis"], placement["offset"], placement["perfect"]
        if axis != ("x" if score % 2 == 0 else "z"):
            raise ValueError("InvalidPlacements")
        if type(raw_offset) not in (int, float) or type(perfect) is not bool:
            raise ValueError("InvalidPlacements")
        try:
            offset = float(raw_offset)
        except (ValueError, OverflowError):
            raise ValueError("InvalidPlacements") from None
        if not math.isfinite(offset) or abs(offset) > config["movementRange"] + 1e-9:
            raise ValueError("InvalidPlacements")
        moving = {**support, axis: support[axis] + offset}
        left = max(moving["x"] - moving["width"] / 2, support["x"] - support["width"] / 2)
        right = min(moving["x"] + moving["width"] / 2, support["x"] + support["width"] / 2)
        back = max(moving["z"] - moving["depth"] / 2, support["z"] - support["depth"] / 2)
        front = min(moving["z"] + moving["depth"] / 2, support["z"] + support["depth"] / 2)
        overlap = right > left and front > back
        if perfect != (overlap and abs(offset) <= config["perfectTolerance"]):
            raise ValueError("InvalidPlacements")
        speed = min(config["maxSpeed"], config["initialSpeed"] + score * config["speedIncrement"])
        minimum += max(0.0, config["movementRange"] + offset) / speed
        # Canonical binary64 values make JSON number spelling/key order irrelevant.
        digest.update(json.dumps([axis, (offset if offset else 0.0).hex(), perfect],
                                 separators=(",", ":")).encode("ascii"))
        if not overlap:
            failed = True
        else:
            if not perfect:
                support = {"x": left + (right - left) / 2, "z": back + (front - back) / 2,
                           "width": right - left, "depth": front - back}
            score += 1
            minimum += 0.22
    if not failed:
        raise ValueError("MissingFinalFailure")
    return score, minimum, digest.hexdigest()


def get_ranking(game_id: str, gp_table, limit: int | None = 10,
                profile_pic_url_fn=None, *, game_type="STACK", meta=None) -> dict:
    return leaderboard.ranking(game_id, game_type, gp_table, limit, label=display_name,
                               profile_pic_url_fn=profile_pic_url_fn, meta=meta)


def player_rank(game_id: str, player_id: int, gp_table, *, game_type="STACK") -> int | None:
    return leaderboard.position(game_id, game_type, gp_table, player_id)["rank"]


def response_status(result: dict) -> int:
    if result.get("ok"):
        return 200
    return {
        "AttemptAlreadyStarted": 409,
        "AttemptConflict": 409,
        "AttemptNotStarted": 409,
        "PlayerNotFound": 404,
        "GameInactive": 403,
        "GameNotFound": 404,
        "internal_error": 500,
        "BadScoreResponse": 502,
        "StackPrizeConflict": 503,
        "StackClosing": 409,
        "StackClosed": 409,
        "AttemptTooEarly": 409,
        "AttemptExpired": 409,
        "AttemptAlreadyStarted": 409,
        "InvalidShots": 400,
        "InvalidBasketConfig": 400,
        "InvalidBasketFields": 400,
        "InvalidBasketAction": 400,
        "InvalidDriveConfig": 400,
        "InvalidDriveFields": 400,
        "InvalidDriveAction": 400,
        "InvalidDistance": 400,
        "InvalidStackConfig": 400,
        "KivlyMembershipRequired": 403,
        "KivlyDuplicateParticipation": 409,
        "KivlyAlreadyPlayed": 409,
        "KivlyConnectionRequired": 409,
        "KivlyUnavailable": 503,
    }.get(result.get("error"), 400)
