"""DRIVE configuration, distance validation, and public assignment DTO."""

from datetime import datetime, timezone

from stand_common.utils import get_game_type_blob
from stand_common.stack import player_rank

CONFIG_VERSION = "1"
MAX_DISTANCE = 1_000_000
VALID_FINISH_REASONS = frozenset({"collision", "offroad", "interrupted"})

DRIVE_CONFIG = {
    "configVersion": CONFIG_VERSION,
}


def game_config(game: dict) -> dict:
    """Return the versioned DRIVE config for a game item, raising if invalid."""
    config = get_game_type_blob(game, "DRIVE")
    if config != DRIVE_CONFIG:
        raise ValueError("Invalid DRIVE configuration.")
    return dict(DRIVE_CONFIG)


def validate_distance(distance) -> int:
    """Validate client-reported integer distance in meters (0..MAX_DISTANCE)."""
    if isinstance(distance, bool) or not isinstance(distance, int):
        raise ValueError("distance must be an integer.")
    if distance < 0 or distance > MAX_DISTANCE:
        raise ValueError(f"distance must be between 0 and {MAX_DISTANCE}.")
    return distance


def validate_finish_reason(reason) -> str:
    if reason is None:
        return "collision"
    if not isinstance(reason, str) or reason not in VALID_FINISH_REASONS:
        raise ValueError("Invalid finish reason.")
    return reason


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def public_assignment(player: dict, gp_table=None, profile_pic_url_fn=None) -> dict:
    """Return the public DRIVE assignment DTO without exposing internal fields."""
    blob = (player.get("type") or {}).get("DRIVE") or {}
    attempt = blob.get("attempt") if isinstance(blob.get("attempt"), dict) else None
    out = {
        "gameType": "DRIVE",
        "playerId": player.get("playerId"),
        "displayName": player.get("username") or player.get("displayName") or "",
        "attempt": None,
    }
    if profile_pic_url_fn and player.get("profilePicKey"):
        out["profilePicUrl"] = profile_pic_url_fn(player.get("profilePicKey"))

    if attempt:
        status = attempt.get("status")
        attempt_dto = {
            "attemptId": attempt.get("attemptId"),
            "status": status,
            "startedAt": attempt.get("startedAt"),
            "configVersion": attempt.get("configVersion", CONFIG_VERSION),
        }
        if attempt.get("finishedAt"):
            attempt_dto["finishedAt"] = attempt["finishedAt"]
        if attempt.get("finishReason"):
            attempt_dto["finishReason"] = attempt["finishReason"]
        out["attempt"] = attempt_dto

    if "score" in blob:
        out["score"] = int(blob["score"])
        if "scoreUpdatedAt" in blob:
            out["scoreUpdatedAt"] = blob["scoreUpdatedAt"]
        if gp_table is not None:
            out["rank"] = player_rank(
                player["gameId"],
                player["playerId"],
                gp_table,
                game_type="DRIVE",
            )
    return out
