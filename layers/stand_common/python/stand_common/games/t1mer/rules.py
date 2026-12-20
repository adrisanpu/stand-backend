"""Shared T1MER assignment and standings, with caller-specific display labels."""
from decimal import Decimal
from stand_common import leaderboard
from stand_common.utils import get_game_type_blob


def public_assignment(player: dict, display_name: str) -> dict:
    code = player.get("validationCode")
    blob = get_game_type_blob(player, "T1MER")
    assignment = {
        "playerId": player.get("playerId"),
        "displayName": display_name,
        "validationCode": int(code) if isinstance(code, Decimal) else code,
        "validated": bool(player.get("validated")),
    }
    if blob.get("score") is not None:
        assignment["score"] = int(blob["score"])
    if blob.get("timer") is not None:
        assignment["timer"] = float(blob["timer"])
    return assignment


def get_ranking(game_id, game_type, gp_table, limit, *, label, profile_pic_url_fn, meta=None):
    limit = min(limit, 100) if limit > 0 else 10
    result = leaderboard.ranking(game_id, game_type, gp_table, limit, label=label,
                                 profile_pic_url_fn=profile_pic_url_fn, meta=meta)
    return {**result, "gameId": game_id, "gameType": game_type, "limit": limit}
