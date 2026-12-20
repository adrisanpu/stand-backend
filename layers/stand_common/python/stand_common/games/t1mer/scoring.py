import math
from decimal import Decimal

from botocore.exceptions import ClientError

from stand_common import leaderboard
from stand_common.games.t1mer import rules as t1mer
from stand_common.utils import _iso_now, get_game_type_blob


def store_score(game_id: str, game_type_upper: str, gp_table, payload: dict, log_fn, persist=None):
    """
    Payload esperado:
    {
      "gameId": "...",
      "playerId": 12,
      "timer": "10.123",
      "score": 123
    }

    Guarda en:
      type.T1MER.timer
      type.T1MER.score
      type.T1MER.scoreUpdatedAt
    """

    gk = (game_type_upper or "").upper()
    if not gk:
        return {"ok": False, "error": "missing_gameType"}

    player_id_raw = payload.get("playerId")
    timer_raw = payload.get("timer")
    score_raw = payload.get("score")

    if player_id_raw is None or timer_raw is None or score_raw is None:
        return {"ok": False, "error": "missing_fields", "message": "Faltan playerId, timer o score."}

    try:
        player_id = int(str(player_id_raw).strip())
    except Exception:
        return {"ok": False, "error": "invalid_playerId", "message": "playerId debe ser numérico."}

    try:
        submitted_timer = float(str(timer_raw).strip())
    except Exception:
        return {"ok": False, "error": "invalid_timer", "message": "timer debe ser un número (segundos)."}
    if not math.isfinite(submitted_timer) or submitted_timer < 0:
        return {"ok": False, "error": "invalid_timer", "message": "timer debe ser un número finito no negativo."}

    try:
        score_int = int(score_raw)
    except Exception:
        return {"ok": False, "error": "invalid_score", "message": "score debe ser entero."}

    # 1) comprobar jugador existe
    resp = gp_table.get_item(Key={"gameId": game_id, "playerId": int(player_id)})
    item = resp.get("Item")
    if not item:
        return {"ok": False, "error": "player_not_found", "message": "No existe ningún jugador con ese playerId."}

    existing_blob = get_game_type_blob(item, gk)
    if existing_blob.get("score") is not None:
        return {
            "ok": False,
            "error": "already_scored",
            "message": "Este jugador ya tiene una puntuación. Solo se permite un intento.",
            "playerId": player_id,
        }

    # 2) escribir score/timer (type map pre-initialized by assigner on join)
    now = _iso_now()

    try:
        (persist or gp_table.update_item)(
            Key={"gameId": game_id, "playerId": int(player_id)},
            UpdateExpression=("SET #type.#g.timer = :t, #type.#g.score = :s, #type.#g.scoreUpdatedAt = :ts"
                              + leaderboard.INDEX_UPDATE),
            ConditionExpression="attribute_not_exists(#type.#g.score)",
            ExpressionAttributeNames={"#type": "type", "#g": gk},
            ExpressionAttributeValues={
                ":t": Decimal(str(submitted_timer)),
                ":s": Decimal(int(score_int)),
                ":ts": now,
                **leaderboard.score_values(gk, game_id, player_id, score_int, timer=submitted_timer),
            },
        )
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return {
                "ok": False,
                "error": "already_scored",
                "message": "Este jugador ya tiene una puntuación. Solo se permite un intento.",
                "playerId": player_id,
            }
        raise

    return {
        "ok": True,
        "gameId": game_id,
        "playerId": player_id,
        "username": item.get("username", ""),
        "timer": submitted_timer,
        "score": score_int,
        "scoreUpdatedAt": now,
        **leaderboard.position(game_id, gk, gp_table, player_id),
    }


def get_ranking(game_id: str, game_type_upper: str, gp_table, limit: int, log_fn,
                profile_pic_url_fn=None, *, meta=None):
    gk = (game_type_upper or "").upper()
    if not gk:
        return {"ok": False, "error": "missing_gameType"}

    return t1mer.get_ranking(
        game_id, gk, gp_table, limit, label=lambda player: player.get("username", ""),
        profile_pic_url_fn=profile_pic_url_fn, meta=meta,
    )
