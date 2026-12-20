# lambda_function.py  (handler: lambda_function.lambda_handler)
import os
from stand_common import game_forms

import boto3
from stand_common.utils import (
    log, _read_json_body, _json_sanitize, _resp, _get_claims,
)
from stand_common.games.ruleta.commands import RuletaSpinError, spin as ruleta_spin
from stand_common.game_access import ATTEMPT_GAMES

from stand_common.game_runtime.registry import GAMES
from stand_common.games.t1mer import scoring as t1mer
from stand_common.games.stack.rules import response_status as stack_response_status, get_ranking as stack_ranking

# ===== ENV =====
GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-events-v2")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-players-v2")
USER_MEDIA_BUCKET = os.environ.get("USER_MEDIA_BUCKET", "")
# ==============

dynamo_r = boto3.resource("dynamodb")
s3 = boto3.client("s3")
games_table = dynamo_r.Table(GAMES_TABLE)
gp_table = dynamo_r.Table(GAMEPLAYER_TABLE)


def _player_profile_pic_url(player: dict) -> str | None:
    photo_key = player.get("participantPhotoKey")
    if photo_key:
        if not USER_MEDIA_BUCKET:
            raise RuntimeError("Missing USER_MEDIA_BUCKET for participant photo")
        return s3.generate_presigned_url(
            "get_object", Params={"Bucket": USER_MEDIA_BUCKET, "Key": photo_key}, ExpiresIn=3600,
        )
    return None


def _get_game_meta(game_id: str):
    resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
    return resp.get("Item")


# -------------------- POST: store score --------------------
def operator(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})

    if not body.get("gameId"):
        return _resp(400, {"ok": False, "error": "MissingGameId"})
    if not isinstance(body.get("gameId"), str):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})
    game_id = body["gameId"].strip().upper()
    if not game_id:
        return _resp(400, {"ok": False, "error": "MissingGameId"})

    meta = _get_game_meta(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    claims = _get_claims(event)
    if not claims.get("sub") or claims["sub"] != meta.get("ownerUserId"):
        return _resp(403, {"ok": False, "error": "Forbidden"})
    closing_finish = (meta.get("gameType") in ATTEMPT_GAMES
                      and meta.get("rewardState") == "closing" and body.get("action") == "finish")
    if not meta.get("isActive", True) and not closing_finish:
        return _resp(403, {"ok": False, "error": "GameInactive"})

    game_type = (meta.get("gameType") or "").upper()
    if not game_type:
        return _resp(500, {"ok": False, "error": "MissingGameType"})

    log("score_post_request", {"gameId": game_id, "gameType": game_type})
    if game_forms.moment(meta) == "after_registration" and body.get("action") != "finish":
        try:
            player_id = int(body.get("playerId") or 0)
        except (ValueError, TypeError):
            return _resp(400, {"ok": False, "error": "InvalidPlayerId"})
        player = gp_table.get_item(
            Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True,
        ).get("Item") or {}
        if game_forms.pending(meta, player, "after_registration"):
            return _resp(409, {"ok": False, "error": "QuizRequired"})

    if game_type == "RULETA":
        owner = _get_claims(event).get("sub")
        if not owner or owner != meta.get("ownerUserId"):
            return _resp(403, {"ok": False, "error": "Forbidden"})
        if set(body) - {"gameId", "playerId"}:
            return _resp(400, {"ok": False, "error": "InvalidRuletaFields"})
        player_id = body.get("playerId")
        if (isinstance(player_id, str) and len(player_id) <= 20
                and player_id.isascii() and player_id.isdigit()):
            player_id = int(player_id)
        if isinstance(player_id, bool) or not isinstance(player_id, int) or player_id < 1:
            return _resp(400, {"ok": False, "error": "InvalidPlayerId"})
        player = gp_table.get_item(
            Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True,
        ).get("Item")
        if not player:
            return _resp(404, {"ok": False, "error": "PlayerNotFound"})
        try:
            result = ruleta_spin(meta, player, gp_table, dynamo=dynamo_r)
        except RuletaSpinError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        except ValueError:
            return _resp(400, {"ok": False, "error": "InvalidRuletaConfig"})
        return _resp(200, _json_sanitize({
            "ok": True, "gameId": game_id, "playerId": player_id, "result": result,
        }))

    result = submit(meta, body, gp_table, dynamo_r)
    status = stack_response_status(result) if game_type in ATTEMPT_GAMES else (200 if result["ok"] else 400)
    return _resp(status, result)


def submit(meta: dict, payload: dict, table, dynamo) -> dict:
    plugin = GAMES.get(meta.get("gameType"))
    if not plugin or not plugin.score:
        return {"ok": False, "error": "UnsupportedGame"}
    return plugin.score(meta, payload, table, dynamo)


def ranking(event):
    params = event.get("queryStringParameters") or {}

    game_id = (params.get("gameId") or "").strip().upper()
    limit_raw = params.get("limit") or "10"

    try:
        limit = int(limit_raw)
    except (TypeError, ValueError):
        return _resp(400, {"error": "InvalidLimit"})
    if not 1 <= limit <= 100:
        return _resp(400, {"error": "InvalidLimit"})

    if not game_id:
        return _resp(400, {"ok": False, "error": "MissingGameId"})

    meta = _get_game_meta(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    claims = _get_claims(event)
    if not claims.get("sub") or claims["sub"] != meta.get("ownerUserId"):
        return _resp(403, {"ok": False, "error": "Forbidden"})

    game_type = (meta.get("gameType") or "").upper()
    if not game_type:
        return _resp(500, {"ok": False, "error": "MissingGameType"})

    log("score_get_request", {"gameId": game_id, "gameType": game_type, "limit": limit})

    if game_type in ATTEMPT_GAMES:
        return _resp(200, _json_sanitize(
            stack_ranking(
                game_id, gp_table, limit, profile_pic_url_fn=_player_profile_pic_url,
                game_type=game_type, meta=meta,
            )
        ))

    if game_type == "T1MER":
        result = t1mer.get_ranking(
            game_id=game_id,
            game_type_upper=game_type,
            gp_table=gp_table,
            limit=limit, meta=meta,
            log_fn=log,
            profile_pic_url_fn=_player_profile_pic_url,
        )
        return _resp(200, result)

    return _resp(400, {"ok": False, "error": "UnsupportedGame", "message": f"{game_type} no soporta ranking."})
