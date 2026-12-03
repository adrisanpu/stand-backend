# lambda_function.py  (handler: lambda_function.lambda_handler)
import os
from stand_common import game_forms
import json
import base64

import boto3
from stand_common.utils import log, _json_sanitize, _resp, _get_claims, verify_player_token
from stand_common.ruleta_gameplay import RuletaSpinError, spin as ruleta_spin
from stand_common import stack_prizes

import games.t1mer as t1mer
import games.stack as stack
import games.basket as basket
import games.drive as drive
from stand_common.stack import response_status as stack_response_status, get_ranking as stack_ranking

# ===== ENV =====
GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-game-table")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-gameplayer-table")
USER_MEDIA_BUCKET = os.environ.get("USER_MEDIA_BUCKET", "")
PLAYER_TOKEN_SECRET = os.environ.get("PLAYER_TOKEN_SECRET", "stand-dev-player-token-v1")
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


def _parse_body(event):
    raw = event.get("body")
    if raw and event.get("isBase64Encoded"):
        try:
            raw = base64.b64decode(raw).decode("utf-8")
        except Exception as e:
            log("score_body_base64_decode_error", {"error": repr(e)})
            raw = None

    if not raw:
        return {}

    try:
        return json.loads(raw)
    except Exception as e:
        log("score_body_json_parse_error", {"error": repr(e), "raw_sample": str(raw)[:200]})
        return {}


def _method(event):
    return (
        event.get("httpMethod")
        or event.get("requestContext", {}).get("http", {}).get("method", "GET")
    ).upper()


def _get_game_meta(game_id: str):
    resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
    return resp.get("Item")


# -------------------- POST: store score --------------------
def _handle_post(event):
    body = _parse_body(event)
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
    player_claims = verify_player_token(event.get("playerToken", ""), PLAYER_TOKEN_SECRET)
    if not (claims.get("sub") and claims["sub"] == meta.get("ownerUserId")) and not (
        player_claims and player_claims.get("gameId") == game_id
        and str(player_claims.get("playerId")) == str(body.get("playerId"))
        and meta.get("gameType") in ("T1MER", "STACK", "BASKET", "DRIVE")
    ):
        return _resp(403, {"ok": False, "error": "Forbidden"})
    closing_finish = (meta.get("gameType") in ("STACK", "BASKET", "DRIVE")
                      and meta.get("stackPrizeState") == "closing" and body.get("action") == "finish")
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

    if game_type == "L3TRAS":
        log("score_l3tras_ack", {"gameId": game_id, "success": body.get("success")})
        return _resp(200, {"ok": True, "gameId": game_id, "gameType": game_type})

    if game_type == "T1MER":
        def persist(**update):
            stack_prizes.transact(dynamo_r, [
                stack_prizes.game_update(meta, "", {":active": True}, extra=" AND isActive = :active"),
                {"Update": {"TableName": GAMEPLAYER_TABLE, **update}},
            ])
        result = t1mer.store_score(
            game_id=game_id,
            game_type_upper=game_type,
            gp_table=gp_table,
            payload=body,
            log_fn=log,
            persist=persist,
        )

        return _resp(200 if result.get("ok") else 400, result)

    if game_type == "STACK":
        result = stack.store_score(game_id, gp_table, body, meta)
        return _resp(stack_response_status(result), _json_sanitize(result))

    if game_type == "BASKET":
        result = basket.store_score(game_id, gp_table, body, meta)
        return _resp(stack_response_status(result), _json_sanitize(result))

    if game_type == "DRIVE":
        result = drive.handle_score(meta, body, gp_table)
        return _resp(stack_response_status(result), _json_sanitize(result))

    return _resp(400, {"ok": False, "error": "UnsupportedGame", "message": f"{game_type} no soporta score."})


# -------------------- GET: ranking --------------------
def _handle_get(event):
    params = event.get("queryStringParameters") or {}

    game_id = (params.get("gameId") or "").strip().upper()
    limit_raw = params.get("limit") or "10"

    try:
        limit = int(limit_raw)
    except Exception:
        limit = 10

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

    if game_type in ("STACK", "BASKET", "DRIVE"):
        return _resp(200, _json_sanitize(
            stack_ranking(
                game_id, gp_table, limit, profile_pic_url_fn=_player_profile_pic_url,
                game_type=game_type,
            )
        ))

    if game_type == "T1MER":
        result = t1mer.get_ranking(
            game_id=game_id,
            game_type_upper=game_type,
            gp_table=gp_table,
            limit=limit,
            log_fn=log,
            profile_pic_url_fn=_player_profile_pic_url,
        )
        return _resp(200, result)

    return _resp(400, {"ok": False, "error": "UnsupportedGame", "message": f"{game_type} no soporta ranking."})


def lambda_handler(event, context):
    try:
        m = _method(event)

        if m == "OPTIONS":
            return {"statusCode": 204, "body": ""}

        if m == "POST":
            return _handle_post(event)

        if m == "GET":
            return _handle_get(event)

        return _resp(405, {"ok": False, "error": "MethodNotAllowed", "method": m})

    except game_forms.FormError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except stack_prizes.PrizeError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except Exception as e:
        log("score_internal_error", {"error": repr(e)})
        return _resp(500, {"ok": False, "error": "internal_error", "detail": repr(e)})
