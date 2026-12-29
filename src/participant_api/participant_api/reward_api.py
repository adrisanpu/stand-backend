import base64
import json
import os
import re

import boto3
from botocore.exceptions import ClientError

from stand_common import game_forms, kivly_registration, kivly_rewards, rewards as stack_prizes
from stand_common.games.stack.rules import get_ranking as stack_ranking
from stand_common.utils import (
    _json_sanitize, _read_json_body, _resp, get_game_type_blob, is_valid_join_code,
    issue_prize_token, log, verify_player_token, verify_prize_token,
)

from participant_api import outcomes, participants


def _set_prize_delivered(game_id: str, player_id: int, game_type: str, attr: str) -> None:
    """Ensure type.<gameType>.<attr> = true (three-step Dynamo path like game PUT)."""
    key = {"gameId": game_id, "playerId": int(player_id)}
    meta = participants.get_game(game_id)
    if meta and not meta.get("lifecycleState"):
        from stand_common import prize_inventory
        if prize_inventory.enabled():
            player = participants.get_player(game_id, player_id)
            condition = "validation" if attr == "validationPrizeDelivered" else "raffle"
            try:
                award = prize_inventory.legacy_claim(participants.dynamo_r, meta, player, condition)
            except prize_inventory.InventoryError as exc:
                raise stack_prizes.PrizeError(exc.code, exc.status) from None
            if not award:
                raise stack_prizes.PrizeError("InventoryNotAssigned")
            stack_prizes.redeem(participants.dynamo_r, game_id, player_id, award["id"])
            return
    if meta and meta.get("lifecycleState"):
        condition = "validation" if attr == "validationPrizeDelivered" else "raffle"
        award = next((row for row in stack_prizes.player_records(participants.dynamo_r, game_id, player_id)
                      if row.get("playerId") == player_id and row.get("condition") == condition
                      and row.get("id", "").startswith("award_")), None)
        if award:
            stack_prizes.redeem(participants.dynamo_r, game_id, player_id, award["id"])
            return
        raise stack_prizes.PrizeError(
            "NotEligible" if meta["lifecycleState"] == "inactive" else "PrizesCalculating",
        )
    participants.gp_table.update_item(
        Key=key,
        UpdateExpression="SET #type = if_not_exists(#type, :tinit)",
        ExpressionAttributeNames={"#type": "type"},
        ExpressionAttributeValues={":tinit": {}},
    )
    participants.gp_table.update_item(
        Key=key,
        UpdateExpression="SET #type.#g = if_not_exists(#type.#g, :ginit)",
        ExpressionAttributeNames={"#type": "type", "#g": game_type},
        ExpressionAttributeValues={":ginit": {}},
    )
    stack_prizes.transact(participants.dynamo_r, [
        stack_prizes.game_update(meta, ""),
        {"Update": {
            "TableName": os.environ["GAMEPLAYER_TABLE"], "Key": key,
            "UpdateExpression": "SET #type.#g.#a = :d",
            "ConditionExpression": "attribute_not_exists(#type.#g.#a) OR #type.#g.#a = :no",
            "ExpressionAttributeNames": {"#type": "type", "#g": game_type, "#a": attr},
            "ExpressionAttributeValues": {":d": True, ":no": False},
        }},
    ])


def kivly_reward(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    game_id, token = body.get("gameId"), body.get("playerToken")
    if not isinstance(game_id, str) or not is_valid_join_code(game_id):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})
    if not isinstance(token, str):
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    claims = verify_player_token(token, participants.PLAYER_TOKEN_SECRET)
    if not claims or claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    meta = participants.get_game(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not meta.get("isActive", True) or not participants.is_mobile_play(meta):
        return _resp(403, {"ok": False, "error": "GameInactive"})
    if (meta.get("gameType") or "").upper() != "STACK":
        return _resp(400, {"ok": False, "error": "UnsupportedGameType"})
    player = participants.get_player(game_id, claims["playerId"])
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    result = ({"status": "none"} if meta.get("lifecycleState") or "prizeProgram" in get_game_type_blob(player, "STACK").get("attempt", {})
              else kivly_rewards.completion_reward(participants.dynamo_r, meta, player))
    return _resp(200, _json_sanitize({
        "ok": True, "gameId": game_id, "playerId": claims["playerId"], "reward": result,
    }))


def wallet_pass(event):
    if os.environ.get("STAND_WALLET_PASSES_ENABLED", "false").lower() != "true":
        return _resp(503, {"ok": False, "error": "WalletPassUnavailable"})
    params = event.get("queryStringParameters") or {}
    token = params.get("token", "")
    platform = params.get("platform", "")
    claims = verify_prize_token(token, participants.PLAYER_TOKEN_SECRET, allow_expired=True)
    if not claims:
        return _resp(400, {"ok": False, "error": "InvalidPrizeToken"})
    if platform not in ("apple", "google"):
        return _resp(400, {"ok": False, "error": "InvalidWalletPlatform"})

    # Only wallet requests need the native signing dependencies.
    from stand_common import wallet_passes

    meta = participants.get_game(claims["gameId"])
    player = participants.get_player(claims["gameId"], claims["playerId"])
    if not meta or not player:
        return _resp(404, {"ok": False, "error": "PrizeNotFound"})
    game_forms.require(meta, player, "prize")

    pass_claims = claims
    if claims["kind"] == "a":
        award = stack_prizes.table(participants.dynamo_r).get_item(
            Key={"gameId": claims["gameId"], "id": claims["awardId"]}, ConsistentRead=True,
        ).get("Item")
        if (not award or award.get("playerId") != claims["playerId"]
                or award.get("state") != "available"
                or (award.get("prize") or {}).get("source") != "stand"):
            return _resp(404, {"ok": False, "error": "PrizeNotFound"})
        prize = award["prize"]
        details = {
            "id": award["id"], "gameId": claims["gameId"], "playerId": claims["playerId"],
            "name": prize["name"], "gameName": meta.get("gameName") or "STAND",
        }
    else:
        prize_key = {"v": "validation", "r": "raffle", "k": "ranking"}[claims["kind"]]
        condition = prize_key
        game_type_blob = get_game_type_blob(player, (meta.get("gameType") or "").upper())
        if meta.get("lifecycleState"):
            award = next((row for row in stack_prizes.player_records(
                              participants.dynamo_r, claims["gameId"], claims["playerId"])
                          if row.get("playerId") == claims["playerId"]
                          and row.get("condition") == condition
                          and (row.get("prize") or {}).get("source") == "stand"), None)
            if not award or award.get("state") != "available":
                return _resp(404, {"ok": False, "error": "PrizeNotFound"})
            pass_claims = {
                "gameId": claims["gameId"], "playerId": claims["playerId"],
                "kind": "a", "awardId": award["id"],
            }
            prize = award["prize"]
        else:
            prize = (participants.public_prize_catalog(meta) or {}).get(prize_key)
            delivered = {
                "validation": game_type_blob.get("validationPrizeDelivered"),
                "raffle": game_type_blob.get("prizeDelivered"),
                "ranking": game_type_blob.get("rankingPrizeDelivered"),
            }[prize_key]
            eligible = {
                "validation": player.get("validated") is True,
                "raffle": bool(game_type_blob.get("raffleWin")),
                "ranking": True,
            }[prize_key]
            if (not prize or not isinstance(prize.get("name"), str) or delivered or not eligible):
                return _resp(404, {"ok": False, "error": "PrizeNotFound"})
        details = {
            "id": claims["kind"], "gameId": claims["gameId"], "playerId": claims["playerId"],
            "name": prize["name"], "gameName": meta.get("gameName") or "STAND",
        }

    secret_name = os.environ.get("WALLET_CREDENTIALS_SECRET_NAME", "")
    if not secret_name:
        return _resp(503, {"ok": False, "error": "WalletPassUnavailable"})
    try:
        secret = boto3.client("secretsmanager").get_secret_value(SecretId=secret_name)
        credentials = json.loads(secret.get("SecretString") or "")
        provider_credentials = credentials.get(platform)
        if not isinstance(provider_credentials, dict):
            raise wallet_passes.WalletPassError("WalletPassUnavailable")
        pass_token = issue_prize_token(
            pass_claims["gameId"], pass_claims["playerId"], pass_claims["kind"],
            participants.PLAYER_TOKEN_SECRET, ttl_seconds=315360000,
            award_id=pass_claims.get("awardId"),
        )
        if platform == "apple":
            content = wallet_passes.build_apple_pass(details, pass_token, provider_credentials)
            return {
                "statusCode": 200,
                "headers": {
                    "Content-Type": "application/vnd.apple.pkpass",
                    "Content-Disposition": 'attachment; filename="stand-award.pkpass"',
                    "Cache-Control": "no-store",
                    "Access-Control-Allow-Origin": "*",
                },
                "isBase64Encoded": True,
                "body": base64.b64encode(content).decode("ascii"),
            }
        save_url = wallet_passes.build_google_save_url(details, pass_token, provider_credentials)
        return {
            "statusCode": 302,
            "headers": {"Location": save_url, "Cache-Control": "no-store"},
            "body": "",
        }
    except wallet_passes.WalletPassError:
        return _resp(503, {"ok": False, "error": "WalletPassUnavailable"})
    except (ClientError, ValueError, TypeError) as exc:
        log("wallet_pass_generation_failed", {"errorType": type(exc).__name__})
        return _resp(503, {"ok": False, "error": "WalletPassUnavailable"})


def reward_email_retry(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    game_id = body.get("gameId")
    award_id = body.get("awardId")
    claims = verify_player_token(body.get("playerToken", ""), participants.PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if claims["gameId"] != game_id:
        return _resp(403, {"ok": False, "error": "TokenGameMismatch"})
    if not isinstance(award_id, str) or not re.fullmatch(r"award_[0-9a-f]{64}", award_id):
        return _resp(400, {"ok": False, "error": "InvalidAwardId"})

    key = {"gameId": game_id, "id": award_id}
    try:
        stack_prizes.table(participants.dynamo_r).update_item(
            Key=key,
            UpdateExpression="SET emailState = :pending, #w = :pending, dueAt = :now REMOVE emailError",
            ConditionExpression="playerId = :player AND emailState = :failed AND #s IN (:available, :confirmed)",
            ExpressionAttributeNames={"#w": "work", "#s": "state"},
            ExpressionAttributeValues={
                ":pending": "pending", ":now": 0, ":player": claims["playerId"],
                ":failed": "failed", ":available": "available", ":confirmed": "confirmed",
            },
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return _resp(409, {"ok": False, "error": "EmailNotRetryable"})
        raise
    stack_prizes.enqueue({"gameId": game_id, "id": award_id, "playerId": claims["playerId"]})
    return _resp(200, {"ok": True, "emailState": "pending"})


def redeem(event):
    body = _read_json_body(event)
    if body is None:
        return _resp(400, {"ok": False, "error": "InvalidJson"})

    prize_token = (body.get("prizeToken") or "").strip()
    claims = verify_prize_token(prize_token, participants.PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(400, {"ok": False, "error": "InvalidPrizeToken"})

    game_id = claims["gameId"]
    player_id = claims["playerId"]
    kind = claims["kind"]
    if body.get("gameId") is not None and body["gameId"] != game_id:
        return _resp(400, {"ok": False, "error": "TokenGameMismatch"})

    meta = participants.get_game(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    from stand_common import prize_inventory
    inventory_active = prize_inventory.enabled()
    if (not meta.get("isActive", True) and not meta.get("lifecycleState") and not inventory_active
            and not (kind == "a" and meta.get("rewardState") in ("closing", "closed"))):
        return _resp(403, {"ok": False, "error": "GameInactive"})

    game_type = (meta.get("gameType") or "").upper()
    if game_type not in {"EMPAREJA2", "STACK"} and kind != "a":
        return _resp(400, {"ok": False, "error": "UnsupportedGameType"})

    player = participants.get_player(game_id, player_id)
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})

    game_forms.require(meta, player, "prize")
    if kind != "a":
        kivly_registration.require_player(participants.dynamo_r, meta, player)
    blob = get_game_type_blob(player, game_type)

    if kind == "a":
        try:
            prize = stack_prizes.redeem(participants.dynamo_r, game_id, player_id, claims["awardId"])
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        except game_forms.FormError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        return _resp(200, _json_sanitize({
            "ok": True, "gameId": game_id, "playerId": player_id, "kind": "award",
            "delivered": True, "label": participants.player_display_label(player), "prize": prize,
        }))

    if game_type == "EMPAREJA2" and meta.get("lifecycleState"):
        condition = {"v": "validation", "r": "raffle"}.get(kind)
        award = next((row for row in stack_prizes.player_records(participants.dynamo_r, game_id, player_id)
                      if row.get("playerId") == player_id and row.get("condition") == condition
                      and row.get("id", "").startswith("award_")), None)
        if award:
            try:
                prize = stack_prizes.redeem(participants.dynamo_r, game_id, player_id, award["id"])
            except stack_prizes.PrizeError as exc:
                return _resp(exc.status, {"ok": False, "error": exc.code})
            return _resp(200, _json_sanitize({
                "ok": True, "gameId": game_id, "playerId": player_id, "kind": condition,
                "delivered": True, "label": participants.player_display_label(player), "prize": prize,
            }))

    if game_type == "STACK":
        if kind != "k":
            return _resp(400, {"ok": False, "error": "NotEligible"})
        from stand_common import prize_inventory
        if prize_inventory.enabled() and not meta.get("lifecycleState"):
            try:
                award = prize_inventory.legacy_claim(participants.dynamo_r, meta, player, "ranking")
                if not award:
                    return _resp(409, {"ok": False, "error": "InventoryNotAssigned"})
                prize = stack_prizes.redeem(participants.dynamo_r, game_id, player_id, award["id"])
            except (stack_prizes.PrizeError, prize_inventory.InventoryError) as exc:
                return _resp(exc.status, {"ok": False, "error": exc.code})
            return _resp(200, _json_sanitize({
                "ok": True, "gameId": game_id, "playerId": player_id, "kind": "ranking",
                "delivered": True, "label": participants.player_display_label(player), "prize": prize,
            }))
        if meta.get("lifecycleState"):
            award = next((row for row in stack_prizes.player_records(participants.dynamo_r, game_id, player_id)
                          if row.get("playerId") == player_id
                          and (row.get("prize") or {}).get("id") == "legacy_ranking"), None)
            if not award:
                return _resp(409, {"ok": False, "error": "PrizesCalculating"})
            try:
                prize = stack_prizes.redeem(participants.dynamo_r, game_id, player_id, award["id"])
            except stack_prizes.PrizeError as exc:
                return _resp(exc.status, {"ok": False, "error": exc.code})
            return _resp(200, _json_sanitize({
                "ok": True, "gameId": game_id, "playerId": player_id, "kind": "ranking",
                "delivered": True, "label": participants.player_display_label(player), "prize": prize,
            }))
        if blob.get("rankingPrizeDelivered"):
            return _resp(409, {"ok": False, "error": "AlreadyDelivered", "kind": "ranking"})
        ranking = stack_ranking(game_id, participants.gp_table, None)["results"]
        rank = next((entry["rank"] for entry in ranking if entry["playerId"] == player_id), None)
        if not outcomes.stack_ranking_prize_eligible(meta, rank):
            return _resp(400, {"ok": False, "error": "NotEligible"})
        prize = (participants.public_prize_catalog(meta) or {}).get("ranking")
        try:
            stack_prizes.transact(participants.dynamo_r, [stack_prizes.game_update(meta, ""), {"Update": {
                "TableName": os.environ["GAMEPLAYER_TABLE"],
                "Key": {"gameId": game_id, "playerId": int(player_id)},
                "UpdateExpression": "SET #type.#g.#delivered = :yes",
                "ConditionExpression": (
                    "attribute_exists(playerId) AND #type.#g.#attempt.#status = :finished "
                    "AND (attribute_not_exists(#type.#g.#delivered) OR #type.#g.#delivered = :no)"
                ),
                "ExpressionAttributeNames": {
                    "#type": "type", "#g": "STACK", "#delivered": "rankingPrizeDelivered",
                    "#attempt": "attempt", "#status": "status",
                },
                "ExpressionAttributeValues": {":yes": True, ":no": False, ":finished": "finished"},
            }}])
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return _resp(409, {"ok": False, "error": "AlreadyDelivered", "kind": "ranking"})
            log("public_redeem_failed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
            return _resp(500, {"ok": False, "error": "UpdateFailed"})
        return _resp(200, _json_sanitize({
            "ok": True, "gameId": game_id, "playerId": player_id, "kind": "ranking",
            "delivered": True, "label": participants.player_display_label(player),
            "prize": prize,
        }))

    if kind == "v":
        if not player.get("validated"):
            return _resp(400, {"ok": False, "error": "NotEligible"})
        if blob.get("validationPrizeDelivered"):
            return _resp(409, {"ok": False, "error": "AlreadyDelivered", "kind": "validation"})
        attr = "validationPrizeDelivered"
        kind_out = "validation"
    elif kind == "r":
        if not blob.get("raffleWin"):
            return _resp(400, {"ok": False, "error": "NotEligible"})
        if blob.get("prizeDelivered"):
            return _resp(409, {"ok": False, "error": "AlreadyDelivered", "kind": "raffle"})
        attr = "prizeDelivered"
        kind_out = "raffle"
    else:
        return _resp(400, {"ok": False, "error": "NotEligible"})

    prize = (participants.public_prize_catalog(meta) or {}).get(kind_out)
    try:
        _set_prize_delivered(game_id, player_id, "EMPAREJA2", attr)
    except stack_prizes.PrizeError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except ClientError as e:
        log("public_redeem_failed", {"error": str(e), "gameId": game_id, "playerId": player_id})
        return _resp(500, {"ok": False, "error": "UpdateFailed"})

    return _resp(200, _json_sanitize({
        "ok": True,
        "gameId": game_id,
        "playerId": player_id,
        "kind": kind_out,
        "delivered": True,
        "label": participants.player_display_label(player),
        "prize": prize,
    }))


def instagram_link(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    token = (body.get("playerToken") or "").strip() if isinstance(body.get("playerToken"), str) else ""
    game_id = (body.get("gameId") or "").strip() if isinstance(body.get("gameId"), str) else ""
    claims = verify_player_token(token, participants.PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if game_id and claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "TokenGameMismatch"})
    meta = participants.get_game(claims["gameId"])
    player = participants.get_player(claims["gameId"], claims["playerId"])
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    from stand_common import instagram
    purpose = body.get("purpose", "prize")
    if purpose not in ("prize", "raffle"):
        return _resp(400, {"ok": False, "error": "InvalidInstagramPurpose"})
    return _resp(200, _json_sanitize(instagram.create_participant_link(
        participants.dynamo_r, meta, player, purpose=purpose,
    )))


def instagram_check(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    token = (body.get("playerToken") or "").strip() if isinstance(body.get("playerToken"), str) else ""
    game_id = (body.get("gameId") or "").strip() if isinstance(body.get("gameId"), str) else ""
    claims = verify_player_token(token, participants.PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if game_id and claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "TokenGameMismatch"})
    meta = participants.get_game(claims["gameId"])
    player = participants.get_player(claims["gameId"], claims["playerId"])
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    from stand_common import instagram
    if not instagram.public_player_instagram(meta, player):
        return _resp(400, {"ok": False, "error": "InstagramNotEnabledForGame"})
    stack_prizes.release_instagram_awards(participants.dynamo_r, meta, player)
    refreshed = participants.get_player(claims["gameId"], claims["playerId"]) or player
    return _resp(200, _json_sanitize({
        "ok": True,
        "instagram": instagram.public_player_instagram(meta, refreshed),
    }))
