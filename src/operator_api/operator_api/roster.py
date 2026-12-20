from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from stand_common import client_index, event_runtime, prize_inventory, rewards as stack_prizes
from stand_common.email_verification import identity_id
from stand_common.game_access import ATTEMPT_GAMES
from stand_common.http_api import RequestError, page
from stand_common.utils import _get_claims, _iso_now, _read_json_body, _resp, log

from operator_api import resources


def _player_admin_game(event):
    params = resources.get_query_params(event)
    body = _read_json_body(event)
    if not isinstance(body, dict):
        body = {}
    game_id_raw = params.get("gameId") or body.get("gameId")
    if not isinstance(game_id_raw, str) or not game_id_raw.strip():
        return None, _resp(400, {"error": "Missing required field 'gameId'."})
    game_id = game_id_raw.strip()

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return None, _resp(401, {"error": "Missing sub claim (unauthorized)"})

    try:
        item = resources.games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
    except ClientError as exc:
        log("PlayerAdminGetGameFailed", {"error": str(exc), "gameId": game_id})
        return None, _resp(500, {"error": "GetItemFailed"})
    if not item:
        return None, _resp(404, {"error": "GameNotFound", "gameId": game_id})
    if (item.get("ownerUserId") or "") != owner_user_id:
        return None, _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})
    return (game_id, owner_user_id, item), None


def get_players(event):
    game, error = _player_admin_game(event)
    if error:
        return error
    game_id, owner, _ = game
    players = []
    kwargs = {
        "KeyConditionExpression": Key("gameId").eq(game_id),
        "ProjectionExpression": "playerId, #username, instagramUsername",
        "ExpressionAttributeNames": {"#username": "username"},
    }
    try:
        items, cursor = page(resources.gp_table, kwargs, resources.get_query_params(event),
                             ["participants", owner, game_id], resources.PLAYER_TOKEN_SECRET)
        for item in items:
            player_id = int(item["playerId"])
            username = item.get("username") or item.get("instagramUsername")
            players.append({
                "playerId": player_id,
                "username": username.strip() if isinstance(username, str) and username.strip() else f"Jugador {player_id}",
            })
    except RequestError:
        raise
    except (ClientError, KeyError, TypeError, ValueError) as exc:
        log("PlayerAdminListFailed", {"error": str(exc), "gameId": game_id})
        return _resp(500, {"error": "PlayerListFailed"})
    return _resp(200, {"ok": True, "items": players, "nextCursor": cursor})


def delete_player(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "Invalid JSON body"})
    player_id_raw = body.get("playerId")
    if isinstance(player_id_raw, bool):
        return _resp(400, {"error": "playerId must be a positive integer."})
    try:
        player_id = int(player_id_raw)
        if player_id <= 0 or str(player_id_raw).strip() != str(player_id):
            raise ValueError
    except (TypeError, ValueError):
        return _resp(400, {"error": "playerId must be a positive integer."})

    game, error = _player_admin_game(event)
    if error:
        return error
    game_id, owner_user_id, game_item = game

    if game_item.get("archivedAt") or game_item.get("lifecycleState") in ("closing", "inactive"):
        return _resp(409, {"error": "GameInactive"})
    if game_item.get("gameType") in ATTEMPT_GAMES and game_item.get("rewardState") in ("closing", "closed"):
        return _resp(409, {"error": "StackClosing", "detail": "The final ranking cannot be changed."})

    try:
        player_response = resources.gp_table.get_item(
            Key={"gameId": game_id, "playerId": player_id},
            ConsistentRead=True,
        )
    except ClientError as exc:
        log("PlayerAdminGetPlayerFailed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
        return _resp(500, {"error": "GetPlayerFailed"})
    player = player_response.get("Item")
    if not player:
        return _resp(404, {"error": "PlayerNotFound", "playerId": player_id})

    identity_mapping = None
    if player.get("email"):
        if not resources.EMAIL_VERIFICATION_TABLE:
            log("PlayerAdminIdentityTableMissing", {"gameId": game_id, "playerId": player_id})
            return _resp(500, {"error": "PlayerIdentityCleanupUnavailable"})
        identity_key = identity_id(resources.PLAYER_TOKEN_SECRET, game_id, player["email"])
        try:
            identity_mapping = resources.dynamodb.Table(resources.EMAIL_VERIFICATION_TABLE).get_item(
                Key={"id": identity_key},
                ConsistentRead=True,
            ).get("Item")
        except ClientError as exc:
            log("PlayerAdminGetIdentityFailed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
            return _resp(500, {"error": "PlayerIdentityCleanupUnavailable"})

    existing_winners = game_item.get("raffleWinners")
    existing_winners = existing_winners if isinstance(existing_winners, list) else []
    remaining_winners = [
        winner for winner in existing_winners
        if not isinstance(winner, dict) or str(winner.get("playerId")) != str(player_id)
    ]
    try:
        runtime_actions = event_runtime.removal_actions(resources.dynamodb, player)
    except RequestError:
        raise
    except ClientError as exc:
        log("PlayerAdminGetCountersFailed", {"error": str(exc), "gameId": game_id})
        return _resp(500, {"error": "GetItemFailed"})
    except (TypeError, ValueError, OverflowError) as exc:
        log("PlayerAdminInvalidGameCounters", {"error": str(exc), "gameId": game_id})
        return _resp(500, {"error": "InvalidGameCounters"})

    update_expression = "SET raffleWinners = :winners, updatedAt = :now"
    values = {
        ":winners": remaining_winners,
        ":now": _iso_now(),
        ":owner": owner_user_id,
    }
    conditions = ["ownerUserId = :owner", "attribute_exists(gameId)"]
    if "isActive" in game_item:
        conditions.append("isActive = :expectedActive")
        values[":expectedActive"] = game_item["isActive"]
    else:
        conditions.append("attribute_not_exists(isActive)")
    if game_item.get("gameType") in ATTEMPT_GAMES and "rewardProgram" in game_item:
        revision = game_item.get("rewardRevision", 0)
        update_expression += ", rewardRevision = :nextRevision"
        values[":nextRevision"] = revision + 1
        if revision == 0:
            conditions.append("attribute_not_exists(rewardRevision)")
        else:
            conditions.append("rewardRevision = :previousRevision")
            values[":previousRevision"] = revision
    if "raffleWinners" in game_item:
        conditions.append("raffleWinners = :expectedWinners")
        values[":expectedWinners"] = game_item["raffleWinners"]
    else:
        conditions.append("attribute_not_exists(raffleWinners)")
    release = None
    if game_item.get("lifecycleState") or "rewardProgram" in game_item:
        try:
            release = stack_prizes.release_player(resources.dynamodb, game_item, player_id)
        except (stack_prizes.PrizeError, prize_inventory.InventoryError) as exc:
            log("PlayerAdminPrizeReleaseFailed", {"error": exc.code, "gameId": game_id, "playerId": player_id})
            return _resp(exc.status, {"error": exc.code})
        if release["sets"]:
            update_expression += ", " + ", ".join(release["sets"])
            values.update(release["values"])
            conditions.extend(release["conditions"])
            if ("rewardStock = :releasedStock" in release["sets"]
                    and not any("rewardRevision" in condition for condition in conditions)):
                conditions.append("rewardStock = :previousStock")
                values[":previousStock"] = game_item["rewardStock"]
    player_conditions = ["attribute_exists(gameId)", "attribute_exists(playerId)"]
    player_values = {}
    for field in ("validated", "validationCode"):
        if field in player:
            player_conditions.append(f"{field} = :{field}")
            player_values[f":{field}"] = player[field]
        else:
            player_conditions.append(f"attribute_not_exists({field})")
    transaction = [
        {
            "Update": {
                "TableName": resources.GAMES_TABLE,
                "Key": {"gameId": game_id},
                "UpdateExpression": update_expression,
                "ConditionExpression": " AND ".join(conditions),
                "ExpressionAttributeValues": values,
                **({"ExpressionAttributeNames": release["names"]} if release and release["names"] else {}),
            }
        },
        {
            "Delete": {
                "TableName": resources.GAMEPLAYER_TABLE,
                "Key": {"gameId": game_id, "playerId": player_id},
                "ConditionExpression": " AND ".join(player_conditions),
                **({"ExpressionAttributeValues": player_values} if player_values else {}),
            }
        },
    ]
    if identity_mapping and str(identity_mapping.get("playerId")) == str(player_id):
        transaction.append({
            "Delete": {
                "TableName": resources.EMAIL_VERIFICATION_TABLE,
                "Key": {"id": identity_key},
                "ConditionExpression": "playerId = :removedPlayerId",
                "ExpressionAttributeValues": {":removedPlayerId": player_id},
            }
        })
    transaction.extend(runtime_actions)
    try:
        transaction.extend(client_index.delete_actions(
            resources.dynamodb, owner_user_id, game_id, player, resources.PLAYER_TOKEN_SECRET,
        ))
    except (client_index.ClientIndexError, KeyError, ValueError) as exc:
        log("PlayerAdminClientIndexCleanupFailed", {
            "error": str(exc), "gameId": game_id, "playerId": player_id,
        })
        return _resp(500, {"error": "PlayerIdentityCleanupUnavailable"})
    if release:
        transaction.extend(release["operations"])
    if len(transaction) > 100:
        return _resp(409, {"error": "PlayerHasTooManyAwards"})
    try:
        resources.dynamodb.meta.client.transact_write_items(TransactItems=transaction)
    except ClientError as exc:
        code = (exc.response.get("Error") or {}).get("Code")
        reasons = exc.response.get("CancellationReasons") or []
        conditional_failure = code == "TransactionCanceledException" and any(
            reason.get("Code") == "ConditionalCheckFailed" for reason in reasons
        )
        if conditional_failure:
            return _resp(409, {"error": "PlayerChanged", "detail": "Refresh the player list and retry."})
        log("PlayerAdminDeleteFailed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
        return _resp(500, {"error": "PlayerDeleteFailed"})

    if release:
        try:
            current = resources.games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
            if current:
                stack_prizes.reassign_ranking(resources.dynamodb, current)
        except Exception as exc:  # The removal is committed; ranking prizes can be re-granted later.
            log("PlayerAdminRankingReassignFailed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
        return _resp(200, {"ok": True, "playerId": player_id, "releasedAwards": len(release["voided"])})
    return _resp(200, {"ok": True, "playerId": player_id})
