from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from stand_common import event_runtime, game_forms, game_lifecycle, game_styles, home_canvas, instagram, raffle_async, reward_conditions, rewards as stack_prizes
from stand_common.games.basket import rules as basket_rules
from stand_common.games.cross import rules as cross_rules
from stand_common.games.drive import rules as drive_rules
from stand_common.game_access import ATTEMPT_GAMES, resolve_game_access
from stand_common.http_api import page
from stand_common.games.ruleta.rules import game_config as ruleta_game_config
from stand_common.games.stack.rules import game_config as stack_game_config
from stand_common.utils import (
    _as_int, _get_claims, _json_sanitize, _read_json_body, _resp, effective_participant_fields, log,
)

from operator_api import catalog_api, event_prizes, event_setup, event_thumbnail, resources


def _public_game_shape(item: dict, include_prize_catalog: bool = True) -> dict:
    # Safe shape for clients/players
    shape = {
        "gameId": item.get("gameId"),
        "gameName": item.get("gameName"),
        "gameType": item.get("gameType"),
        "isActive": bool(item.get("isActive", True)),
        "lifecycleState": game_lifecycle.state(item),
        "createdAt": item.get("createdAt"),
        "maxPlayers": item.get("maxPlayers"),
        "showRaffleOnHome": item.get("showRaffleOnHome", True),
        "prizeNotification": stack_prizes.notification_channels(item),
        "participantFields": effective_participant_fields(item),
    }
    shape = {k: v for k, v in shape.items() if v is not None}
    # Always the effective (legacy-resolved) pair, so clients never guess defaults.
    shape.update(resolve_game_access(item))
    if (item.get("gameType") or "").upper() == "RULETA":
        shape["type"] = {"RULETA": ruleta_game_config(item)}
        shape["ruletaConfigStored"] = "RULETA" in item.get("type", {})
    if include_prize_catalog and "prizeCatalog" in item:
        shape["prizeCatalog"] = event_prizes.serialize_prize_catalog(item)
    return shape


def _operator_game_shape(item: dict, include_prize_catalog: bool = True, review_version: int = 1) -> dict:
    shape = _public_game_shape(item, include_prize_catalog)
    if raffle_async.enabled(item):
        shape["raffleManualOnly"] = True
    draw = item.get("raffleDraw")
    if isinstance(draw, dict):
        shape["raffleDraw"] = {key: draw[key] for key in
                               ("id", "state", "checked", "eligible", "winners", "error", "startedAt", "completedAt")
                               if key in draw}
    shape["instagramDmAvailable"] = instagram.dm_enabled({
        **item, "prizeNotification": {"instagram": True},
    })
    if "setupReview" in item:
        shape["setupReview"] = event_setup.review_for_client(item["setupReview"], review_version)
    return shape


def _quiz_enabled_from_game(game_item: dict) -> bool:
    order = game_item.get("quizOrder") or []
    return isinstance(order, list) and len(order) > 0


def _raffle_winner_row(winner) -> dict | None:
    if not isinstance(winner, dict):
        return None
    username = winner.get("username")
    if not (isinstance(username, str) and username.strip()):
        # Winners stored before the Web-only migration only kept their historical display name here.
        username = winner.get("instagramUsername")
    row = {
        "playerId": winner.get("playerId"),
        "username": username.strip() if isinstance(username, str) and username.strip() else None,
        "wonAt": winner.get("wonAt"),
    }
    if winner.get("validationCode") is not None:
        row["validationCode"] = winner.get("validationCode")
    return row


def _raffle_winners_from_game(game_item: dict) -> list:
    winners = game_item.get("raffleWinners") or []
    if not isinstance(winners, list):
        return []
    notices = game_item.get("raffleNotices") if isinstance(game_item.get("raffleNotices"), dict) else {}
    result = []
    for winner in winners:
        row = _raffle_winner_row(winner)
        if row is None:
            continue
        if winner.get("noticeRequired"):
            row["noticeStatus"] = notices.get(str(row["playerId"]), "pending")
        result.append(row)
    return result


def _get_player_prize_delivered(game_id: str, player_id: int, game_type: str) -> bool:
    """Read type.<gameType>.prizeDelivered for a specific player, default False."""
    try:
        resp = resources.gp_table.get_item(Key={"gameId": game_id, "playerId": int(player_id)})
    except ClientError as e:
        log("GetPlayerFailed", {"error": str(e), "gameId": game_id, "playerId": player_id})
        return False
    it = resp.get("Item") or {}
    t = it.get("type") or {}
    blob = t.get((game_type or "").upper()) or {}
    return bool(blob.get("prizeDelivered", False))


def _add_game_settings(payload, item, *, by_id):
    game_type = (item.get("gameType") or "").upper()
    if game_type == "EMPAREJA2":
        payload["settings"] = {"empareja2": (item.get("type") or {}).get("EMPAREJA2") or {}}
        payload["empareja2CatalogPairCount"] = catalog_api.empareja2_catalog_pair_count()
    elif game_type == "LETRAS" and by_id:
        raw_letras = (item.get("type") or {}).get("LETRAS") or {}
        payload["settings"] = {"letras": {k: v for k, v in raw_letras.items() if k != "validationTimeLimitSeconds"}}
    elif game_type == "IMPOSTOR":
        payload["settings"] = {"impostor": (item.get("type") or {}).get("IMPOSTOR") or {}}
    elif game_type == "STACK":
        payload["game"]["type"] = {"STACK": stack_game_config(item)}
    elif game_type == "BASKET":
        payload["game"]["type"] = {"BASKET": basket_rules.game_config(item)}
    elif game_type == "DRIVE":
        payload["game"]["type"] = {"DRIVE": drive_rules.game_config(item)}
    elif game_type == "CROSS" and (not by_id or item.get("gameType") == "CROSS"):
        payload["game"]["type"] = {"CROSS": cross_rules.game_config(item)}
    event_prizes.stack_prize_settings(payload, item)


def get(event):
    """
    GET /v2/events/{id}, /v2/events/by-name?gameName=... or a page of owned events.
    The router binds the event ID before dispatch.
    """
    params = resources.get_query_params(event)
    review_version = 2 if params.get("reviewVersion") == "2" else 1
    body = _read_json_body(event) or {}

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})

    game_id = (params.get("gameId") or body.get("gameId") or "").strip()
    game_name = (params.get("gameName") or body.get("gameName") or "").strip()
    game_type_raw = (params.get("gameType") or body.get("gameType") or "").strip()

    # ---------------- 1) gameId ----------------
    if game_id:
        try:
            resp = resources.games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
            item = resp.get("Item")
        except ClientError as e:
            log("GetItem failed", {"error": str(e)})
            return _resp(500, {"error": "GetItemFailed", "detail": str(e)})

        if not item or item.get("deletedAt"):
            return _resp(404, {"error": "GameNotFound", "gameId": game_id})

        # owner only
        if (item.get("ownerUserId") or "") != owner_user_id:
            return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})

        if item.get("archivedAt") and not (params.get("configuration") == "true" and params.get("thumbnailPreview") == "true"
                                           and not item.get("deletionStartedAt")):
            return _resp(404, {"error": "GameNotFound", "gameId": game_id})
        if params.get("home") == "true":
            try:
                return _resp(200, {
                    "ok": True,
                    "gameId": item["gameId"],
                    "gameType": item["gameType"],
                    **event_setup.home_canvas_shape(item),
                })
            except home_canvas.HomeCanvasError as exc:
                return _resp(409, {"error": str(exc)})

        if params.get("form") == "true":
            try:
                return _resp(200, _json_sanitize(game_forms.operator_shape(resources.dynamodb, item)))
            except game_forms.FormError as exc:
                return _resp(exc.status, {"error": exc.code})
        if params.get("configuration") != "true" and not item.get("isActive", True) and not item.get("lifecycleState") and not (
            item.get("gameType") in ATTEMPT_GAMES and item.get("rewardState") in ("closing", "closed")
        ):
            return _resp(403, {"error": "GameInactive", "gameId": game_id})

        game_shape = _operator_game_shape(item, include_prize_catalog=False, review_version=review_version)
        payload = {"ok": True, "game": game_shape, "configRevision": int(item.get("configRevision", 0)),
                   "raffleWinners": _raffle_winners_from_game(item),
                   **event_runtime.counts(resources.dynamodb, game_id)}
        try:
            payload.update(event_setup.home_canvas_shape(item))
        except home_canvas.HomeCanvasError as exc:
            return _resp(409, {"error": str(exc)})
        try:
            payload.update(game_forms.public_config(item))
        except game_forms.FormError as exc:
            return _resp(exc.status, {"error": exc.code})
        if params.get("configuration") == "true":
            if item.get("gameType") == "EMPAREJA2":
                payload["empareja2PackId"] = item.get("empareja2PackId")
                payload["empareja2ScenarioPackId"] = item.get(
                    "empareja2ScenarioPackId", item.get("empareja2PackId"),
                )
                payload["empareja2ElementsPackId"] = item.get(
                    "empareja2ElementsPackId", item.get("empareja2PackId"),
                )
            try:
                payload.update(game_styles.resolve(item["gameType"], item))
            except ValueError as exc:
                return _resp(409, {"error": str(exc)})
            if item.get("visualScenario") is not None or item.get("visualAssets"):
                from stand_common import custom_assets
                try:
                    payload.update(custom_assets.present_visuals(
                        item, owner_user_id, resources.prize_s3, resources.USER_MEDIA_BUCKET,
                    ))
                except ValueError as exc:
                    return _resp(409, {"error": str(exc)})
            payload["thumbnail"] = event_thumbnail.describe(item)
            payload["configuration"] = (item.get("type") or {}).get(item.get("gameType"), {})
            if item.get("gameType") == "RULETA":
                from stand_common.games.ruleta.rules import game_config
                payload["configuration"] = game_config(item)
            payload["rewardConditionsRevision"] = reward_conditions.revision(item.get("prizeCatalog") or {})
        if "rewardProgram" in item and item.get("gameType") in ATTEMPT_GAMES:
            payload["prizeCatalog"] = {}
        elif "prizeCatalog" in item:
            payload["prizeCatalog"] = event_prizes.serialize_prize_catalog(item)
        _add_game_settings(payload, item, by_id=True)
        return _resp(200, payload)

    # ---------------- 2) gameName (optional) ----------------
    if game_name:
        try:
            q = resources.games_table.query(
                IndexName=resources.GSI_GAMENAME,
                KeyConditionExpression=Key("gameName").eq(game_name),
                Limit=5,
            )
            items = q.get("Items", []) or []
        except ClientError as e:
            log("Query by gameName failed", {"error": str(e)})
            return _resp(500, {"error": "QueryFailed", "detail": str(e)})
        except Exception as e:
            log("Query by gameName error", {"error": repr(e)})
            return _resp(500, {"error": "GameNameIndexError", "detail": repr(e)})

        # filtra por owner
        items = [it for it in items if (it.get("ownerUserId") or "") == owner_user_id]

        if not items:
            return _resp(404, {"error": "GameNotFound", "gameName": game_name})

        item = items[0]
        if item.get("archivedAt"):
            return _resp(404, {"error": "GameNotFound", "gameName": game_name})
        if not item.get("isActive", True) and not item.get("lifecycleState") and not (
            item.get("gameType") in ATTEMPT_GAMES and item.get("rewardState") in ("closing", "closed")
        ):
            return _resp(403, {"error": "GameInactive", "gameName": game_name})

        game_id = item.get("gameId")
        payload = {
            "ok": True,
            "game": _operator_game_shape(item, include_prize_catalog=False, review_version=review_version),
            "configRevision": int(item.get("configRevision", 0)),
            **event_runtime.counts(resources.dynamodb, game_id),
            "raffleWinners": _raffle_winners_from_game(item),
            "quiz": {
                "enabled": _quiz_enabled_from_game(item),
                "questionsCount": len(item.get("quizOrder") or []) if _quiz_enabled_from_game(item) else 0
            }
        }
        if "prizeCatalog" in item:
            payload["prizeCatalog"] = event_prizes.serialize_prize_catalog(item)
        # enrich raffleWinners with prizeDelivered flag per player
        try:
            game_type = (item.get("gameType") or "").upper()
            native_raffle = {
                row["playerId"]: row["state"] == "delivered"
                for row in stack_prizes.award_records(resources.dynamodb, game_id)
                if row.get("condition") == "raffle" and row.get("prize", {}).get("source") == "stand"
            } if item.get("lifecycleState") else {}
            winners_with_flags = []
            for w in payload.get("raffleWinners") or []:
                pid = w.get("playerId")
                delivered = False
                if pid is not None:
                    delivered = _get_player_prize_delivered(game_id, int(pid), game_type)
                    delivered = native_raffle.get(int(pid), delivered)
                row = dict(w)
                row["prizeDelivered"] = delivered
                winners_with_flags.append(row)
            payload["raffleWinners"] = winners_with_flags
        except Exception as e:
            log("RaffleWinnersPrizeDeliveredEnrichFailed", {"error": repr(e), "gameId": game_id})
        _add_game_settings(payload, item, by_id=False)
        return _resp(200, payload)

    return _list_games(owner_user_id, game_type_raw, params, review_version)


def _list_games(owner_user_id, game_type_raw, params, review_version):
    game_type = game_type_raw.upper() if game_type_raw else None
    if game_type and game_type not in resources.SUPPORTED_GAME_TYPES:
        return _resp(400, {
            "error": f"Unsupported gameType '{game_type_raw}'.",
            "supportedGameTypes": sorted(resources.SUPPORTED_GAME_TYPES),
        })

    archived = params.get("archived", "false")
    if archived not in ("true", "false"):
        return _resp(400, {"error": "archived must be true or false."})
    try:
        query = {
            "IndexName": resources.GSI_OWNER,
            "KeyConditionExpression": Key("ownerUserId").eq(owner_user_id),
        }
        items, cursor = page(resources.games_table, query, params,
                             ["events", owner_user_id, game_type, archived, review_version],
                             resources.PLAYER_TOKEN_SECRET)
    except ClientError as e:
        log("Owner query failed", {"error": str(e)})
        return _resp(500, {"error": "OwnerQueryFailed", "detail": str(e)})

    items = [it for it in items if not it.get("deletedAt")
             and bool(it.get("archivedAt")) == (archived == "true")]
    if game_type:
        items = [it for it in items if (it.get("gameType") or "").upper() == game_type]

    items.sort(key=lambda x: (x.get("createdAt") or ""), reverse=True)
    counts = event_runtime.player_counts(resources.dynamodb, items)

    return _resp(200, {
        "ok": True,
        "ownerUserId": owner_user_id,
        "gameType": game_type,
        "count": len(items),
        "nextCursor": cursor,
        "items": [
            {
                **_operator_game_shape(it, review_version=review_version),
                "thumbnail": event_thumbnail.describe(it),
                "playerCount": counts[it["gameId"]],
                "isActive": bool(it.get("isActive", True)),
                "lifecycleState": game_lifecycle.state(it),
                **({"archivedAt": it["archivedAt"]} if it.get("archivedAt") else {}),
                **({"deletionStartedAt": it["deletionStartedAt"]} if it.get("deletionStartedAt") else {}),
                **({"rewardState": it.get("rewardState", "open")}
                   if it.get("gameType") in ATTEMPT_GAMES else {}),
            }
            for it in items
        ],
    })
