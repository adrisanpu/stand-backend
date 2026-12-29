"""Authenticated owner-only client index and prize history reads."""
import base64
import json
import os
import unicodedata
from decimal import Decimal

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from stand_common import client_index, instagram, rewards as stack_prizes
from stand_common.utils import _get_claims, _resp, log

OWNER_INDEX = "owner-clients"


def _cursor_encode(key):
    if not key:
        return None
    raw = json.dumps(key, separators=(",", ":"), sort_keys=True).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _cursor_decode(value):
    if not value:
        return None
    if not isinstance(value, str) or len(value) > 2048:
        raise ValueError("Invalid cursor.")
    try:
        padded = value + "=" * (-len(value) % 4)
        key = json.loads(base64.urlsafe_b64decode(padded.encode()).decode())
    except (ValueError, UnicodeDecodeError) as exc:
        raise ValueError("Invalid cursor.") from exc
    if (not isinstance(key, dict) or set(key) != {"clientId", "recordKey", "ownerUserId"}
            or not all(isinstance(item, str) for item in key.values())):
        raise ValueError("Invalid cursor.")
    return key


def _page_size(params):
    raw = params.get("limit", "25")
    if not isinstance(raw, str) or not raw.isdigit():
        raise ValueError("Invalid page size.")
    size = int(raw)
    if not 1 <= size <= 100:
        raise ValueError("Invalid page size.")
    return min(size, 25)


def _list(event, dynamo, owner_id, games_table, players_table):
    params = event.get("queryStringParameters") or {}
    if "page" in params or "gameId" in params:
        return _directory(params, dynamo, owner_id, games_table, players_table)
    try:
        limit = _page_size(params)
        cursor = _cursor_decode(params.get("cursor"))
    except ValueError as exc:
        return _resp(400, {"ok": False, "error": str(exc)})
    options = {
        "IndexName": OWNER_INDEX,
        "KeyConditionExpression": Key("ownerUserId").eq(owner_id),
        "Limit": limit,
    }
    if cursor:
        if cursor["ownerUserId"] != owner_id:
            return _resp(400, {"ok": False, "error": "Invalid cursor."})
        options["ExclusiveStartKey"] = cursor
    try:
        page = dynamo.Table(os.environ["CLIENT_INDEX_TABLE"]).query(**options)
    except ClientError as exc:
        log("ClientIndexListFailed", {"error": str(exc), "ownerId": owner_id})
        return _resp(500, {"ok": False, "error": "ClientListFailed"})
    clients = []
    for row in page.get("Items") or []:
        if row.get("recordKey") != client_index.PROFILE_KEY or row.get("ownerUserId") != owner_id:
            continue
        clients.append({
            "id": row["clientId"],
            "name": row.get("name"),
            "email": row["email"],
            "phone": row.get("phone"),
            "participationCount": int(row.get("participationCount", 0)),
        })
    return _resp(200, {
        "ok": True, "clients": clients, "nextCursor": _cursor_encode(page.get("LastEvaluatedKey")),
    })


def _search_text(value):
    return "".join(char for char in unicodedata.normalize("NFKD", value.casefold())
                   if not unicodedata.combining(char))


def _directory(params, dynamo, owner_id, games_table=None, players_table=None):
    raw_page = params.get("page", "1")
    search = params.get("search", "")
    game_id = params.get("gameId", "")
    if (not isinstance(raw_page, str) or not raw_page.isascii() or not raw_page.isdigit()
            or len(raw_page) > 9 or int(raw_page) < 1
            or not isinstance(search, str) or len(search) > 200
            or not isinstance(game_id, str) or len(game_id) > 200 or "#" in game_id):
        return _resp(400, {"ok": False, "error": "Invalid client search or page."})
    requested_page = int(raw_page)
    terms = _search_text(search).split()
    options = {
        "IndexName": OWNER_INDEX,
        "KeyConditionExpression": Key("ownerUserId").eq(owner_id),
        "ProjectionExpression": "clientId, recordKey, ownerUserId, #name, email, phone, participationCount",
        "ExpressionAttributeNames": {"#name": "name"},
    }
    clients = []
    try:
        if game_id:
            game = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
            if not game or game.get("ownerUserId") != owner_id:
                return _resp(404, {"ok": False, "error": "GameNotFound"})
        table = dynamo.Table(os.environ["CLIENT_INDEX_TABLE"])
        while True:
            batch = table.query(**options)
            for row in batch.get("Items") or []:
                if row.get("ownerUserId") != owner_id or row.get("recordKey") != client_index.PROFILE_KEY:
                    continue
                haystack = _search_text(" ".join(row.get(key) or "" for key in ("name", "email", "phone")))
                phone = "".join(char for char in (row.get("phone") or "") if char.isdigit())
                if terms and not all(term in haystack for term in terms):
                    digits = "".join(char for char in search if char.isdigit())
                    if not digits or any(char.isalpha() for char in search) or digits not in phone:
                        continue
                if game_id:
                    references = table.query(
                        KeyConditionExpression=Key("clientId").eq(row["clientId"])
                        & Key("recordKey").begins_with(f"GAME#{game_id}#PLAYER#"),
                        ConsistentRead=True,
                        Limit=1,
                    )
                    if not references.get("Items"):
                        continue
                clients.append({
                    "id": row["clientId"], "name": row.get("name"), "email": row["email"],
                    "phone": row.get("phone"), "participationCount": int(row.get("participationCount", 0)),
                })
            if not batch.get("LastEvaluatedKey"):
                break
            options["ExclusiveStartKey"] = batch["LastEvaluatedKey"]
    except ClientError as exc:
        log("ClientIndexListFailed", {"error": str(exc), "ownerId": owner_id})
        return _resp(500, {"ok": False, "error": "ClientListFailed"})
    clients.sort(key=lambda row: (_search_text(row["name"] or row["email"]), row["id"]))
    total = len(clients)
    page = min(requested_page, max(1, (total + 24) // 25))
    start = (page - 1) * 25
    selected = clients[start:start + 25]
    if games_table is not None and players_table is not None:
        try:
            game_cache = {}
            for client in selected:
                options = {"KeyConditionExpression": Key("clientId").eq(client["id"])
                           & Key("recordKey").begins_with(
                               f"GAME#{game_id}#PLAYER#" if game_id else "GAME#"),
                           "ConsistentRead": True}
                usernames = {}
                conflicts = {}
                missing = False
                missing_conflict = False
                while True:
                    references = table.query(**options)
                    for reference in references.get("Items") or []:
                        ref_game = reference.get("gameId")
                        ref_player = reference.get("playerId")
                        if (not isinstance(ref_game, str) or (game_id and ref_game != game_id)
                                or isinstance(ref_player, bool) or not isinstance(ref_player, (int, Decimal))):
                            return _resp(409, {"ok": False, "error": "ClientHistoryChanged"})
                        if ref_game not in game_cache:
                            game_cache[ref_game] = games_table.get_item(
                                Key={"gameId": ref_game}, ConsistentRead=True,
                            ).get("Item")
                        game = game_cache[ref_game]
                        if not game or game.get("ownerUserId") != owner_id:
                            return _resp(409, {"ok": False, "error": "ClientHistoryChanged"})
                        player = players_table.get_item(
                            Key={"gameId": ref_game, "playerId": int(ref_player)}, ConsistentRead=True,
                        ).get("Item")
                        if (not player or client_index.client_id(
                                os.environ["PLAYER_TOKEN_SECRET"], owner_id, player.get("email")) != client["id"]
                                or not (client_index.has_verified_email(player)
                                        or client_index.has_verified_email_mapping(
                                            dynamo, ref_game, player, os.environ["PLAYER_TOKEN_SECRET"]))):
                            return _resp(409, {"ok": False, "error": "ClientHistoryChanged"})
                        ig = player.get("instagram") if isinstance(player.get("instagram"), dict) else {}
                        if ig.get("igsid"):
                            username = instagram.linked_username(player)
                            if ig.get("followStatus") == "conflict":
                                if username:
                                    conflicts.setdefault(username.casefold(), username)
                                else:
                                    missing_conflict = True
                            elif username:
                                usernames.setdefault(username.casefold(), username)
                            else:
                                missing = True
                    if not references.get("LastEvaluatedKey"):
                        break
                    options["ExclusiveStartKey"] = references["LastEvaluatedKey"]
                client["instagramUsernames"] = sorted(usernames.values(), key=str.casefold)
                client["instagramUsernameUnavailable"] = missing
                client["instagramUsernameConflicts"] = sorted(conflicts.values(), key=str.casefold)
                client["instagramConflictUnavailable"] = missing_conflict
        except ClientError as exc:
            log("ClientIndexListFailed", {"error": str(exc), "ownerId": owner_id})
            return _resp(500, {"ok": False, "error": "ClientListFailed"})
        except (KeyError, TypeError, ValueError, OverflowError):
            return _resp(409, {"ok": False, "error": "ClientHistoryChanged"})
    return _resp(200, {
        "ok": True, "clients": selected,
        "page": page, "total": total, "pageSize": 25,
    })


def _award_view(row, game):
    from stand_common import prize_visuals

    prize = row.get("prize") or {}
    source = prize.get("source")
    state = row.get("state")
    is_stand = source == "stand"
    is_kivly = source == "kivly"
    return {
        "id": row["id"],
        "name": prize.get("name"),
        "imageUrl": stack_prizes.image_url(prize, game),
        **prize_visuals.present(prize, game.get("ownerUserId") or row.get("ownerUserId")),
        "source": source,
        "condition": row.get("condition"),
        "awardedAt": row.get("createdAt"),
        "awardState": state,
        "kivlyAssignmentState": state if is_kivly else None,
        "emailState": row.get("emailState"),
        "deliveryChannel": row.get("deliveryChannel"),
        "collected": is_stand and state == "delivered",
        "collectedAt": row.get("deliveredAt") if is_stand and state == "delivered" else None,
    }


def _detail(dynamo, owner_id, requested_id, games_table, players_table, selected_game_id=""):
    if not client_index.valid_client_id(requested_id):
        return _resp(400, {"ok": False, "error": "Invalid client id."})
    if not isinstance(selected_game_id, str) or len(selected_game_id) > 200 or "#" in selected_game_id:
        return _resp(400, {"ok": False, "error": "Invalid game id."})
    table = dynamo.Table(os.environ["CLIENT_INDEX_TABLE"])
    try:
        selected_game = None
        if selected_game_id:
            selected_game = games_table.get_item(Key={"gameId": selected_game_id}, ConsistentRead=True).get("Item")
            if not selected_game or selected_game.get("ownerUserId") != owner_id:
                return _resp(404, {"ok": False, "error": "GameNotFound"})
        rows, last = [], None
        if selected_game_id:
            profile = table.get_item(
                Key={"clientId": requested_id, "recordKey": client_index.PROFILE_KEY},
                ConsistentRead=True,
            ).get("Item")
            if not profile or profile.get("ownerUserId") != owner_id:
                return _resp(404, {"ok": False, "error": "ClientNotFound"})
            rows.append(profile)
            condition = (Key("clientId").eq(requested_id)
                         & Key("recordKey").begins_with(f"GAME#{selected_game_id}#PLAYER#"))
        else:
            condition = Key("clientId").eq(requested_id)
        options = {"KeyConditionExpression": condition, "ConsistentRead": True}
        while True:
            if last:
                options["ExclusiveStartKey"] = last
            page = table.query(**options)
            rows.extend(page.get("Items") or [])
            last = page.get("LastEvaluatedKey")
            if not last:
                break
        profile = next((row for row in rows
                        if row.get("recordKey") == client_index.PROFILE_KEY), None)
        if not profile or profile.get("ownerUserId") != owner_id:
            return _resp(404, {"ok": False, "error": "ClientNotFound"})
        references = [row for row in rows if row.get("recordKey") != client_index.PROFILE_KEY
                      and (not selected_game_id or row.get("gameId") == selected_game_id)]
        game_ids = sorted({row.get("gameId") for row in references if isinstance(row.get("gameId"), str)})
        games = {}
        for game_id in game_ids:
            game = selected_game if selected_game_id else games_table.get_item(
                Key={"gameId": game_id}, ConsistentRead=True,
            ).get("Item")
            if not game or game.get("ownerUserId") != owner_id:
                return _resp(409, {"ok": False, "error": "ClientHistoryChanged"})
            games[game_id] = game
        participations = []
        for reference in references:
            game_id = reference.get("gameId")
            player_id = reference.get("playerId")
            if (not isinstance(game_id, str) or isinstance(player_id, bool)
                    or not isinstance(player_id, (int, Decimal))):
                return _resp(409, {"ok": False, "error": "ClientHistoryChanged"})
            player = players_table.get_item(
                Key={"gameId": game_id, "playerId": int(player_id)}, ConsistentRead=True,
            ).get("Item")
            if not player:
                return _resp(409, {"ok": False, "error": "ClientHistoryChanged"})
            if (client_index.client_id(
                    os.environ["PLAYER_TOKEN_SECRET"], owner_id, player.get("email")) != requested_id
                    or not (client_index.has_verified_email(player)
                            or client_index.has_verified_email_mapping(
                                dynamo, game_id, player, os.environ["PLAYER_TOKEN_SECRET"],
                            ))):
                return _resp(409, {"ok": False, "error": "ClientHistoryChanged"})
            game = games[game_id]
            awards = [_award_view(row, game) for row in stack_prizes.player_records(dynamo, game_id, player_id)
                      if row["id"].startswith("award_")]
            awards.sort(key=lambda row: row.get("awardedAt") or "", reverse=True)
            participations.append({
                "gameId": game_id,
                "playerId": int(player_id),
                "gameName": game.get("gameName"),
                "gameType": game.get("gameType"),
                "joinedAt": player.get("joinedAt"),
                "name": player.get("username"),
                "phone": player.get("phone"),
                "instagramUsername": instagram.linked_username(player),
                "instagramLinked": bool((player.get("instagram") or {}).get("igsid"))
                if isinstance(player.get("instagram"), dict) else False,
                "instagramConflict": bool((player.get("instagram") or {}).get("followStatus") == "conflict")
                if isinstance(player.get("instagram"), dict) else False,
                "awards": awards,
            })
        participations.sort(key=lambda row: row.get("joinedAt") or "", reverse=True)
    except ClientError as exc:
        log("ClientHistoryReadFailed", {"error": str(exc), "ownerId": owner_id})
        return _resp(500, {"ok": False, "error": "ClientHistoryUnavailable"})
    except (KeyError, TypeError, ValueError, OverflowError) as exc:
        log("ClientHistoryInvalid", {"error": str(exc), "ownerId": owner_id})
        return _resp(500, {"ok": False, "error": "ClientHistoryUnavailable"})
    return _resp(200, {
        "ok": True,
        "client": {
            "id": requested_id,
            "name": profile.get("name"),
            "email": profile.get("email"),
            "phone": profile.get("phone"),
            "participationCount": int(profile.get("participationCount", 0)),
        },
        "participations": participations,
    })


def handle(event, method, dynamo, games_table, players_table):
    owner_id = (_get_claims(event).get("sub") or "").strip()
    if not owner_id:
        return _resp(401, {"ok": False, "error": "Unauthorized"})
    if method != "GET":
        return _resp(405, {"ok": False, "error": "MethodNotAllowed"})
    path_params = event.get("pathParameters") or {}
    requested_id = path_params.get("clientId")
    if requested_id:
        params = event.get("queryStringParameters") or {}
        return _detail(dynamo, owner_id, requested_id, games_table, players_table, params.get("gameId", ""))
    return _list(event, dynamo, owner_id, games_table, players_table)
