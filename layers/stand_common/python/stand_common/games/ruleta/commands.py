"""Server-selected, persistent RULETA results with atomic panel-linked native prizes."""
import hashlib
import json
import os
import secrets
from decimal import Decimal

from botocore.exceptions import ClientError
from stand_common import prize_inventory, prize_visuals, rewards as stack_prizes
from stand_common.games.ruleta.rules import game_config, public_config
from stand_common.utils import _iso_now, get_game_type_blob


MAX_SPIN_RETRIES = 6


class RuletaSpinError(Exception):
    def __init__(self, code: str, status: int = 409):
        super().__init__(code)
        self.code = code
        self.status = status


def public_assignment(player, display_name, profile_pic_url=None):
    code = player.get("validationCode")
    assignment = {
        "gameType": "RULETA",
        "playerId": int(player["playerId"]),
        "displayName": display_name,
        "profilePicUrl": profile_pic_url,
        "result": get_game_type_blob(player, "RULETA").get("result"),
    }
    if code is not None:
        assignment["validationCode"] = int(code) if isinstance(code, Decimal) else code
    return assignment


def _shared_catalog_by_id(dynamo, owner_id: str) -> dict:
    if not dynamo or not owner_id:
        return {}
    users_table_name = os.environ.get("USERS_TABLE")
    if not users_table_name:
        return {}
    user = dynamo.Table(users_table_name).get_item(
        Key={"userId": owner_id}, ConsistentRead=True,
    ).get("Item") or {}
    return {
        entry["id"]: entry
        for entry in (user.get("sharedPrizeCatalog") or [])
        if isinstance(entry, dict) and isinstance(entry.get("id"), str)
    }


def _assigned_counts(dynamo, meta: dict, prize_ids: set[str]) -> dict[str, int]:
    if not prize_ids or not dynamo:
        return {pid: 0 for pid in prize_ids}
    owner_id = meta.get("ownerUserId") or ""
    game_id = meta["gameId"]
    if prize_inventory.enabled():
        return {
            pid: int(prize_inventory.event_usage(dynamo, owner_id, pid).get(game_id, {}).get("assigned", 0))
            for pid in prize_ids
        }
    if not os.environ.get("AWARDS_TABLE"):
        return {pid: 0 for pid in prize_ids}
    rows = stack_prizes.award_records(dynamo, game_id)
    counts = {pid: 0 for pid in prize_ids}
    for row in rows:
        if not str(row.get("id", "")).startswith("award_"):
            continue
        if row.get("state") == "voided":
            continue
        pid = (row.get("prize") or {}).get("sharedPrizeId")
        if pid in counts:
            counts[pid] += 1
    return counts


def _reload_meta(dynamo, meta: dict) -> dict:
    if not dynamo or not os.environ.get("GAMES_TABLE"):
        return meta
    item = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": meta["gameId"]}, ConsistentRead=True,
    ).get("Item")
    if not item:
        raise RuletaSpinError("GameNotFound", 404)
    return item


def _existing_result(gp_table, key: dict):
    current = gp_table.get_item(Key=key, ConsistentRead=True).get("Item")
    return get_game_type_blob(current or {}, "RULETA").get("result")


def _build_award_row(meta: dict, player: dict, panel: dict, shared_prize: dict, created_at: str) -> dict:
    award_hash = hashlib.sha256(
        json.dumps(["ruleta", meta["gameId"], int(player["playerId"])]).encode()
    ).hexdigest()
    row = {
        "gameId": meta["gameId"],
        "id": "award_" + award_hash,
        "playerId": int(player["playerId"]),
        "ruleId": f"ruleta_panel_{panel['id']}",
        "condition": "ruleta",
        "prize": {
            "id": f"ruleta_{shared_prize['id']}",
            "source": "stand",
            "name": shared_prize["name"],
            "imageKey": shared_prize.get("imageKey"),
            "sharedPrizeId": shared_prize["id"],
            **prize_visuals.snapshot(shared_prize),
        },
        "createdAt": created_at,
        "ownerUserId": meta["ownerUserId"],
        "deliveryChannels": stack_prizes.notification_channels(meta),
        "instagramFollowRequired": False,
        "state": "available",
    }
    if stack_prizes.notification_channels(meta)["email"]:
        row["emailState"] = "pending"
        row["work"] = "pending"
        row["dueAt"] = 0
    if stack_prizes.notification_channels(meta).get("instagram"):
        stack_prizes.reserve_for_instagram(row)
    return row


def _player_update_operation(table_name: str, key: dict, result: dict, player: dict) -> dict:
    has_type = isinstance(player.get("type"), dict)
    has_blob = has_type and isinstance(player["type"].get("RULETA"), dict)
    if has_blob:
        return {
            "Update": {
                "TableName": table_name,
                "Key": key,
                "UpdateExpression": "SET #type.#game.#result = :result",
                "ConditionExpression": (
                    "attribute_exists(gameId) AND attribute_exists(playerId) "
                    "AND attribute_not_exists(#type.#game.#result)"
                ),
                "ExpressionAttributeNames": {"#type": "type", "#game": "RULETA", "#result": "result"},
                "ExpressionAttributeValues": {":result": result},
            }
        }
    if has_type:
        return {
            "Update": {
                "TableName": table_name,
                "Key": key,
                "UpdateExpression": "SET #type.#game = :blob",
                "ConditionExpression": (
                    "attribute_exists(gameId) AND attribute_exists(playerId) "
                    "AND attribute_not_exists(#type.#game)"
                ),
                "ExpressionAttributeNames": {"#type": "type", "#game": "RULETA"},
                "ExpressionAttributeValues": {":blob": {"result": result}},
            }
        }
    return {
        "Update": {
            "TableName": table_name,
            "Key": key,
            "UpdateExpression": "SET #type = :typeMap",
            "ConditionExpression": (
                "attribute_exists(gameId) AND attribute_exists(playerId) "
                "AND attribute_not_exists(#type)"
            ),
            "ExpressionAttributeNames": {"#type": "type"},
            "ExpressionAttributeValues": {":typeMap": {"RULETA": {"result": result}}},
        }
    }


def spin(meta, player, table, *, dynamo=None):
    """Select and persist a single RULETA spin result, atomically awarding linked prizes."""
    from stand_common import game_forms

    game_forms.require(meta, player, "after_registration")
    previous = get_game_type_blob(player, "RULETA").get("result")
    if previous is not None:
        return previous

    key = {"gameId": player["gameId"], "playerId": int(player["playerId"])}
    current_player = player

    for _attempt in range(MAX_SPIN_RETRIES):
        current_meta = _reload_meta(dynamo, meta) if _attempt > 0 or dynamo is not None else meta
        if not current_meta.get("isActive", True):
            raise RuletaSpinError("GameInactive", 403)
        if (current_meta.get("gameType") or "").upper() != "RULETA":
            raise RuletaSpinError("UnsupportedGameType", 400)

        config = game_config(current_meta)
        segments = [panel for panel in config["panels"] for _ in range(panel["count"])]
        referenced_prizes = {
            panel["sharedPrizeId"] for panel in config["panels"] if panel.get("sharedPrizeId")
        }

        shared_catalog = _shared_catalog_by_id(dynamo, current_meta.get("ownerUserId") or "") if referenced_prizes else {}
        assigned = _assigned_counts(dynamo, current_meta, referenced_prizes) if referenced_prizes else {}
        reservations = config.get("prizeReservations") or {}

        remaining = {}
        for pid in referenced_prizes:
            if pid not in shared_catalog:
                remaining[pid] = 0
                continue
            limit = int(reservations.get(pid, 0))
            remaining[pid] = max(0, limit - assigned.get(pid, 0))

        eligible_indices = [
            idx
            for idx, panel in enumerate(segments)
            if not panel.get("sharedPrizeId") or remaining.get(panel["sharedPrizeId"], 0) > 0
        ]
        if not eligible_indices:
            raise RuletaSpinError("NoPrizesAvailable", 409)

        index = eligible_indices[secrets.randbelow(len(eligible_indices))]
        selected = segments[index]
        now = _iso_now()
        pub_cfg = public_config(config)
        pub_panel = {
            "id": selected["id"],
            "label": selected["label"],
            "color": selected["color"],
            "count": selected["count"],
        }
        result = {
            "panel": pub_panel,
            "index": index,
            "configSnapshot": pub_cfg,
            "spunAt": now,
        }

        shared_prize_id = selected.get("sharedPrizeId")
        if not shared_prize_id:
            try:
                table.update_item(
                    Key=key,
                    UpdateExpression="SET #type.#game.#result = :result",
                    ConditionExpression=(
                        "attribute_exists(gameId) AND attribute_exists(playerId) "
                        "AND attribute_not_exists(#type.#game.#result)"
                    ),
                    ExpressionAttributeNames={"#type": "type", "#game": "RULETA", "#result": "result"},
                    ExpressionAttributeValues={":result": result},
                )
            except ClientError as exc:
                if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                    raise
                winner = _existing_result(table, key)
                if winner is None:
                    raise
                return winner
            return result

        if dynamo is None:
            raise RuletaSpinError("PrizeStorageUnavailable", 500)

        shared_prize = shared_catalog[shared_prize_id]
        award_row = _build_award_row(current_meta, current_player, selected, shared_prize, now)
        player_table_name = getattr(table, "name", None) or os.environ["GAMEPLAYER_TABLE"]
        operations = [
            stack_prizes.game_update(
                current_meta, "", {":active": True}, extra=" AND isActive = :active",
            ),
            _player_update_operation(player_table_name, key, result, current_player),
            stack_prizes.put(award_row),
        ]
        try:
            stack_prizes.transact(dynamo, operations)
        except stack_prizes.PrizeError as exc:
            if exc.code not in ("StackPrizeConflict", "InventoryChanged", "EventLimitReached"):
                raise RuletaSpinError(exc.code, exc.status) from None
            winner = _existing_result(table, key)
            if winner is not None:
                return winner
            # Refresh player item in case its shape changed, then retry selection with updated stock.
            refreshed = table.get_item(Key=key, ConsistentRead=True).get("Item")
            if refreshed:
                current_player = refreshed
            continue

        if award_row.get("work") == "pending":
            stack_prizes.enqueue(award_row)
        return result

    raise RuletaSpinError("RuletaSpinConflict", 409)
