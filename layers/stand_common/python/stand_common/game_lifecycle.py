"""Reversible event closure and archival, backed by the existing prize outbox."""
import hashlib
import json
import os
import time
import uuid

from stand_common import rewards as prizes
from stand_common import leaderboard, prize_inventory, auto_close as stack_auto_close
from stand_common.game_access import ATTEMPT_GAMES
from stand_common.utils import _iso_now, _parse_iso, get_game_type_blob, log


def _uses_shared_prizes(meta):
    return (meta.get("gameType") or "").upper() in ATTEMPT_GAMES


def state(meta):
    if meta.get("lifecycleState"):
        return meta["lifecycleState"]
    if meta.get("rewardState") == "closing":
        return "closing"
    return "active" if meta.get("isActive", True) else "inactive"


def current(dynamo, game_id):
    meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": game_id}, ConsistentRead=True,
    ).get("Item")
    if not meta:
        raise prizes.PrizeError("GameNotFound", 404)
    return meta


def change_active(dynamo, meta, active):
    if meta.get("archivedAt"):
        raise prizes.PrizeError("GameArchived")
    if active:
        if state(meta) == "closing" or pending_calculations(dynamo, meta["gameId"]):
            raise prizes.PrizeError("GameClosing")
        if state(meta) == "active":
            return meta
        expression = ", isActive = :active, lifecycleState = :state, updatedAt = :now"
        values = {":active": True, ":state": "active", ":now": _iso_now()}
        removes = []
        if _uses_shared_prizes(meta):
            expression += ", rewardState = :open"
            values[":open"] = "open"
            if "stackFinishDeadline" in meta:
                removes.append("stackFinishDeadline")
        if "nativeSettledCycle" in meta:
            removes.append("nativeSettledCycle")
        if removes:
            expression += " REMOVE " + ", ".join(removes)
        prizes.transact(dynamo, [prizes.game_update(meta, expression, values)])
    elif meta.get("lifecycleState") == "inactive":
        return meta
    elif state(meta) != "closing":
        cycle = uuid.uuid4().hex
        task = {"gameId": meta["gameId"], "id": "lifecycle_" + cycle,
                "kind": "lifecycle", "cycle": cycle, "work": "lifecycle", "dueAt": 0, "createdAt": _iso_now(),
                "prizeCatalog": meta.get("prizeCatalog") or {}}
        expression = (", isActive = :active, lifecycleState = :state, closeCycle = :cycle, "
                      "updatedAt = :now, closingStartedAt = :now")
        values = {":active": False, ":state": "closing", ":cycle": cycle, ":now": _iso_now()}
        cleanup = []
        if _uses_shared_prizes(meta):
            expression += ", rewardState = :closing"
            values[":closing"] = "closing"
            if "rewardProgram" not in meta:
                program = prizes.upgrade_program(prizes.legacy_program(meta))
                expression += ", rewardProgram = :program, rewardStock = :stock"
                values.update({":program": program, ":stock": prizes.initial_stock(
                    program, prizes.award_records(dynamo, meta["gameId"]))})
            schedule = meta.get("stackAutoClose")
            if schedule:
                if stack_auto_close.starts_closed(meta):
                    deadline = stack_auto_close.finish_deadline(meta)
                    expression += ", stackFinishDeadline = :deadline"
                    values[":deadline"] = deadline
                    task["finishDeadline"] = deadline
                expression += " REMOVE stackAutoClose"
                cleanup.append(stack_auto_close.delete_task(meta["gameId"], schedule))
        prizes.transact(dynamo, [prizes.game_update(meta, expression, values), prizes.put(task), *cleanup])
        prizes.enqueue(task)
    return current(dynamo, meta["gameId"])


def auto_close(dynamo, row):
    meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item") or {}
    schedule = meta.get("stackAutoClose") or {}
    if (schedule.get("id") != row["id"] or not _uses_shared_prizes(meta)
            or state(meta) != "active" or not meta.get("isActive", True)
            or any(meta.get(key) for key in ("archivedAt", "deletionStartedAt", "deletedAt"))):
        prizes.task_table(dynamo).delete_item(Key={"gameId": row["gameId"], "id": row["id"]})
    elif stack_auto_close.starts_closed(meta):
        change_active(dynamo, meta, False)


def pending_calculations(dynamo, game_id):
    return any(row.get("work") in ("grant", "close") for row in prizes.tasks(dynamo, game_id))


def archive(dynamo, meta):
    lifecycle_state = state(meta)
    if lifecycle_state not in ("closing", "inactive") or meta.get("isActive") is not False:
        raise prizes.PrizeError("GameMustBeInactive")
    if meta.get("archivedAt"):
        return
    expression = ", archivedAt = :now, updatedAt = :now, lifecycleState = :inactiveState"
    values = {":now": _iso_now(), ":inactive": False, ":inactiveState": "inactive"}
    extra = " AND isActive = :inactive"
    if lifecycle_state == "closing":
        if meta.get("lifecycleState") == "closing" and meta.get("closeCycle"):
            values.update({":closing": "closing", ":cycle": meta["closeCycle"]})
            extra += " AND lifecycleState = :closing AND closeCycle = :cycle"
        if _uses_shared_prizes(meta):
            expression += ", rewardState = :closed"
            values.update({":closed": "closed", ":stackClosing": "closing"})
            extra += " AND rewardState = :stackClosing"
        elif meta.get("lifecycleState") != "closing" or not meta.get("closeCycle"):
            raise prizes.PrizeError("GameMustBeInactive")
    elif meta.get("lifecycleState"):
        values[":currentState"] = "inactive"
        extra += " AND lifecycleState = :currentState"
    else:
        extra += " AND attribute_not_exists(lifecycleState)"
    prizes.transact(dynamo, [prizes.game_update(meta, expression, values, extra=extra)])


def unarchive(dynamo, meta):
    if meta.get("deletionStartedAt"):
        raise prizes.PrizeError("GameDeletionInProgress")
    if not meta.get("archivedAt") or state(meta) != "inactive" or meta.get("isActive") is not False:
        raise prizes.PrizeError("GameMustBeArchived")
    prizes.transact(dynamo, [prizes.game_update(
        meta, ", updatedAt = :now REMOVE archivedAt", {":now": _iso_now(), ":inactive": False},
        extra=" AND isActive = :inactive AND attribute_exists(archivedAt) AND attribute_not_exists(deletionStartedAt)",
    )])
    return current(dynamo, meta["gameId"])


def finish(dynamo, row):
    meta = current(dynamo, row["gameId"])
    if meta.get("archivedAt") or meta.get("deletionStartedAt") or meta.get("deletedAt"):
        complete(dynamo, row)
        return
    if meta.get("closeCycle") != row["cycle"] or state(meta) != "closing":
        complete(dynamo, row)
        return
    if _uses_shared_prizes(meta):
        expire_pending = False
        if (meta.get("gameType") or "").upper() == "BASKET":
            pending = [p for p in prizes.players(dynamo, meta["gameId"])
                       if get_game_type_blob(p, "BASKET").get("attempt", {}).get("status") == "started"]
            pending_expiries = []
            for player in pending:
                attempt = get_game_type_blob(player, "BASKET").get("attempt") or {}
                expires = _parse_iso(attempt.get("absoluteExpiresAt"))
                if expires is None:
                    started = _parse_iso(attempt.get("startedAt"))
                    if started is not None:
                        from datetime import timedelta
                        expires = started + timedelta(seconds=stack_auto_close.BASKET_ATTEMPT_EXPIRY_SECONDS)
                if expires is not None:
                    pending_expiries.append(expires.timestamp())
            now = time.time()
            if pending_expiries and max(pending_expiries) > now:
                prizes.task_checkpoint(dynamo, row, due_at=int(max(pending_expiries)))
                return
            expire_pending = bool(pending)
        deadline = row.get("finishDeadline")
        prizes.close(
            dynamo, meta, [],
            expire_pending=expire_pending or deadline is not None and time.time() >= deadline,
        )
        meta = current(dynamo, row["gameId"])
        if meta.get("rewardState") != "closed":
            prizes.task_checkpoint(dynamo, row, due_at=int(time.time()) + 30)
            return
    else:
        settle_native(dynamo, {**meta, "prizeCatalog": row.get("prizeCatalog", meta.get("prizeCatalog"))})
        meta = current(dynamo, row["gameId"])
    if meta.get("archivedAt") or meta.get("deletionStartedAt") or meta.get("deletedAt"):
        complete(dynamo, row)
        return
    if pending_calculations(dynamo, row["gameId"]):
        prizes.task_checkpoint(dynamo, row, due_at=int(time.time()) + 30)
        return
    set_expr = ", lifecycleState = :state, updatedAt = :now, settledCycle = :cycle"
    set_values = {":state": "inactive", ":now": _iso_now(), ":cycle": row["cycle"], ":closing": "closing"}
    if not _uses_shared_prizes(meta):
        set_expr += ", nativeSettledCycle = :cycle"
    prizes.transact(dynamo, [prizes.game_update(
        meta, set_expr, set_values,
        extra=" AND closeCycle = :cycle AND lifecycleState = :closing",
    )])
    from stand_common import instagram
    instagram.capture_close_followers(dynamo, meta)
    complete(dynamo, row)


def complete(dynamo, row):
    prizes.task_checkpoint(dynamo, row)


def native_identity(slot, prize):
    return hashlib.sha256(json.dumps(
        [slot, prize["sharedPrizeId"]] if prize.get("sharedPrizeId")
        else [slot, prize["name"], prize.get("imageKey")], sort_keys=True,
    ).encode()).hexdigest()


def native_matches(slot, prize, row):
    previous = row.get("prize") or {}
    if previous.get("id") == native_identity(slot, prize):
        return True
    if row.get("condition") != slot:
        return False
    pid = prize.get("sharedPrizeId")
    return bool(pid) and (
        previous.get("sharedPrizeId") == pid or row.get("inventoryPrizeId") == pid
        or not previous.get("sharedPrizeId") and previous.get("name") == prize.get("name")
        and previous.get("imageKey") == prize.get("imageKey")
    )


def issue_native_award(dynamo, meta, player, slot, _attempt=0):
    """Persist a confirmed legacy prize immediately; closing remains the recovery path."""
    catalog = meta.get("prizeCatalog") or {}
    prize = catalog.get(slot) or {}
    if not prize.get("name") or state(meta) == "closing" or not meta.get("isActive", True):
        return None

    identity = native_identity(slot, prize)
    award_id = "award_" + hashlib.sha256(
        f"{identity}:{int(player['playerId'])}".encode()).hexdigest()
    table = prizes.table(dynamo)
    existing = table.get_item(
        Key={"gameId": meta["gameId"], "id": award_id}, ConsistentRead=True,
    ).get("Item")
    if existing:
        return existing

    records = prizes.player_records(dynamo, meta["gameId"], player["playerId"])
    previous = next((row for row in records if row.get("playerId") == player["playerId"]
                     and row.get("id", "").startswith("award_") and native_matches(slot, prize, row)), None)
    if previous:
        return previous
    available = prize_inventory.capacity(dynamo, meta["ownerUserId"], [{**prize, "id": identity}], meta)
    if available is not None and not available[identity]["remaining"]:
        log("native_prize_not_awarded", {"gameId": meta["gameId"], "slot": slot, "reason": available[identity]["reason"]})
        return None
    limit = prize.get("limit")
    if limit is not None:
        # Historical imports and close-time settlements can predate the live claim counter.
        existing_count = sum(1 for row in prizes.award_records(dynamo, meta["gameId"])
                             if native_matches(slot, prize, row))
        if existing_count >= int(limit):
            return None

    game_type = (meta.get("gameType") or "").upper()
    blob = get_game_type_blob(player, game_type)
    delivered_attr = (
        "validationPrizeDelivered" if slot == "validation"
        else "rankingPrizeDelivered" if slot == "ranking"
        else "prizeDelivered"
    )
    award = {
        "gameId": meta["gameId"], "id": award_id,
        "playerId": int(player["playerId"]), "ruleId": "native_" + slot,
        "condition": slot, "ownerUserId": meta["ownerUserId"], "createdAt": _iso_now(),
        "deliveryChannels": prizes.notification_channels(meta),
        "instagramFollowRequired": prize.get("instagramFollowRequired") is True,
        "prize": {**prize, "id": identity, "source": "stand"},
        "state": "delivered" if blob.get(delivered_attr) else "available",
    }
    if award["state"] == "available" and prizes.notification_channels(meta)["email"]:
        award.update(emailState="pending", work="pending", dueAt=0)
    if prizes.notification_channels(meta).get("instagram"):
        prizes.reserve_for_instagram(award)

    claim_attribute = "nativePrizeClaim_" + identity
    expression = ", #claim = if_not_exists(#claim, :zero) + :one"
    values = {":zero": 0, ":one": 1, ":active": True}
    extra = " AND (attribute_not_exists(isActive) OR isActive = :active)"
    if limit is not None:
        values[":limit"] = int(limit)
        extra += " AND (attribute_not_exists(#claim) OR #claim < :limit)"

    try:
        prizes.transact(dynamo, [
            prizes.game_update(meta, expression, values, {"#claim": claim_attribute}, extra),
            prizes.put(award),
        ])
    except prizes.PrizeError as exc:
        existing = table.get_item(
            Key={"gameId": meta["gameId"], "id": award_id}, ConsistentRead=True,
        ).get("Item")
        if existing:
            return existing
        if _attempt < 2 and exc.code in ("StackPrizeConflict", "InventoryChanged", "EventLimitReached"):
            return issue_native_award(dynamo, current(dynamo, meta["gameId"]), player, slot, _attempt + 1)
        raise
    if award.get("work") == "pending":
        prizes.enqueue(award)
    return award


def settle_native(dynamo, meta):
    """Snapshot only configured rewards and already confirmed results."""
    catalog = meta.get("prizeCatalog") or {}
    if not catalog and meta["gameType"] != "T1MER":
        return
    game_type = meta["gameType"]
    cycle = meta["closeCycle"]
    players = prizes.players(dynamo, meta["gameId"])
    cutoff = meta["closingStartedAt"]
    ranked = leaderboard.freeze(dynamo, meta, players) if game_type == "T1MER" else []
    ranks = {p["playerId"]: p["rank"] for p in ranked}
    raffle_dates = {}
    for winner in meta.get("raffleWinners", []):
        if winner.get("wonAt", "") <= cutoff:
            pid = winner.get("playerId")
            raffle_dates[pid] = min(raffle_dates.get(pid, winner.get("wonAt", "")), winner.get("wonAt", ""))
    for slot, prize in catalog.items():
        if not prize.get("name"):
            continue
        identity = native_identity(slot, prize)
        winners = []
        for player in players:
            blob = get_game_type_blob(player, game_type)
            if slot == "validation" and player.get("validated") and player.get("validatedAt", "") <= cutoff:
                winners.append(player)
            elif slot == "raffle" and (
                player["playerId"] in raffle_dates
                or blob.get("raffleWin") and blob.get("raffleWinAt", "") <= cutoff
            ):
                winners.append(player)
            elif slot == "ranking" and game_type == "T1MER" and ranks.get(player["playerId"], float("inf")) <= prize.get("topX", 3):
                winners.append(player)
        winners.sort(key=lambda p: (
            ranks.get(p["playerId"], 0) if slot == "ranking" else
            p.get("validatedAt", "") if slot == "validation" else
            raffle_dates.get(p["playerId"], get_game_type_blob(p, game_type).get("raffleWinAt", "")),
            int(p["playerId"]),
        ))
        existing = [r for r in prizes.award_records(dynamo, meta["gameId"]) if native_matches(slot, prize, r)]
        awarded = {r["playerId"] for r in existing}
        remaining = max(0, prize["limit"] - len(existing)) if prize.get("limit") is not None else len(winners)
        for player in winners:
            if player["playerId"] in awarded or not remaining:
                continue
            available = prize_inventory.capacity(dynamo, meta["ownerUserId"], [{**prize, "id": identity}], meta)
            if available is not None and not available[identity]["remaining"]:
                log("native_prize_not_awarded", {"gameId": meta["gameId"], "slot": slot, "reason": available[identity]["reason"]})
                break
            meta = current(dynamo, meta["gameId"])
            if (meta.get("archivedAt") or meta.get("deletionStartedAt") or meta.get("deletedAt")
                    or meta.get("closeCycle") != cycle or state(meta) != "closing"):
                return
            blob = get_game_type_blob(player, game_type)
            delivered_attr = "validationPrizeDelivered" if slot == "validation" else "rankingPrizeDelivered" if slot == "ranking" else "prizeDelivered"
            award = {
                "gameId": meta["gameId"], "id": "award_" + hashlib.sha256(
                    f"{identity}:{int(player['playerId'])}".encode()).hexdigest(),
                "playerId": int(player["playerId"]), "ruleId": "native_" + slot,
                "condition": slot, "ownerUserId": meta["ownerUserId"], "createdAt": _iso_now(),
                "deliveryChannels": prizes.notification_channels(meta),
                "instagramFollowRequired": prize.get("instagramFollowRequired") is True,
                "prize": {**prize, "id": identity, "source": "stand"},
                "state": "delivered" if blob.get(delivered_attr) else "available",
            }
            if award["state"] == "available" and prizes.notification_channels(meta)["email"]:
                award.update(emailState="pending", work="pending", dueAt=0)
            if prizes.notification_channels(meta).get("instagram"):
                prizes.reserve_for_instagram(award)
            operations = [prizes.game_update(meta, ""), prizes.put(award)]
            if "type" in player:
                operations.append({"Update": {
                    "TableName": os.environ["GAMEPLAYER_TABLE"],
                    "Key": {"gameId": meta["gameId"], "playerId": player["playerId"]},
                    "UpdateExpression": "SET #t = :snapshot", "ConditionExpression": "#t = :snapshot",
                    "ExpressionAttributeNames": {"#t": "type"},
                    "ExpressionAttributeValues": {":snapshot": player["type"]},
                }})
            prizes.transact(dynamo, operations)
            remaining -= 1
