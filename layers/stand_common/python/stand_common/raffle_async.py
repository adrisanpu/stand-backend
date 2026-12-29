"""Recoverable Instagram raffle with a bounded reservoir and atomic finalization."""
import os
import random
import time
import uuid

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from stand_common import game_forms, instagram, raffle_notifications, rewards
from stand_common.game_access import ATTEMPT_GAMES
from stand_common.utils import _as_int, _iso_now, _parse_iso, get_game_type_blob

MAX_WINNERS = 96
PAGE_SIZE = 3
CONFIG_FIELDS = (
    "ownerUserId", "gameType", "isActive", "rewardState", "configRevision",
    "instagram", "raffleInstagramEnabledAt", "prizeNotification", "prizeCatalog",
    "rewardProgram", "formConfig", "quizOrder", "type", "raffleWinners",
)


def enabled(game):
    if game.get("raffleInstagramEnabledAt"):
        return True
    notification = game.get("prizeNotification") or {}
    if notification.get("instagram") is True:
        return False
    return os.environ.get("RAFFLE_ASYNC_ENABLED") == "true"


def _requires_follow(game):
    if (game.get("prizeNotification") or {}).get("instagram") is True:
        return True
    program = game.get("rewardProgram")
    rules = program.get("rules") if isinstance(program, dict) else []
    rules = [rule for rule in (rules if isinstance(rules, list) else [])
             if isinstance(rule, dict) and rule.get("condition") == "raffle"]
    return bool(rules and all(rule.get("requireInstagramFollow") is True for rule in rules))


def _snapshot(game):
    return {name: game[name] for name in CONFIG_FIELDS if name in game}


def _snapshot_condition(snapshot):
    names, values, conditions = {}, {}, []
    for index, name in enumerate(CONFIG_FIELDS):
        key = f"#cfg{index}"
        names[key] = name
        if name in snapshot:
            value = f":cfg{index}"
            values[value] = snapshot[name]
            conditions.append(f"{key} = {value}")
        else:
            conditions.append(f"attribute_not_exists({key})")
    return " AND " + " AND ".join(conditions), names, values


def start(dynamo, game, number, only_validated, eligibility_mode=None):
    if not 1 <= number <= MAX_WINNERS:
        raise rewards.PrizeError("InvalidNumberOfWinners", 400)
    instagram_entry = (game.get("prizeNotification") or {}).get("instagram") is True
    follow_required = _requires_follow(game)
    if instagram_entry and not instagram.raffle_enabled(game):
        raise rewards.PrizeError("InstagramVerificationUnavailable", 503)
    if follow_required and not (game.get("instagram") or {}).get("enabled"):
        raise rewards.PrizeError("InstagramVerificationUnavailable", 503)
    if game.get("rewardState", "open") != "open":
        raise rewards.PrizeError("StackClosing", 409)
    if "raffleNotices" in game and not isinstance(game["raffleNotices"], dict):
        raise rewards.PrizeError("RaffleNoticeStateInvalid", 409)
    if eligibility_mode is None:
        eligibility_mode = "validated" if only_validated else "all"
    if eligibility_mode not in ("all", "validated", "quiz") or bool(only_validated) != (eligibility_mode != "all"):
        raise rewards.PrizeError("InvalidRaffleEligibility", 400)
    cutoff = _iso_now()
    result = dynamo.Table(os.environ["GAMEPLAYER_TABLE"]).query(
        KeyConditionExpression=Key("gameId").eq(game["gameId"]),
        ConsistentRead=True, ScanIndexForward=False, Limit=1,
        ProjectionExpression="playerId",
    )
    max_player = max((_as_int(p.get("playerId")) or 0 for p in result.get("Items", [])), default=0)
    identifier = "raffle_draw_" + uuid.uuid4().hex
    snapshot = _snapshot(game)
    task = {
        "gameId": game["gameId"], "id": identifier, "kind": "raffle_draw",
        "ownerUserId": game["ownerUserId"], "work": "raffle_draw", "dueAt": 0,
        "createdAt": cutoff, "maxPlayerId": max_player, "requested": number,
        "onlyValidated": bool(only_validated), "eligibilityMode": eligibility_mode, "snapshot": snapshot,
        "instagramEntry": instagram_entry, "followRequired": follow_required,
        "phase": "scan", "checked": 0, "eligible": 0, "reservoir": [],
    }
    condition, names, values = _snapshot_condition(snapshot)
    names["#draw"] = "raffleDraw"
    names["#state"] = "state"
    values.update({
        ":draw": {"id": identifier, "state": "running", "checked": 0, "eligible": 0, "startedAt": cutoff},
        ":running": "running", ":empty": {},
    })
    condition += " AND (attribute_not_exists(#draw) OR #draw.#state <> :running)"
    rewards.transact(dynamo, [
        rewards.game_update(game, ", #draw = :draw, raffleNotices = if_not_exists(raffleNotices, :empty)",
                            values, names, condition),
        rewards.put(task),
    ])
    rewards.enqueue(task)
    return task


def _eligible_base(game, player, only_validated, eligibility_mode=None):
    pid = _as_int(player.get("playerId"))
    if not pid or pid <= 0 or game_forms.pending(game, player, "raffle"):
        return False
    won = {int(w["playerId"]) for w in (game.get("raffleWinners") or [])
           if isinstance(w, dict) and _as_int(w.get("playerId")) is not None}
    if pid in won:
        return False
    game_type = game["gameType"].upper()
    blob = get_game_type_blob(player, game_type)
    if eligibility_mode == "quiz" and not game_forms.completed(game, player):
        return False
    if game_type in ATTEMPT_GAMES:
        return (blob.get("attempt", {}).get("status") not in ("excluded", "expired")
                and (not only_validated or eligibility_mode == "quiz" or game_forms.finished(game, player)))
    raw = blob.get("raffleEligible")
    if raw is None:
        raw = True
    if (isinstance(raw, str) and raw.strip().lower() in ("0", "false", "no", "n")) or not raw:
        return False
    if not only_validated or eligibility_mode == "quiz":
        return True
    config = get_game_type_blob(game, game_type)
    validation = config.get("requiresValidation", True)
    if isinstance(validation, str):
        validation = validation.strip().lower() in ("1", "true", "yes")
    if validation:
        return bool(player.get("validated"))
    return "formConfig" in game or not game.get("quizOrder") or bool(blob.get("quizCompleted"))


def _enrolled_at_cutoff(game, player, cutoff):
    if not instagram.raffle_enrolled(game, player):
        return False
    activated = _parse_iso(game.get("raffleInstagramEnabledAt"))
    linked = player.get("instagram") or {}
    verified = _parse_iso(linked.get("firstVerifiedAt") or linked.get("verifiedAt"))
    if activated and verified and activated.utcoffset() is not None and verified.utcoffset() is not None and verified <= activated:
        return True
    enrollment = player.get("raffleEnrollment") or {}
    enrolled = _parse_iso(enrollment.get("enrolledAt"))
    started = _parse_iso(cutoff)
    return bool(enrolled and started and enrolled.utcoffset() is not None and started.utcoffset() is not None
                and enrolled <= started)


def _live_follow(dynamo, game, player):
    result = instagram.verify_player_follow(dynamo, game, player, force_live=True)
    status = result.get("status")
    if status == "not_linked":
        return False
    if (status not in ("following", "not_following", "conflict")
            or (status == "following") != (result.get("eligible") is True)):
        raise instagram.InstagramTransientError("InstagramVerificationUnavailable")
    return result.get("eligible") is True


def _checkpoint(dynamo, row, changes):
    if "checked" in changes:
        dynamo.Table(os.environ["GAMES_TABLE"]).update_item(
            Key={"gameId": row["gameId"]},
            UpdateExpression="SET #draw.#checked = :checked, #draw.#eligible = :eligible",
            ConditionExpression="#draw.#id = :id AND #draw.#state = :running",
            ExpressionAttributeNames={"#draw": "raffleDraw", "#checked": "checked", "#eligible": "eligible",
                                      "#id": "id", "#state": "state"},
            ExpressionAttributeValues={":checked": changes["checked"], ":eligible": changes["eligible"],
                                       ":id": row["id"], ":running": "running"},
        )
    rewards.task_checkpoint(dynamo, row, changes=changes, due_at=0)
    rewards.enqueue(row)


def _task_finish(row):
    return {"Update": {
        "TableName": os.environ["REWARD_TASKS_TABLE"],
        "Key": {"gameId": row["gameId"], "id": row["id"]},
        "UpdateExpression": "SET #s = :done REMOVE #work, dueAt, leaseOwner, leaseUntil",
        "ConditionExpression": "leaseOwner = :lease AND #work = :kind",
        "ExpressionAttributeNames": {"#s": "state", "#work": "work"},
        "ExpressionAttributeValues": {":done": "complete", ":lease": row["leaseOwner"], ":kind": "raffle_draw"},
    }}


def _fail(dynamo, row, code):
    game = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item") or {}
    if ((game.get("raffleDraw") or {}).get("id") != row["id"]
            or (game.get("raffleDraw") or {}).get("state") != "running"):
        rewards.task_checkpoint(dynamo, row, changes={"state": "failed", "error": code})
        return
    condition = " AND #draw.#id = :id AND #draw.#state = :running"
    draw = {"id": row["id"], "state": "failed", "error": code,
            "checked": row.get("checked", 0), "eligible": row.get("eligible", 0)}
    finish = _task_finish(row)
    finish["Update"]["ExpressionAttributeValues"][":done"] = "failed"
    rewards.transact(dynamo, [
        rewards.game_update(game, ", #draw = :draw", {
            ":draw": draw, ":id": row["id"], ":running": "running",
        }, {"#draw": "raffleDraw", "#id": "id", "#state": "state"}, condition),
        finish,
    ])


def _player_condition(game_id, player):
    names = {"#enroll": "raffleEnrollment", "#type": "type", "#game": player["gameType"], "#quiz": "quizCompleted",
             "#raffle": "raffleEligible", "#attempt": "attempt", "#status": "status", "#validated": "validated"}
    values, terms = {}, []
    if player.get("followRequired"):
        names.update({"#ig": "instagram", "#account": "igAccountId", "#sid": "igsid",
                      "#follow": "followStatus", "#isfollowing": "isFollowing"})
        values.update({":account": player["igAccountId"], ":sid": player["igsid"],
                       ":following": "following", ":true": True})
        terms.extend(["#ig.#account = :account", "#ig.#sid = :sid", "#ig.#follow = :following",
                      "#ig.#isfollowing = :true"])
    for index, (path, value) in enumerate(player["checks"]):
        if value["exists"]:
            key = f":check{index}"
            values[key] = value["value"]
            terms.append(f"{path} = {key}")
        else:
            terms.append(f"attribute_not_exists({path})")
    operation = {
        "TableName": os.environ["GAMEPLAYER_TABLE"],
        "Key": {"gameId": game_id, "playerId": player["playerId"]},
        "ConditionExpression": " AND ".join(terms),
        "ExpressionAttributeNames": names,
    }
    if values:
        operation["ExpressionAttributeValues"] = values
    return {"ConditionCheck": operation}


def _player_snapshot(game, player, follow_required=True):
    gt = game["gameType"].upper()
    blob = get_game_type_blob(player, gt)
    attempt = blob.get("attempt") if isinstance(blob.get("attempt"), dict) else {}
    linked = player.get("instagram") or {}
    def field(obj, key):
        return {"exists": key in obj, **({"value": obj[key]} if key in obj else {})}
    return {
        "playerId": int(player["playerId"]), "gameType": gt,
        "username": player.get("username") or f"Jugador {player['playerId']}",
        "validationCode": _as_int(player.get("validationCode")),
        "igAccountId": linked.get("igAccountId"), "igsid": linked.get("igsid"),
        "followRequired": follow_required,
        "checks": [
            ("#validated", field(player, "validated")),
            ("#enroll", field(player, "raffleEnrollment")),
            ("#type.#game.#quiz", field(blob, "quizCompleted")),
            ("#type.#game.#raffle", field(blob, "raffleEligible")),
            ("#type.#game.#attempt.#status", field(attempt, "status")),
        ],
    }


def _finalize(dynamo, row, game):
    previous = game.get("raffleWinners") or []
    now = _iso_now()
    winners = [{
        "playerId": p["playerId"], "username": p["username"], "wonAt": now, "noticeRequired": True,
        **({"validationCode": p["validationCode"]} if p.get("validationCode") is not None else {}),
    } for p in row["verified"]]
    grant = None
    if winners and game["gameType"].upper() in ATTEMPT_GAMES and "rewardProgram" in game:
        grant = rewards.job(game, "raffle", [
            {"playerId": winner["playerId"], "rank": len(previous) + i}
            for i, winner in enumerate(winners, 1)
        ])
    notice = raffle_notifications.job(game, winners, grant["id"] if grant else None) if winners else None
    condition, names, values = _snapshot_condition(row["snapshot"])
    names.update({"#draw": "raffleDraw", "#id": "id", "#state": "state"})
    values.update({
        ":id": row["id"], ":running": "running", ":winners": previous + winners, ":now": now,
        ":only": row["onlyValidated"], ":draw": {
            "id": row["id"], "state": "complete", "checked": row["checked"],
            "eligible": row["eligible"], "winners": [w["username"] for w in winners],
            "completedAt": now,
        },
    })
    condition += " AND #draw.#id = :id AND #draw.#state = :running"
    operations = [
        rewards.game_update(game, ", raffleWinners = :winners, raffleLastRunAt = :now, "
                            "raffleOnlyValidated = :only, #draw = :draw", values, names, condition),
        _task_finish(row),
    ]
    if grant:
        operations.append(rewards.put(grant))
    if notice:
        operations.append(rewards.put(notice))
    operations.extend(_player_condition(row["gameId"], player) for player in row["verified"])
    rewards.transact(dynamo, operations)
    if grant:
        rewards.enqueue(grant)
    if notice:
        rewards.enqueue(notice)


def process(dynamo, row):
    game = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item") or {}
    if (_snapshot(game) != row["snapshot"] or (game.get("raffleDraw") or {}).get("id") != row["id"]
            or (game.get("raffleDraw") or {}).get("state") != "running"):
        _fail(dynamo, row, "RaffleConfigurationChanged")
        return
    players = dynamo.Table(os.environ["GAMEPLAYER_TABLE"])
    try:
        if row.get("phase") == "scan":
            reservoir = list(row["reservoir"])
            checked, eligible = int(row["checked"]), int(row["eligible"])
            args = {
                "KeyConditionExpression": Key("gameId").eq(row["gameId"]) & Key("playerId").lte(row["maxPlayerId"]),
                "ConsistentRead": True, "Limit": PAGE_SIZE if row.get("followRequired") else 100,
            }
            if row.get("cursor"):
                args["ExclusiveStartKey"] = row["cursor"]
            page = players.query(**args) if row["maxPlayerId"] else {"Items": []}
            for player in page.get("Items", []):
                checked += 1
                if (not _eligible_base(game, player, row["onlyValidated"], row.get("eligibilityMode"))
                        or row.get("instagramEntry") and not _enrolled_at_cutoff(game, player, row["createdAt"])
                        or row.get("followRequired") and not _live_follow(dynamo, game, player)):
                    continue
                eligible += 1
                pid = int(player["playerId"])
                if len(reservoir) < row["requested"]:
                    reservoir.append(pid)
                else:
                    position = random.SystemRandom().randrange(eligible)
                    if position < row["requested"]:
                        reservoir[position] = pid
            changes = {"checked": checked, "eligible": eligible, "reservoir": reservoir}
            if page.get("LastEvaluatedKey"):
                changes["cursor"] = page["LastEvaluatedKey"]
            else:
                changes.update(phase="recheck", recheckCursor=0, verified=[])
            _checkpoint(dynamo, row, changes)
            return
        verified = list(row.get("verified", []))
        cursor = int(row.get("recheckCursor", 0))
        batch_size = PAGE_SIZE if row.get("followRequired") else 100
        for pid in row["reservoir"][cursor:cursor + batch_size]:
            player = players.get_item(Key={"gameId": row["gameId"], "playerId": pid}, ConsistentRead=True).get("Item") or {}
            identity = (player.get("instagram") or {}).get("igsid")
            account = (player.get("instagram") or {}).get("igAccountId")
            if (not _eligible_base(game, player, row["onlyValidated"], row.get("eligibilityMode"))
                    or row.get("instagramEntry") and not _enrolled_at_cutoff(game, player, row["createdAt"])
                    or row.get("followRequired") and not _live_follow(dynamo, game, player)):
                _fail(dynamo, row, "RaffleCandidateChanged")
                return
            player = players.get_item(Key={"gameId": row["gameId"], "playerId": pid}, ConsistentRead=True).get("Item") or {}
            linked = player.get("instagram") or {}
            if (not _eligible_base(game, player, row["onlyValidated"], row.get("eligibilityMode"))
                    or row.get("instagramEntry") and not _enrolled_at_cutoff(game, player, row["createdAt"])
                    or row.get("followRequired") and (
                        linked.get("igsid") != identity or linked.get("igAccountId") != account
                        or linked.get("followStatus") != "following" or linked.get("isFollowing") is not True)):
                _fail(dynamo, row, "RaffleCandidateChanged")
                return
            verified.append(_player_snapshot(game, player, row.get("followRequired", False)))
            cursor += 1
        if cursor < len(row["reservoir"]):
            _checkpoint(dynamo, row, {"verified": verified, "recheckCursor": cursor})
            return
        _finalize(dynamo, {**row, "verified": verified}, game)
    except instagram.InstagramError:
        _fail(dynamo, row, "InstagramVerificationUnavailable")
    except rewards.PrizeError:
        _fail(dynamo, row, "RaffleChangedOrUnavailable")
