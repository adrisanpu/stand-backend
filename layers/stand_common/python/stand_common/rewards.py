"""Shared attempt prize rules and durable, individually redeemable awards."""
import hashlib
import json
import os
import re
import secrets
import time
import uuid
from copy import deepcopy
from decimal import Decimal
from urllib.parse import urlencode, urlsplit

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import BotoCoreError, ClientError

from stand_common import kivly_registration as registration
from stand_common import prize_inventory, prize_visuals, reward_data, auto_close as stack_auto_close
from stand_common.game_access import ATTEMPT_GAMES
from stand_common.kivly import reward_image_url
from stand_common.prize_models import normalize_model_id
from stand_common.prizes import prize_image_key
from stand_common import leaderboard
from stand_common.games.stack.rules import get_ranking
from stand_common.utils import _iso_now, batch_get, get_game_type_blob, log

CONDITIONS = {"completed", "top_finish", "top_final", "raffle", "score"}
SCORE_OPERATORS = {">", ">=", "=", "<=", "<", "between"}
MAX_SCORE = 9007199254740991
ID = re.compile(r"[a-zA-Z0-9_-]{1,80}", re.ASCII)


class PrizeError(Exception):
    def __init__(self, code, status=409):
        super().__init__(code)
        self.code, self.status = code, status


def table(dynamo):
    return dynamo.Table(os.environ["AWARDS_TABLE"])


def task_table(dynamo):
    return dynamo.Table(os.environ["REWARD_TASKS_TABLE"])


def task_checkpoint(dynamo, row, *, due_at=None, changes=None, remove=(), error=None):
    """Only the current lease owner may advance, reschedule or finish this task."""
    fields = dict(changes or {})
    removed = [*remove, "leaseOwner", "leaseUntil"]
    if due_at is None:
        removed.extend(("work", "dueAt"))
    else:
        fields["dueAt"] = due_at
    if error:
        fields.update(lastError=error, lastErrorStage=row["kind"])
    else:
        removed.extend(("lastError", "lastErrorStage"))
    names = {f"#k{i}": key for i, key in enumerate([*fields, *removed])}
    values = {f":v{i}": value for i, value in enumerate(fields.values())}
    assignments = [f"#k{i} = :v{i}" for i in range(len(fields))]
    update = "SET " + ", ".join(assignments) + " " if assignments else ""
    update += "REMOVE " + ", ".join(list(names)[len(fields):])
    if row.get("leaseOwner"):
        condition = "leaseOwner = :owner"
        values[":owner"] = row["leaseOwner"]
    else:
        condition = "attribute_not_exists(leaseOwner)"
    task_table(dynamo).update_item(
        Key={"gameId": row["gameId"], "id": row["id"]},
        UpdateExpression=update, ConditionExpression=condition, ExpressionAttributeNames=names,
        **({"ExpressionAttributeValues": values} if values else {}),
    )


def legacy_notification_channels(meta):
    """Resolve the historical web/email settings without discarding either channel."""
    raw = (meta or {}).get("prizeNotification")
    raw = raw if isinstance(raw, dict) else {}
    if raw.get("instagram") is True:
        return {"play": False, "email": False, "instagram": True}
    play = raw.get("play", True) is not False
    email = raw.get("email") is True
    return {"play": play or not email, "email": email}


def notification_channels(meta):
    """Resolve the single channel used for future awards."""
    channels = legacy_notification_channels(meta)
    if channels["play"] and channels["email"]:
        return {"play": True, "email": False}
    return channels


def award_notification_channels(meta, award):
    """Keep the channels in effect when an award was created."""
    snapshot = award.get("deliveryChannels")
    if not isinstance(snapshot, dict):
        snapshot = (meta or {}).get("legacyPrizeNotification")
    if isinstance(snapshot, dict):
        return legacy_notification_channels({"prizeNotification": snapshot})
    return legacy_notification_channels(meta)


def validate_notification(value):
    if (not isinstance(value, dict) or set(value) - {"play", "email", "instagram"}
            or type(value.get("play")) is not bool or type(value.get("email")) is not bool
            or ("instagram" in value and type(value["instagram"]) is not bool)):
        raise PrizeError("InvalidPrizeNotification", 400)
    instagram = value.get("instagram", False)
    if sum((value["play"], value["email"], instagram)) != 1:
        raise PrizeError("PrizeNotificationChannelRequired", 400)
    return {"play": value["play"], "email": value["email"], **({"instagram": True} if instagram else {})}


def enqueue(row):
    """Hand a committed outbox row to the delivery worker via async Lambda invoke (no SQS polling cost)."""
    function_name = os.environ.get("REWARD_WORKER_FUNCTION")
    if not function_name:
        log("stack_prize_enqueue_failed", {"gameId": row["gameId"], "code": "MissingQueueConfiguration"})
        return False
    try:
        boto3.client("lambda").invoke(
            FunctionName=function_name,
            InvocationType="Event",
            Payload=json.dumps({"gameId": row["gameId"], "id": row["id"]}).encode(),
        )
    except (BotoCoreError, ClientError) as exc:
        # The committed outbox remains pending for scheduled recovery.
        log("stack_prize_enqueue_failed", {
            "gameId": row["gameId"], "code": type(exc).__name__,
        })
        return False
    return True


def players(dynamo, game_id):
    rows, last = [], None
    while True:
        args = {"KeyConditionExpression": Key("gameId").eq(game_id), "ConsistentRead": True}
        if last:
            args["ExclusiveStartKey"] = last
        page = dynamo.Table(os.environ["GAMEPLAYER_TABLE"]).query(**args)
        rows.extend(page.get("Items", []))
        last = page.get("LastEvaluatedKey")
        if not last:
            return rows


def _query(source, game_id, prefix=None):
    condition = Key("gameId").eq(game_id)
    if prefix:
        condition &= Key("id").begins_with(prefix)
    args = {"KeyConditionExpression": condition, "ConsistentRead": True}
    while True:
        page = source.query(**args)
        yield from page.get("Items", [])
        if not page.get("LastEvaluatedKey"):
            return
        args["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def award_records(dynamo, game_id, *, include_pointers=False):
    return [row for row in _query(table(dynamo), game_id)
            if include_pointers or not row["id"].startswith(reward_data.POINTER_PREFIX)]


def tasks(dynamo, game_id):
    return _query(task_table(dynamo), game_id)


def records(dynamo, game_id):
    """Combined operator history; never use for participant requests."""
    return [*award_records(dynamo, game_id), *tasks(dynamo, game_id)]


def _batch_get(dynamo, name, game_id, identifiers):
    keys = [{"gameId": game_id, "id": identifier} for identifier in sorted(identifiers)]
    return batch_get(dynamo, name, keys, PrizeError("RewardLookupUnavailable", 503))


def player_records(dynamo, game_id, player_id, *, include_grants=False):
    prefix = reward_data.player_prefix(player_id)
    identifiers, grants = set(), set()
    for pointer in _query(table(dynamo), game_id, prefix):
        if pointer["gameId"] != game_id or not pointer["id"].startswith(prefix):
            continue
        identifiers.update(pointer.get("records", ()))
        grants.update(pointer.get("grants", ()))
    # A removed award or a completed grant can leave an obsolete reference.
    rows = [row for row in _batch_get(dynamo, os.environ["AWARDS_TABLE"], game_id, identifiers)
            if row["gameId"] == game_id and row.get("playerId") == player_id
            and (row["id"].startswith("award_") or row.get("kind") == "allocation")]
    if include_grants and grants:
        for task in _batch_get(dynamo, os.environ["REWARD_TASKS_TABLE"], game_id, grants):
            if (task["gameId"] == game_id and task.get("kind") == task.get("work") == "grant"
                    and not task.get("closure")
                    and any(w["playerId"] == player_id for w in task["winners"])):
                rows.append({"id": task["id"], "kind": "grant"})
    return sorted(rows, key=lambda row: row["id"])


def indexed_operations(dynamo, operations):
    names = {os.environ.get("AWARDS_TABLE"), os.environ.get("REWARD_TASKS_TABLE")}
    rows = [op["Put"]["Item"] for op in operations if "Put" in op and op["Put"]["TableName"] in names]
    pointers = [{"Put": {"TableName": os.environ["AWARDS_TABLE"], "Item": pointer}}
                for pointer in reward_data.player_pointers(rows)]
    if len(operations) + len(pointers) <= 100:
        return [*operations, *pointers]
    # A 100-winner draw cannot fit 100 pointers plus the event and task.
    # Stage only inert references; no pending work is visible until the atomic commit.
    grant_links = [op for op in pointers if "grants" in op["Put"]["Item"]]
    for start in range(0, len(grant_links), 100):
        dynamo.meta.client.transact_write_items(TransactItems=grant_links[start:start + 100])
    return [*operations, *(op for op in pointers if "records" in op["Put"]["Item"])]


def transact(dynamo, operations):
    # The resource client applies its Dynamo serializer to native Python values.
    if prize_inventory.enabled():
        awards = [op["Put"]["Item"] for op in operations if "Put" in op
                  and op["Put"]["TableName"] == os.environ["AWARDS_TABLE"]
                  and op["Put"]["Item"].get("id", "").startswith("award_")]
        if awards:
            meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
                Key={"gameId": awards[0]["gameId"]}, ConsistentRead=True,
            ).get("Item")
            if not meta or not meta.get("ownerUserId"):
                raise PrizeError("GameNotFound", 404)
            try:
                operations = [*operations, *prize_inventory.award_operations(dynamo, meta, awards)]
            except prize_inventory.InventoryError as exc:
                raise PrizeError(exc.code, exc.status) from None
    try:
        operations = indexed_operations(dynamo, operations)
        if len(operations) > 100:
            raise PrizeError("InventoryTransactionTooLarge", 400)
        dynamo.meta.client.transact_write_items(TransactItems=operations)
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "TransactionCanceledException":
            raise PrizeError("StackPrizeConflict") from None
        raise


def put(row):
    task = row.get("kind") in reward_data.TASK_KINDS
    return {"Put": {"TableName": os.environ["REWARD_TASKS_TABLE" if task else "AWARDS_TABLE"],
                    "Item": reward_data.task_item(row) if task else row,
                    "ConditionExpression": "attribute_not_exists(id)"}}


def game_update(meta, expression, values=None, names=None, extra=""):
    revision = meta.get("rewardRevision", 0)
    condition = ("attribute_not_exists(rewardRevision)" if revision == 0
                 else "rewardRevision = :revision")
    vals = {":next": revision + 1, **(values or {})}
    if revision != 0:
        vals[":revision"] = revision
    attribute_names = dict(names or {})
    attribute_names["#prizeNotification"] = "prizeNotification"
    if "prizeNotification" in meta:
        condition += " AND #prizeNotification = :prizeNotification"
        vals[":prizeNotification"] = meta["prizeNotification"]
    else:
        condition += " AND attribute_not_exists(#prizeNotification)"
    return {"Update": {
        "TableName": os.environ["GAMES_TABLE"], "Key": {"gameId": meta["gameId"]},
        "UpdateExpression": "SET rewardRevision = :next" + expression,
        "ConditionExpression": "attribute_exists(gameId) AND " + condition + extra,
        "ExpressionAttributeValues": vals,
        "ExpressionAttributeNames": attribute_names,
    }}


def storefront(value):
    if not isinstance(value, str) or len(value) > 300:
        raise PrizeError("InvalidKivlyStorefront", 400)
    try:
        parsed = urlsplit(value.strip())
        host = parsed.hostname or ""
        valid = (parsed.scheme == "https"
                 and re.fullmatch(r"(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+kivly\.store", host)
                 and not any(ord(c) < 32 for c in value)
                 and not parsed.username and not parsed.password and parsed.port in (None, 443)
                 and parsed.path in ("", "/") and not parsed.query and not parsed.fragment)
    except ValueError:
        valid = False
    if not valid:
        raise PrizeError("InvalidKivlyStorefront", 400)
    return "https://" + host


def legacy_program(meta):
    catalog, rules = [], []
    slots = (("ranking", "top_finish"),) if (meta.get("gameType") or "").upper() == "BASKET" else (
        ("ranking", "top_finish"), ("raffle", "raffle"),
    )
    for slot, condition in slots:
        prize = (meta.get("prizeCatalog") or {}).get(slot)
        if not prize or not prize.get("name"):
            continue
        catalog.append({"id": "legacy_" + slot, "source": "stand", "name": prize["name"],
                        "stockTotal": 1000,
                        "imageKey": prize.get("imageKey"), "limit": prize.get("limit"),
                        **prize_visuals.snapshot(prize),
                        **({"sharedPrizeId": prize["sharedPrizeId"]} if prize.get("sharedPrizeId") else {})})
        rule = {"id": "legacy_" + slot, "condition": condition, "mode": "all",
                "allocations": [{"prizeId": "legacy_" + slot, "quantity": 1}]}
        if slot == "ranking":
            rule["topX"] = prize.get("topX", 3)
        rules.append(rule)
    reward = None if (meta.get("gameType") or "").upper() == "BASKET" else meta.get("kivlyReward")
    if reward:
        catalog.append({"id": "legacy_kivly", "source": "kivly", "name": reward["name"],
                        "stockTotal": 1000,
                        "rewardId": reward["id"], "locationId": reward["locationId"]})
        rules.append({"id": "legacy_kivly", "condition": "completed", "mode": "all",
                      "allocations": [{"prizeId": "legacy_kivly", "quantity": 1}]})
    return {"version": 2, "catalog": catalog, "rules": rules, "storefrontUrl": ""}


def upgrade_program(raw):
    if not isinstance(raw, dict):
        raise PrizeError("InvalidStackPrizeProgram", 400)
    if raw.get("deliveryChannel", "wallet") not in ("wallet", "email"):
        raise PrizeError("InvalidStackDeliveryChannel", 400)
    if raw.get("version") == 3:
        return {**deepcopy(raw), "deliveryChannel": "wallet"}
    if raw.get("version") not in (1, 2):
        raise PrizeError("InvalidStackPrizeProgram", 400)
    if not isinstance(raw.get("catalog"), list) or not isinstance(raw.get("rules"), list):
        raise PrizeError("InvalidStackPrizeProgram", 400)
    catalog = []
    for prize in raw.get("catalog", []):
        if not isinstance(prize, dict):
            raise PrizeError("InvalidStackPrize", 400)
        catalog.append({**prize, **({"stockTotal": 1000} if raw["version"] == 1 else {})})
    rules = []
    for rule in raw.get("rules", []):
        if not isinstance(rule, dict):
            raise PrizeError("InvalidStackPrizeRule", 400)
        if raw["version"] == 1:
            if (set(rule) - {"id", "condition", "topX", "prizeIds"}
                    or not isinstance(rule.get("prizeIds"), list)):
                raise PrizeError("InvalidStackPrizeRule", 400)
            allocations = [{"prizeId": pid, "quantity": 1} for pid in rule["prizeIds"]]
            mode = "all"
        else:
            if (set(rule) - {"id", "condition", "topX", "mode", "allocations"}
                    or rule.get("mode") not in ("all", "random_one")
                    or not isinstance(rule.get("allocations"), list)
                    or not 1 <= len(rule["allocations"]) <= 8):
                raise PrizeError("InvalidStackPrizeRule", 400)
            allocations, mode = rule["allocations"], rule["mode"]
            if (any(not isinstance(a, dict) or not isinstance(a.get("prizeId"), str)
                    for a in allocations)
                    or len({a["prizeId"] for a in allocations}) != len(allocations)):
                raise PrizeError("InvalidStackRulePrizes", 400)
        rules.append({
            "id": rule.get("id"), "condition": rule.get("condition"),
            **({"topX": rule["topX"]} if "topX" in rule else {}),
            "groups": ([{"allocations": allocations}] if mode == "all"
                       else [{"allocations": [a]} for a in allocations]),
        })
    return {"version": 3, "catalog": catalog, "rules": rules,
            "storefrontUrl": raw.get("storefrontUrl", ""),
            "deliveryChannel": "wallet"}


def validate_program(raw, meta, conn, rewards, raffles_enabled, shared_catalog=None, assets_table=None):
    game_type = (meta.get("gameType") or "").upper()
    allowed_conditions = ({"score", "top_finish", "top_final"}
                          if game_type == "BASKET" else CONDITIONS)
    if (not isinstance(raw, dict) or set(raw) - {"version", "catalog", "rules", "storefrontUrl", "deliveryChannel"}
            or not {"version", "catalog", "rules", "storefrontUrl"} <= set(raw)):
        raise PrizeError("InvalidStackPrizeProgram", 400)
    if type(raw["version"]) is not int:
        raise PrizeError("InvalidStackPrizeProgram", 400)
    raw = upgrade_program(raw)
    if (raw["version"] != 3
            or not isinstance(raw["storefrontUrl"], str)
            or not isinstance(raw["catalog"], list) or len(raw["catalog"]) > 32):
        raise PrizeError("InvalidStackPrizeCatalog", 400)
    if not isinstance(raw["rules"], list) or len(raw["rules"]) > 8:
        raise PrizeError("InvalidStackPrizeRules", 400)
    result = {"version": 3, "catalog": [], "rules": [],
              "storefrontUrl": storefront(raw["storefrontUrl"]) if raw["storefrontUrl"] else "",
              "deliveryChannel": "wallet"}
    previous = upgrade_program(meta.get("rewardProgram") or legacy_program(meta))
    previous_catalog = {p["id"]: p for p in previous["catalog"]}
    previous_rules = {r["id"]: r for r in previous["rules"]}
    ids = set()
    for prize in raw["catalog"]:
        if (not isinstance(prize, dict) or not isinstance(prize.get("id"), str)
                or not ID.fullmatch(prize["id"]) or prize["id"] in ids):
            raise PrizeError("InvalidStackPrizeId", 400)
        ids.add(prize["id"])
        name = prize.get("name")
        if not isinstance(name, str) or not name.strip() or len(name) > 200 or any(ord(c) < 32 for c in name):
            raise PrizeError("InvalidStackPrizeName", 400)
        value = {"id": prize["id"], "source": prize.get("source"), "name": name.strip()}
        stock_total = prize.get("stockTotal")
        if stock_total is not None and (type(stock_total) is not int or not 0 <= stock_total <= 1000):
            raise PrizeError("InvalidStackPrizeStock", 400)
        value["stockTotal"] = stock_total
        if value["source"] == "stand":
            if set(prize) - {"id", "source", "name", "imageKey", "imageUrl", "limit", "stockTotal", "sharedPrizeId", "modelId"}:
                raise PrizeError("InvalidStackPrize", 400)
            shared_id = prize.get("sharedPrizeId")
            shared = next((entry for entry in shared_catalog or []
                           if isinstance(entry, dict) and entry.get("id") == shared_id), None) if shared_id else None
            if shared_id and not shared:
                raise PrizeError("InvalidStackSharedPrize", 400)
            key = shared.get("imageKey") if shared else prize.get("imageKey")
            if key and not shared and not any(prize_image_key(meta["ownerUserId"], meta["gameId"], slot, key)
                                              for slot in ("ranking", "raffle", "validation")):
                raise PrizeError("InvalidStackPrizeImage", 400)
            if shared:
                value.update(prize_visuals.snapshot(shared))
            else:
                try:
                    model_id = normalize_model_id(prize.get("modelId"))
                except ValueError:
                    raise PrizeError("InvalidStackPrizeModel", 400) from None
                if model_id is not None:
                    value["modelId"] = model_id
            limit = prize.get("limit")
            if limit is not None and (type(limit) is not int or limit < 0):
                raise PrizeError("InvalidStackPrizeLimit", 400)
            value.update(name=shared["name"] if shared else name.strip(),
                         imageKey=key, limit=limit)
            if shared:
                value["sharedPrizeId"] = shared_id
        elif value["source"] == "kivly":
            if game_type == "BASKET":
                raise PrizeError("InvalidStackPrizeSource", 400)
            if set(prize) - {"id", "source", "name", "rewardId", "locationId", "stockTotal", "imageUrl", "imageKey", "modelId"} - prize_visuals.INPUT_FIELDS:
                raise PrizeError("InvalidStackPrize", 400)
            if "imageKey" in prize:
                key = prize["imageKey"]
                if key is not None and not any(
                    prize_image_key(meta["ownerUserId"], meta["gameId"], slot, key)
                    for slot in ("ranking", "raffle", "validation")
                ):
                    raise PrizeError("InvalidStackPrizeImage", 400)
                value["imageKey"] = key
            try:
                model_id = normalize_model_id(prize.get("modelId"))
                value.update(prize_visuals.bind(prize, meta.get("ownerUserId"), assets_table))
            except ValueError:
                raise PrizeError("InvalidStackPrizeModel", 400) from None
            if model_id is not None:
                value["modelId"] = model_id
            if not conn or prize.get("locationId") != conn["locationId"]:
                raise PrizeError("KivlyConnectionChanged")
            selected = next((r for r in rewards if r["id"] == prize.get("rewardId")), None)
            if not selected:
                raise PrizeError("KivlyRewardUnavailable")
            value.update(name=selected["name"], rewardId=selected["id"], locationId=conn["locationId"])
            image = reward_image_url(selected.get("imageUrl"))
            if image:
                value["imageUrl"] = image
        else:
            raise PrizeError("InvalidStackPrizeSource", 400)
        # An award's identity cannot be reused for a different product.
        old = previous_catalog.get(value["id"])
        if old and any(old.get(k) != value.get(k) for k in ("source", "rewardId", "locationId", "sharedPrizeId")):
            raise PrizeError("StackPrizeIdentityChanged", 400)
        result["catalog"].append(value)
    rule_ids = set()
    for rule in raw["rules"]:
        if (not isinstance(rule, dict) or not isinstance(rule.get("id"), str)
                or not ID.fullmatch(rule["id"]) or rule["id"] in rule_ids
                or not isinstance(rule.get("condition"), str) or rule["condition"] not in allowed_conditions
                or set(rule) - {"id", "condition", "topX", "groups", "scoreOperator",
                                "scoreValue", "scoreMaxValue", "requireInstagramFollow", "instagramFollowRequired"}):
            raise PrizeError("InvalidStackPrizeRule", 400)
        if "requireInstagramFollow" in rule and type(rule["requireInstagramFollow"]) is not bool:
            raise PrizeError("InvalidStackPrizeRule", 400)
        if "instagramFollowRequired" in rule and type(rule["instagramFollowRequired"]) is not bool:
            raise PrizeError("InvalidStackPrizeRule", 400)
        rule_ids.add(rule["id"])
        groups = rule.get("groups")
        if not isinstance(groups, list) or not 1 <= len(groups) <= 8:
            raise PrizeError("InvalidStackRulePrizes", 400)
        for group in groups:
            if not isinstance(group, dict) or set(group) != {"allocations"}:
                raise PrizeError("InvalidStackRulePrizes", 400)
            allocations = group["allocations"]
            if (not isinstance(allocations, list) or not 1 <= len(allocations) <= 8
                    or any(not isinstance(a, dict)
                           or set(a) - {"prizeId", "quantity", "deliveryChannel"}
                           or not {"prizeId", "quantity"} <= set(a)
                           or not isinstance(a.get("prizeId"), str) or a["prizeId"] not in ids
                           or type(a.get("quantity")) is not int or not 1 <= a["quantity"] <= 10
                           or ("deliveryChannel" in a and a["deliveryChannel"] not in ("web", "instagram"))
                           for a in allocations)
                    or len({a["prizeId"] for a in allocations}) != len(allocations)):
                raise PrizeError("InvalidStackRulePrizes", 400)
        value = {"id": rule["id"], "condition": rule["condition"], "groups": groups}
        if rule.get("requireInstagramFollow") is True:
            value["requireInstagramFollow"] = True
        if rule.get("instagramFollowRequired") is True:
            value["instagramFollowRequired"] = True
        if rule["condition"].startswith("top_"):
            top = rule.get("topX")
            if type(top) is not int or not 1 <= top <= 100:
                raise PrizeError("InvalidStackPrizeTop", 400)
            value["topX"] = top
        if rule["condition"] == "score":
            operator = rule.get("scoreOperator")
            score_value = rule.get("scoreValue")
            if (not isinstance(operator, str) or operator not in SCORE_OPERATORS
                    or type(score_value) is not int or not 0 <= score_value <= MAX_SCORE):
                raise PrizeError("InvalidStackPrizeScore", 400)
            value.update(scoreOperator=operator, scoreValue=score_value)
            if operator == "between":
                maximum = rule.get("scoreMaxValue")
                if type(maximum) is not int or not score_value <= maximum <= MAX_SCORE:
                    raise PrizeError("InvalidStackPrizeScore", 400)
                value["scoreMaxValue"] = maximum
            elif "scoreMaxValue" in rule:
                raise PrizeError("InvalidStackPrizeScore", 400)
        elif any(key in rule for key in ("scoreOperator", "scoreValue", "scoreMaxValue")):
            raise PrizeError("InvalidStackPrizeRule", 400)
        if rule["condition"] == "raffle" and not raffles_enabled and rule != previous_rules.get(rule["id"]):
            raise PrizeError("RafflePlanRequired", 403)
        old = previous_rules.get(value["id"])
        if old and old != value:
            raise PrizeError("StackRuleIdentityChanged", 400)
        result["rules"].append(value)
    if sum(rule["condition"] == "raffle" for rule in result["rules"]) > 1:
        raise PrizeError("MultipleRaffleRules", 400)
    return result


def _validate_basket_program(program):
    if (any(prize.get("source") != "stand" for prize in program.get("catalog", []))
            or any(rule.get("condition") not in {"score", "top_finish", "top_final"}
                   for rule in program.get("rules", []))):
        raise PrizeError("InvalidBasketPrizeProgram", 400)
    return program


def image_key(prize, meta=None):
    if prize.get("source") == "kivly" and "imageKey" not in prize:
        return None
    key = prize.get("imageKey")
    game_key = key and meta and any(
        prize_image_key(meta["ownerUserId"], meta["gameId"], slot, key)
        for slot in ("ranking", "raffle", "validation")
    )
    shared_key = key and meta and prize.get("sharedPrizeId") and key.startswith(f"prizes/{meta['ownerUserId']}/")
    if prize.get("source") not in ("stand", "kivly") or (key and meta and not (game_key or shared_key)):
        return None
    return key


def image_url(prize, meta=None):
    if prize.get("source") == "kivly" and "imageKey" not in prize:
        return reward_image_url(prize.get("imageUrl"))
    key = image_key(prize, meta)
    return boto3.client("s3").generate_presigned_url(
        "get_object", Params={"Bucket": os.environ["USER_MEDIA_BUCKET"], "Key": key}, ExpiresIn=3600,
    ) if key else None


def program_view(program, meta=None):
    program = upgrade_program(program)
    return {**program, "catalog": [{**prize_visuals.without_visual(p),
                                    **prize_visuals.present(p, (meta or {}).get("ownerUserId")),
                                    **({"imageUrl": image_url(p, meta)}
                                         if p["source"] == "stand" or "imageKey" in p or p.get("imageUrl") else {})}
                                  for p in program["catalog"]]}


def effective_program(dynamo, meta, program=None):
    program = upgrade_program(program or meta.get("rewardProgram") or legacy_program(meta))
    if (meta.get("gameType") or "").upper() == "BASKET":
        _validate_basket_program(program)
        return {**program, "storefrontUrl": ""}
    conn = registration.connection(dynamo, meta["ownerUserId"])
    return {**program, "storefrontUrl": resolved_storefront(program, conn)}


def resolved_storefront(program, conn):
    club = (conn or {}).get("clubSettings") or {}
    value = club["storefrontUrl"] if "storefrontUrl" in club else program.get("storefrontUrl", "")
    return storefront(value) if value != "" else ""


def promotional_rules(meta):
    program = upgrade_program(meta["rewardProgram"])
    catalog = {p["id"]: p for p in program["catalog"]}
    result = []
    for rule in program["rules"]:
        ids = dict.fromkeys(a["prizeId"] for g in rule["groups"] for a in g["allocations"])
        configured = [catalog[pid] for pid in ids if catalog[pid].get("limit") != 0]
        if configured:
            result.append({
                "condition": rule["condition"],
                **({"topX": rule["topX"]} if "topX" in rule else {}),
                **({key: rule[key] for key in ("scoreOperator", "scoreValue", "scoreMaxValue")
                    if key in rule}),
                **({"requireInstagramFollow": True} if rule.get("instagramFollowRequired") is True else {}),
                "names": [p["name"] for p in configured],
                "prizes": [
                    {
                        "id": p["id"],
                        "name": p["name"],
                        "imageUrl": image_url(p, meta),
                        **prize_visuals.present(p, meta.get("ownerUserId")),
                    }
                    for p in configured
                ],
            })
    return result


def eligible_allocations(group, catalog, rank):
    return [a for a in group["allocations"]
            if not (catalog[a["prizeId"]].get("limit") == 0
                    or (catalog[a["prizeId"]].get("limit") is not None
                        and rank is not None and rank > catalog[a["prizeId"]]["limit"]))]


def select_group(rule, catalog, stock, rank):
    groups = [eligible_allocations(g, catalog, rank) for g in rule["groups"]]
    available = [g for g in groups if any(
        stock.get(a["prizeId"], {}).get("remaining", 0) > 0 for a in g)]
    return secrets.choice(available) if len(available) > 1 else available[0] if available else []


def initial_stock(program, existing_awards=()):
    awarded = {}
    for row in existing_awards:
        prize = row.get("prize") or {}
        if row.get("id", "").startswith("award_") and isinstance(prize.get("id"), str):
            awarded[prize["id"]] = awarded.get(prize["id"], 0) + 1
    return {
        p["id"]: {"total": p["stockTotal"],
                  "remaining": prize_inventory.MAX_UNITS if p["stockTotal"] is None else max(0, p["stockTotal"] - awarded.get(p["id"], 0))}
        for p in upgrade_program(program)["catalog"]
    }


def updated_stock(meta, program, existing_awards=()):
    program = upgrade_program(program)
    previous_program = upgrade_program(meta.get("rewardProgram") or legacy_program(meta))
    awarded = {}
    for row in existing_awards:
        prize = row.get("prize") or {}
        if row.get("id", "").startswith("award_") and isinstance(prize.get("id"), str):
            awarded[prize["id"]] = awarded.get(prize["id"], 0) + 1
    current = meta.get("rewardStock") or initial_stock(previous_program, existing_awards)
    result = dict(current)
    for prize in program["catalog"]:
        old = current.get(prize["id"])
        if old:
            consumed = awarded.get(prize["id"], 0) if old["total"] is None else max(0, old["total"] - old["remaining"])
            if prize["stockTotal"] is not None and prize["stockTotal"] < consumed:
                raise PrizeError("StackPrizeStockBelowAwarded", 409)
            remaining = prize_inventory.MAX_UNITS if prize["stockTotal"] is None else prize["stockTotal"] - consumed
        else:
            consumed = awarded.get(prize["id"], 0)
            if prize["stockTotal"] is not None and prize["stockTotal"] < consumed:
                raise PrizeError("StackPrizeStockBelowAwarded", 409)
            remaining = prize_inventory.MAX_UNITS if prize["stockTotal"] is None else prize["stockTotal"] - consumed
        result[prize["id"]] = {"total": prize["stockTotal"], "remaining": remaining}
    return result


def score_matches(rule, score):
    if type(score) not in (int, Decimal) or (
            isinstance(score, Decimal) and not score.is_finite()):
        return False
    operator, value = rule["scoreOperator"], rule["scoreValue"]
    if operator == ">":
        return score > value
    if operator == ">=":
        return score >= value
    if operator == "=":
        return score == value
    if operator == "<=":
        return score <= value
    if operator == "<":
        return score < value
    return value <= score <= rule["scoreMaxValue"]


def award_rows(meta, player, program, conditions, rank=None, score=None):
    program = upgrade_program(program)
    catalog = {p["id"]: p for p in program["catalog"]}
    rows = []
    for rule in program["rules"]:
        if rule["condition"] not in conditions:
            continue
        if rule["condition"] == "score" and not score_matches(rule, score):
            continue
        if rule["condition"].startswith("top_") and (rank is None or rank > rule["topX"]):
            continue
        stock = meta.get("rewardStock") or initial_stock(program)
        selected = select_group(rule, catalog, stock, rank)
        for allocation in selected:
            pid = allocation["prizeId"]
            prize = catalog[pid]
            if prize.get("limit") == 0 or (prize.get("limit") is not None and rank is not None and rank > prize["limit"]):
                continue
            rows.extend(award_units(meta, player, rule, prize, min(
                allocation["quantity"], stock[pid]["remaining"]), allocation=allocation))
    return rows


def reserve_for_instagram(row):
    if row["state"] == "delivered":
        return
    row["instagramDelivery"] = {
        field: row.pop(field) for field in ("state", "emailState", "work", "dueAt") if field in row
    }
    row["state"] = "instagram_required"
    row["emailState"] = "blocked"


def award_units(meta, player, rule, prize, quantity, job_id=None, allocation=None):
    if (meta.get("gameType") or "").upper() == "BASKET" and prize.get("source") != "stand":
        raise PrizeError("InvalidBasketPrizeSource", 400)
    if (type(quantity) not in (int, Decimal)
            or (isinstance(quantity, Decimal) and not quantity.is_finite())
            or quantity != int(quantity) or not 0 <= quantity <= 10):
        raise PrizeError("InvalidStackPrizeQuantity", 400)
    rows = []
    for unit in range(int(quantity)):
        identity = hashlib.sha256(json.dumps([
            job_id or "legacy", int(player["playerId"]), rule["id"], prize["id"], unit,
        ]).encode()).hexdigest()
        row = {"gameId": meta["gameId"], "id": "award_" + identity,
               "playerId": int(player["playerId"]), "ruleId": rule["id"],
               "condition": rule["condition"], "prize": prize, "createdAt": _iso_now(),
               "ownerUserId": meta["ownerUserId"], "deliveryChannels": notification_channels(meta),
               "state": "available" if prize["source"] == "stand" else "queued"}
        row["instagramFollowRequired"] = rule.get("instagramFollowRequired") is True
        if job_id:
            row["grantJobId"] = job_id
        legacy_blob = get_game_type_blob(player, meta.get("gameType", "STACK"))
        if prize["id"] == "legacy_ranking" and legacy_blob.get("rankingPrizeDelivered"):
            row["state"] = "delivered"
        if prize["id"] == "legacy_raffle" and legacy_blob.get("prizeDelivered"):
            row["state"] = "delivered"
        if prize["source"] == "kivly":
            row["deliveryChannel"] = "wallet"
            membership = (player.get("kivly") or {}).get("membership") or {}
            if membership.get("locationId") != prize["locationId"] or not membership.get("customerId"):
                row["state"] = "connection_required"
                row["emailState"] = "blocked"
            else:
                row["customerId"] = membership["customerId"]
                row["work"] = "pending"
                row["dueAt"] = 0
        elif prize["source"] == "stand" and row["state"] == "available" and notification_channels(meta)["email"]:
            row["emailState"] = "pending"
            row["work"] = "pending"
            row["dueAt"] = 0
        if notification_channels(meta).get("instagram") or rule.get("instagramFollowRequired") is True:
            reserve_for_instagram(row)
        rows.append(row)
    return rows


def allocation_id(job_id, player_id, rule_id):
    digest = hashlib.sha256(json.dumps([job_id, int(player_id), rule_id]).encode()).hexdigest()
    return "allocation_" + digest


def legacy_reward_reservations(dynamo, meta, player, units):
    operations = []
    if "prizeProgram" in get_game_type_blob(player, meta.get("gameType", "STACK")).get("attempt", {}):
        return operations
    for row in units:
        if row["prize"]["id"] != "legacy_kivly":
            continue
        name = os.environ.get("KIVLY_REGISTRATION_TABLE")
        if not name:
            raise PrizeError("KivlyRegistrationUnavailable", 503)
        key = {"id": f"reward:{meta['gameId']}:{player['playerId']}"}
        previous = dynamo.Table(name).get_item(Key=key, ConsistentRead=True).get("Item")
        if previous:
            row["state"] = "confirmed" if (
                previous.get("state") == "confirmed"
                and previous.get("rewardId") == row["prize"]["rewardId"]
                and previous.get("locationId") == row["prize"]["locationId"]
                and previous.get("customerId") == row.get("customerId")
            ) else "reconciliation_required"
            row.pop("work", None)
            row.pop("dueAt", None)
        elif not prize_inventory.enabled():
            reservation = {**key, "state": "pending", "name": row["prize"]["name"],
                           "rewardId": row["prize"]["rewardId"], "locationId": row["prize"]["locationId"],
                           "customerId": row.get("customerId"), "createdAt": _iso_now()}
            operations.append({"Put": {"TableName": name, "Item": reservation,
                                      "ConditionExpression": "attribute_not_exists(id)"}})
    return operations


def allocate_rule(dynamo, meta, player, program, rule, job_id, rank=None, existing_records=None, score=None, _attempt=0):
    program = upgrade_program(program)
    if (meta.get("gameType") or "").upper() == "BASKET":
        _validate_basket_program(program)
    rule = next(r for r in program["rules"] if r["id"] == rule["id"])
    if rule["condition"] == "score" and not score_matches(rule, score):
        return
    if rule["condition"].startswith("top_") and (rank is None or rank > rule["topX"]):
        return
    key = {"gameId": meta["gameId"], "id": allocation_id(job_id, player["playerId"], rule["id"])}
    prize_table = table(dynamo)
    if prize_table.get_item(Key=key, ConsistentRead=True).get("Item"):
        return
    catalog = {p["id"]: p for p in program["catalog"]}
    current_meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": meta["gameId"]}, ConsistentRead=True,
    ).get("Item")
    if not current_meta:
        raise PrizeError("GameNotFound", 404)
    if any(current_meta.get(key) for key in ("archivedAt", "deletionStartedAt", "deletedAt")):
        return
    existing_records = player_records(dynamo, meta["gameId"], player["playerId"])
    stock = current_meta.get("rewardStock") or initial_stock(program, award_records(dynamo, meta["gameId"]))
    local_stock = stock
    global_stock = prize_inventory.capacity(dynamo, meta["ownerUserId"], program["catalog"], current_meta)
    if global_stock is not None:
        stock = {pid: {**value, "remaining": min(value["remaining"], global_stock.get(pid, {}).get("remaining", 0))}
                 for pid, value in stock.items()}
    catalog = {p["id"]: p for p in program["catalog"]}
    prize_ids = {a["prizeId"] for g in rule["groups"] for a in g["allocations"]}
    already_awarded = [
        row for row in existing_records
        if row.get("id", "").startswith("award_")
        and int(row.get("playerId", -1)) == int(player["playerId"])
        and (row.get("prize") or {}).get("id") in prize_ids
    ]
    if already_awarded and (
        any(row.get("ruleId") == rule["id"] for row in already_awarded)
        or prize_ids.issubset({row["prize"]["id"] for row in already_awarded})
    ):
        grouped = {}
        for row in already_awarded:
            prize_id = row["prize"]["id"]
            grouped[prize_id] = grouped.get(prize_id, 0) + 1
        ledger = {"gameId": meta["gameId"], "id": key["id"], "kind": "allocation",
                  "playerId": int(player["playerId"]), "ruleId": rule["id"],
                  "requested": [a for g in rule["groups"] for a in g["allocations"]], "awarded": [
                      {"prizeId": pid, "quantity": quantity, "name": catalog[pid]["name"]}
                      for pid, quantity in grouped.items()
                  ], "state": "allocated", "createdAt": _iso_now()}
        transact(dynamo, [
            game_update(current_meta, ", rewardStock = :stock", {":stock": local_stock}),
            put(ledger),
        ])
        return
    rank_eligible = any(eligible_allocations(g, catalog, rank) for g in rule["groups"])
    selection_stock = dict(stock)
    for row in already_awarded:
        pid = row["prize"]["id"]
        selection_stock[pid] = {**stock.get(pid, {}), "remaining": sum(
            allocation["quantity"] for group in rule["groups"] for allocation in group["allocations"]
            if allocation["prizeId"] == pid
        )}
    selected = select_group(rule, catalog, selection_stock, rank)
    considered = {a["prizeId"] for a in selected} if selected else prize_ids
    inventory_reasons = {
        pid: "EventLimitReached" if local_stock[pid]["remaining"] <= 0 else global_stock[pid]["reason"]
        for pid in considered if local_stock[pid]["remaining"] <= 0
        or global_stock is not None and global_stock[pid]["reason"]
    } if rank_eligible else {}
    new_stock = dict(local_stock)
    units = []
    requested = []
    global_remaining = {}
    if global_stock is not None:
        global_remaining = {entry["prizeId"]: entry["remaining"] for entry in global_stock.values()}
    for allocation in selected:
        pid = allocation["prizeId"]
        if any(row["prize"]["id"] == pid for row in already_awarded):
            continue
        prize = catalog[pid]
        requested.append({"prizeId": pid, "quantity": allocation["quantity"]})
        available = stock.get(pid, {}).get("remaining", prize["stockTotal"])
        global_pid = global_stock[pid]["prizeId"] if global_stock is not None else None
        if global_stock is not None:
            available = min(available, global_remaining.get(global_pid, 0))
        quantity = min(allocation["quantity"], max(0, available))
        if quantity < allocation["quantity"]:
            inventory_reasons[pid] = ("EventLimitReached"
                if local_stock[pid]["remaining"] < allocation["quantity"]
                else global_stock[pid]["reason"] or "EventLimitReached")
        if quantity == 0:
            continue
        if global_stock is not None:
            global_remaining[global_pid] -= quantity
        new_stock[pid] = {"total": local_stock.get(pid, {}).get("total", prize["stockTotal"]),
                          "remaining": local_stock[pid]["remaining"] - quantity}
        units.extend(award_units(current_meta, player, rule, prize, quantity, job_id, allocation))
    grouped = {}
    for row in units:
        pid = row["prize"]["id"]
        grouped[pid] = grouped.get(pid, 0) + 1
    reservations = legacy_reward_reservations(dynamo, meta, player, units)
    ledger = {"gameId": meta["gameId"], "id": key["id"], "kind": "allocation",
              "playerId": int(player["playerId"]), "ruleId": rule["id"],
              "requested": requested, "awarded": [
                  {"prizeId": pid, "quantity": quantity, "name": catalog[pid]["name"]}
                  for pid, quantity in grouped.items()
              ], "state": "allocated" if units else "out_of_stock" if rank_eligible else "not_eligible",
              "inventoryReasons": inventory_reasons,
              "createdAt": _iso_now()}
    # One rule can create at most 8 * 10 unit rows, leaving room below DynamoDB's
    # 100-operation transaction limit for the stock reservation and ledger.
    operations = [
        game_update(current_meta, ", rewardStock = :stock", {":stock": new_stock}),
        put(ledger), *[put(row) for row in units], *reservations,
    ]
    if any(row["prize"]["id"] in {"legacy_ranking", "legacy_raffle"} for row in units):
        operations.append({"Update": {
            "TableName": os.environ["GAMEPLAYER_TABLE"],
            "Key": {"gameId": meta["gameId"], "playerId": player["playerId"]},
            "UpdateExpression": "SET #t = :snapshot", "ConditionExpression": "#t = :snapshot",
            "ExpressionAttributeNames": {"#t": "type"},
            "ExpressionAttributeValues": {":snapshot": player.get("type", {})},
        }})
    try:
        transact(dynamo, operations)
    except PrizeError as exc:
        if _attempt < 2 and exc.code in ("StackPrizeConflict", "InventoryChanged", "EventLimitReached"):
            return allocate_rule(dynamo, meta, player, program, rule, job_id, rank, score=score, _attempt=_attempt + 1)
        raise
    for row in units:
        if row.get("work") == "pending":
            enqueue(row)


def start(dynamo, meta, player, attempt, *, game_type="STACK"):
    if meta.get("rewardState", "open") != "open" or stack_auto_close.starts_closed(meta):
        raise PrizeError("StackClosing")
    if game_type not in ATTEMPT_GAMES or game_type != (meta.get("gameType") or "").upper():
        raise PrizeError("UnsupportedGameType", 400)
    if "rewardProgram" in meta:
        program = upgrade_program(meta["rewardProgram"])
        if game_type == "BASKET":
            _validate_basket_program(program)
        attempt = {**attempt, "prizeProgram": program}
    op = {"Update": {"TableName": os.environ["GAMEPLAYER_TABLE"],
        "Key": {"gameId": meta["gameId"], "playerId": player["playerId"]},
        "UpdateExpression": "SET #t.#g.#a = :attempt",
        "ConditionExpression": "attribute_exists(playerId) AND attribute_not_exists(#t.#g.#a)",
        "ExpressionAttributeNames": {"#t": "type", "#g": game_type, "#a": "attempt"},
        "ExpressionAttributeValues": {":attempt": attempt}}}
    transact(dynamo, [game_update(meta, "", {":active": True},
                                  extra=" AND isActive = :active"), op])


def finish(dynamo, meta, player, final_attempt, score, *, game_type="STACK"):
    if meta.get("rewardState") == "closed":
        raise PrizeError("StackClosed")
    if game_type not in ATTEMPT_GAMES or game_type != (meta.get("gameType") or "").upper():
        raise PrizeError("UnsupportedGameType", 400)
    gp = dynamo.Table(os.environ["GAMEPLAYER_TABLE"])
    index = leaderboard.score_values(game_type, meta["gameId"], player["playerId"], score, attempt=final_attempt)
    snapshot = final_attempt.get("prizeProgram")
    program = upgrade_program(snapshot) if snapshot is not None else None
    if game_type == "BASKET" and program is not None:
        _validate_basket_program(program)
    rank = None
    if program and any(rule["condition"] == "top_finish" for rule in program["rules"]):
        rank = leaderboard.rank_at_finish(gp, meta["gameId"], game_type, player["playerId"], index[":leaderboardKey"])
    values = {**index, ":attempt": final_attempt, ":score": score,
              ":now": final_attempt["finishedAt"], ":started": "started",
              ":id": final_attempt["attemptId"]}
    if rank is not None:
        values[":rank"] = rank
    op = {"Update": {"TableName": os.environ["GAMEPLAYER_TABLE"],
        "Key": {"gameId": meta["gameId"], "playerId": player["playerId"]},
        "UpdateExpression": ("SET #t.#g.#a = :attempt, #t.#g.score = :score, #t.#g.scoreUpdatedAt = :now"
                             + (", #t.#g.rankAtFinish = :rank" if rank is not None else "")
                             + leaderboard.INDEX_UPDATE),
        "ConditionExpression": "#t.#g.#a.#s = :started AND #t.#g.#a.attemptId = :id AND attribute_not_exists(#t.#g.score)",
        "ExpressionAttributeNames": {"#t": "type", "#g": game_type, "#a": "attempt", "#s": "status"},
        "ExpressionAttributeValues": values}}
    operations = [game_update(meta, ""), op]
    task = None
    if program and any(rule["condition"] in {"completed", "top_finish", "score"} for rule in program["rules"]):
        task = job(meta, "finish", [{"playerId": int(player["playerId"]), "rank": rank, "score": score}])
        task["id"] = "job_" + hashlib.sha256(json.dumps([
            meta["gameId"], int(player["playerId"]), final_attempt["attemptId"],
        ]).encode()).hexdigest()
        task["program"] = program
        operations.append(put(task))
    deadline = stack_auto_close.finish_deadline(meta)
    if deadline is not None and time.time() >= deadline:
        raise PrizeError("StackClosed")
    transact(dynamo, operations)
    if task:
        enqueue(task)
    if rank is None:
        return leaderboard.position(meta["gameId"], game_type, gp, player["playerId"], meta=meta)["rank"]
    return rank


def job(meta, condition, winner_ids):
    program = upgrade_program(meta.get("rewardProgram") or legacy_program(meta))
    if (meta.get("gameType") or "").upper() == "BASKET":
        _validate_basket_program(program)
    return {"gameId": meta["gameId"], "id": "job_" + uuid.uuid4().hex, "kind": "grant",
            "program": program, "condition": condition,
            "winners": winner_ids, "ownerUserId": meta["ownerUserId"], "work": "grant", "dueAt": 0,
            "createdAt": _iso_now()}


def close(dynamo, meta, excluded, *, expire_pending=False):
    if meta.get("rewardState") == "closed":
        return
    if meta.get("rewardState", "open") == "open":
        from stand_common import game_lifecycle
        game_lifecycle.change_active(dynamo, meta, False)
        raise PrizeError("StackClosingStarted")
    cycle = meta.get("closeCycle")
    all_players = players(dynamo, meta["gameId"])
    game_type = (meta.get("gameType") or "STACK").upper()
    pending = [p for p in all_players
               if get_game_type_blob(p, game_type).get("attempt", {}).get("status") == "started"]
    pending_ids = {int(p["playerId"]) for p in pending}
    if expire_pending:
        excluded = pending_ids
    if set(excluded) - pending_ids:
        raise PrizeError("StackPendingChanged")
    for player in pending:
        if int(player["playerId"]) not in excluded:
            continue
        expired_status = "expired" if game_type == "BASKET" else "excluded"
        op = {"Update": {"TableName": os.environ["GAMEPLAYER_TABLE"],
            "Key": {"gameId": meta["gameId"], "playerId": player["playerId"]},
            "UpdateExpression": "SET #t.#g.#a.#s = :excluded",
            "ConditionExpression": "#t.#g.#a.#s = :started",
            "ExpressionAttributeNames": {"#t": "type", "#g": game_type, "#a": "attempt", "#s": "status"},
            "ExpressionAttributeValues": {":excluded": expired_status, ":started": "started"}}}
        transact(dynamo, [game_update(meta, ""), op])
        meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
            Key={"gameId": meta["gameId"]}, ConsistentRead=True)["Item"]
        if meta.get("rewardState") != "closing" or meta.get("closeCycle") != cycle:
            return
    if pending_ids - set(excluded):
        return
    ranking = leaderboard.freeze(dynamo, meta, all_players)
    chunks = [ranking[index:index + 100] for index in range(0, len(ranking), 100)] or [[]]
    for index, chunk in enumerate(chunks):
        task = job(meta, "top_final", [{"playerId": r["playerId"], "rank": r["rank"], "score": r["score"]}
                                     for r in chunk])
        task["id"] = "job_" + hashlib.sha256(json.dumps([
            meta["gameId"], meta.get("closeCycle", "legacy"), "closure", index,
        ]).encode()).hexdigest()
        task["closure"] = True
        if not task_table(dynamo).get_item(
            Key={"gameId": meta["gameId"], "id": task["id"]}, ConsistentRead=True,
        ).get("Item"):
            transact(dynamo, [game_update(meta, ""), put(task)])
            enqueue(task)
        meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
            Key={"gameId": meta["gameId"]}, ConsistentRead=True)["Item"]
        if meta.get("rewardState") != "closing" or meta.get("closeCycle") != cycle:
            return
    transact(dynamo, [game_update(meta, ", rewardState = :closed, stackClosedAt = :now, isActive = :inactive",
                                  {":closed": "closed", ":now": _iso_now(), ":inactive": False, ":closing": "closing"},
                                  extra=" AND rewardState = :closing")])
    from stand_common import instagram
    instagram.capture_close_followers(dynamo, meta)


def delivery_channel(player):
    return "wallet"


def email_delivery_state(award):
    if (award.get("deliveryChannel", "wallet") == "email"
            and award.get("state") != "confirmed"):
        return "blocked"
    return award.get("emailState")


def wallet_link(dynamo, meta, player):
    from stand_common import game_forms
    if (meta.get("gameType") or "").upper() == "BASKET":
        return None
    if game_forms.pending(meta, player, "prize"):
        return None
    membership = (player.get("kivly") or {}).get("membership") or {}
    conn = registration.connection(dynamo, meta["ownerUserId"])
    if not conn or membership.get("locationId") != conn["locationId"] or not membership.get("customerId"):
        return None
    origin = resolved_storefront(meta.get("rewardProgram") or legacy_program(meta), conn)
    if not origin:
        return None
    return origin + "/add-to-wallet?" + urlencode({
        "customer_id": membership["customerId"], "location_id": conn["locationId"],
    })


def award_uses_instagram_dm(meta, row):
    from stand_common import instagram
    channels = row.get("deliveryChannels")
    if isinstance(channels, dict):
        return channels.get("instagram") is True
    return instagram.dm_enabled(meta) and row["prize"]["source"] == "stand"


def award_available_on_web(meta, row):
    channels = award_notification_channels(meta, row)
    if channels["play"]:
        return True
    state = row.get("instagramDmState")
    return state in ("failed", "uncertain") or (bool(state) and not channels.get("instagram"))


def release_instagram_awards(dynamo, meta, player, *, dm_job=None, technical_failure=False,
                             follow_required=None):
    """Release reserved awards, verifying following only when required."""
    from stand_common import instagram
    if follow_required is None and not technical_failure:
        optional = release_instagram_awards(dynamo, meta, player, dm_job=dm_job, follow_required=False)
        required = release_instagram_awards(dynamo, meta, player, dm_job=dm_job, follow_required=True)
        return required or optional
    if any(meta.get(key) for key in ("archivedAt", "deletionStartedAt", "deletedAt")):
        raise PrizeError("GameNotFound", 404)
    if technical_failure and dm_job is None:
        raise PrizeError("InstagramFallbackRequiresJob", 400)
    pending = [row for row in player_records(dynamo, meta["gameId"], player["playerId"])
               if row.get("id", "").startswith("award_") and row.get("playerId") == player["playerId"]
               and row.get("state") == "instagram_required"
               and award_uses_instagram_dm(meta, row) == (dm_job is not None)
               and (dm_job is None or row["id"] in dm_job["awardIds"])
               and (follow_required is None or (row.get("instagramFollowRequired", True) is True) == follow_required)]
    if not pending:
        return None
    needs_check = any(row.get("instagramFollowRequired", True) is True for row in pending)
    check = ({"eligible": True, "status": "dm_failed" if technical_failure else "not_required"}
             if technical_failure or not needs_check
             else instagram.verify_player_follow(dynamo, meta, player, force_live=True))
    if not check["eligible"]:
        return check
    for row in pending:
        resume = dict(row["instagramDelivery"])
        if dm_job:
            resume.update(instagramDmState="failed" if technical_failure else "pending",
                          instagramDmJob=dm_job["id"])
        names = {f"#f{i}": field for i, field in enumerate(resume)}
        values = {f":v{i}": value for i, value in enumerate(resume.values())}
        assignments = [f"#f{i} = :v{i}" for i in range(len(resume))]
        names.update({"#state": "state", "#resume": "instagramDelivery", "#email": "emailState"})
        values[":pending"] = "instagram_required"
        remove = "#resume" + (", #email" if "emailState" not in resume else "")
        try:
            prize_inventory.update_delivery(dynamo, row, resume["state"], {
                "Key": {"gameId": row["gameId"], "id": row["id"]},
                "UpdateExpression": f"SET {', '.join(assignments)} REMOVE {remove}",
                "ConditionExpression": "#state = :pending",
                "ExpressionAttributeNames": {k: v for k, v in names.items()
                                             if k != "#email" or "emailState" not in resume},
                "ExpressionAttributeValues": values,
            })
        except (ClientError, PrizeError) as exc:
            if isinstance(exc, ClientError):
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
            elif exc.code != "InventoryChanged":
                raise
            current = table(dynamo).get_item(
                Key={"gameId": row["gameId"], "id": row["id"]}, ConsistentRead=True,
            ).get("Item")
            if not current or current.get("state") == "instagram_required":
                raise
            continue
        if resume.get("work") == "pending":
            enqueue({**row, **resume})
    return check


def public_awards(dynamo, meta, player, issue_token):
    from stand_common import instagram
    awards = []
    rows = player_records(dynamo, meta["gameId"], player["playerId"], include_grants=True)
    reasons = {}
    for row in sorted(rows, key=lambda r: r.get("createdAt", "")):
        if row.get("kind") == "allocation" and row.get("playerId") == player["playerId"]:
            reasons.update(row.get("inventoryReasons") or {})
    for row in rows:
        if not row["id"].startswith("award_") or row["playerId"] != player["playerId"]:
            continue
        prize = row["prize"]
        channels = award_notification_channels(meta, row)
        awards.append({"id": row["id"], "source": prize["source"], "name": prize["name"],
                       "imageUrl": image_url(prize, meta),
                       **prize_visuals.present(prize, meta.get("ownerUserId")),
                       "condition": row["condition"], "state": row["state"],
                       "instagramFollowRequired": row.get("instagramFollowRequired", True) is True,
                       **({"instagramDmState": row["instagramDmState"]} if row.get("instagramDmState") else {}),
                       "deliveryChannels": channels,
                       "deliveryChannel": "wallet",
                       "emailState": email_delivery_state(row), "emailError": row.get("emailError"),
                       "token": issue_token(row["id"]) if prize["source"] == "stand" and row["state"] == "available"
                       and award_available_on_web(meta, row) else None})
    channel = "wallet"
    closing = meta.get("lifecycleState") == "closing"
    program = meta.get("rewardProgram") or legacy_program(meta)
    if (meta.get("gameType") or "").upper() == "BASKET":
        _validate_basket_program(upgrade_program(program))
    pending = any(row.get("kind") == "grant" for row in rows) or any(a["state"] == "queued" for a in awards)
    dm = any(row.get("state") == "instagram_required" and award_uses_instagram_dm(meta, row) for row in rows
             if row.get("id", "").startswith("award_") and row.get("playerId") == player["playerId"])
    kivly_awards = [row for row in rows if row.get("id", "").startswith("award_")
                    and row.get("playerId") == player["playerId"] and (row.get("prize") or {}).get("source") == "kivly"]
    hide_wallet = bool(kivly_awards) and not any(
        row.get("state") == "confirmed" and award_available_on_web(meta, row) for row in kivly_awards
    ) and any(not award_notification_channels(meta, row)["play"] for row in kivly_awards)
    return {"awards": awards, "walletUrl": None if hide_wallet else wallet_link(dynamo, meta, player), "deliveryChannel": channel,
            **({"instagramDm": True, "instagramStatus": (player.get("instagram") or {}).get("followStatus")}
               if dm else {}),
            "instagramUsername": (meta.get("instagram") or {}).get("username"),
            "inventoryReasons": reasons, "pending": pending,
            "walletExpected": False if hide_wallet or (meta.get("gameType") or "").upper() == "BASKET" else (
                bool((player.get("kivly") or {}).get("membership")) or any(
                    p["source"] == "kivly" for p in program["catalog"])),
            "state": "closing" if closing else meta.get("rewardState", "open"),
            "finalPrizesPending": (closing or meta.get("rewardState") != "closed") and any(
                r["condition"] == "top_final" for r in program["rules"])}


def redeem(dynamo, game_id, player_id, award_id):
    from stand_common import game_forms
    meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": game_id}, ConsistentRead=True,
    ).get("Item")
    if meta and game_forms.moment(meta) == "prize":
        player = dynamo.Table(os.environ["GAMEPLAYER_TABLE"]).get_item(
            Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True,
        ).get("Item") or {}
        if game_forms.pending(meta, player, "prize"):
            raise PrizeError("QuizRequired")
    key = {"gameId": game_id, "id": award_id}
    row = table(dynamo).get_item(Key=key, ConsistentRead=True).get("Item")
    if not row or row.get("playerId") != player_id or row["prize"]["source"] != "stand":
        raise PrizeError("NotEligible", 400)
    if prize_inventory.enabled():
        if row.get("state") != "available":
            raise PrizeError("AlreadyDelivered")
        meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
            Key={"gameId": game_id}, ConsistentRead=True,
        ).get("Item")
        if not meta or meta.get("ownerUserId") != row.get("ownerUserId"):
            raise PrizeError("GameNotFound", 404)
        try:
            if not row.get("inventoryMovementKey"):
                prize_inventory.import_award(dynamo, meta, row)
            now = _iso_now()
            operations = prize_inventory.redemption_operations(dynamo, row, now)
            operations.append({"Update": {
                "TableName": os.environ["AWARDS_TABLE"], "Key": key,
                "UpdateExpression": "SET #s = :delivered, deliveredAt = :now",
                "ConditionExpression": "#s = :available",
                "ExpressionAttributeNames": {"#s": "state"},
                "ExpressionAttributeValues": {":delivered": "delivered", ":available": "available", ":now": now},
            }})
            slot = "ranking" if row["prize"].get("id") == "legacy_ranking" else row.get("condition")
            attr = {"validation": "validationPrizeDelivered", "raffle": "prizeDelivered",
                    "ranking": "rankingPrizeDelivered"}.get(slot)
            if attr:
                player_key = {"gameId": game_id, "playerId": player_id}
                player = dynamo.Table(os.environ["GAMEPLAYER_TABLE"]).get_item(
                    Key=player_key, ConsistentRead=True,
                ).get("Item")
                if player:
                    old_types = player.get("type") or {}
                    game_type = meta["gameType"]
                    updated_types = {**old_types, game_type: {**old_types.get(game_type, {}), attr: True}}
                    operations.append({"Update": {
                        "TableName": os.environ["GAMEPLAYER_TABLE"], "Key": player_key,
                        "UpdateExpression": "SET #types = :types",
                        "ConditionExpression": "#types = :previous" if "type" in player else "attribute_not_exists(#types)",
                        "ExpressionAttributeNames": {"#types": "type"},
                        "ExpressionAttributeValues": {":types": updated_types,
                            **({":previous": old_types} if "type" in player else {})},
                    }})
            prize_inventory.write(dynamo, operations)
        except prize_inventory.InventoryError as exc:
            raise PrizeError(exc.code, exc.status) from None
        return {
            "name": row["prize"]["name"], "limit": None, "imageUrl": image_url(row["prize"], meta),
            **prize_visuals.present(row["prize"], meta.get("ownerUserId")),
        }
    try:
        table(dynamo).update_item(
            Key=key, UpdateExpression="SET #s = :delivered, deliveredAt = :now",
            ConditionExpression="#s = :available",
            ExpressionAttributeNames={"#s": "state"},
            ExpressionAttributeValues={":delivered": "delivered", ":available": "available", ":now": _iso_now()},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise PrizeError("AlreadyDelivered") from None
        raise
    return {
        "name": row["prize"]["name"], "limit": None, "imageUrl": image_url(row["prize"]),
        **prize_visuals.present(row["prize"], row.get("ownerUserId")),
    }

RELEASABLE_STATES = {"stand": {"available", "instagram_required"},
                     "kivly": {"connection_required", "instagram_required"}}


def releasable(row):
    """Unredeemed awards that never reached the player or an external wallet."""
    return row.get("state") in RELEASABLE_STATES.get((row.get("prize") or {}).get("source"), set())


def release_player(dynamo, meta, player_id, rows=None):
    """Plan the writes that void a removed player's unredeemed awards and return their stock.

    Game-table changes are returned as SET clauses so the caller can merge them into
    the single game update of its transaction (DynamoDB forbids two writes per item).
    """
    rows = player_records(dynamo, meta["gameId"], player_id) if rows is None else rows
    awards = [r for r in rows if r.get("id", "").startswith("award_") and r.get("playerId") == player_id]
    voided = [r for r in awards if releasable(r)]
    kept_rules = {r.get("ruleId") for r in awards if not releasable(r)}
    operations = [{"Delete": {
        "TableName": os.environ["AWARDS_TABLE"], "Key": {"gameId": meta["gameId"], "id": r["id"]},
        "ConditionExpression": "#s = :releasedState",
        "ExpressionAttributeNames": {"#s": "state"},
        "ExpressionAttributeValues": {":releasedState": r["state"]},
    }} for r in voided]
    operations.extend({"Delete": {
        "TableName": os.environ["AWARDS_TABLE"], "Key": {"gameId": meta["gameId"], "id": r["id"]},
    }} for r in rows if r.get("kind") == "allocation" and r.get("playerId") == player_id
        and r.get("ruleId") not in kept_rules)
    sets, values, names, conditions = [], {}, {}, []
    counts = {}
    for row in voided:
        counts[row["prize"]["id"]] = counts.get(row["prize"]["id"], 0) + 1
    stock = meta.get("rewardStock")
    if isinstance(stock, dict) and any(pid in stock for pid in counts):
        released = deepcopy(stock)
        for pid, count in counts.items():
            entry = released.get(pid)
            if entry and entry.get("total") is not None:
                entry["remaining"] = min(entry["total"], entry["remaining"] + count)
        sets.append("rewardStock = :releasedStock")
        values[":releasedStock"] = released
    native = [r for r in voided if str(r.get("ruleId", "")).startswith("native_")]
    for index, pid in enumerate(sorted({r["prize"]["id"] for r in native})):
        attribute = "nativePrizeClaim_" + pid
        if attribute not in meta:
            continue
        names[f"#releasedClaim{index}"] = attribute
        values[f":releasedClaim{index}"] = max(0, int(meta[attribute]) - counts[pid])
        values[f":previousClaim{index}"] = meta[attribute]
        sets.append(f"#releasedClaim{index} = :releasedClaim{index}")
        conditions.append(f"#releasedClaim{index} = :previousClaim{index}")
    if prize_inventory.enabled():
        operations.extend(_release_inventory(dynamo, meta, [r for r in voided if r.get("inventoryMovementKey")]))
    return {"operations": operations, "sets": sets, "values": values, "names": names,
            "conditions": conditions, "voided": voided}


def _release_inventory(dynamo, meta, rows):
    operations, balances, movements = [], {}, {}
    for row in rows:
        movements.setdefault(row["inventoryMovementKey"], []).append(row)
        field = "historicalAssigned" if row.get("inventoryEra") == "historical" else "assigned"
        balances.setdefault(row["inventoryPrizeId"], {}).setdefault(field, 0)
        balances[row["inventoryPrizeId"]][field] += 1
    for pid, released in balances.items():
        old = prize_inventory.balance(dynamo, meta["ownerUserId"], pid)
        operations.append(prize_inventory.snapshot_put(
            {**old, **{field: max(0, old[field] - count) for field, count in released.items()}}, old))
    for key, units in movements.items():
        names = {"#state": "state", **{f"#unit{i}": row["id"] for i, row in enumerate(units)}}
        operations.append({"Update": {
            "TableName": os.environ["PRIZE_INVENTORY_TABLE"],
            "Key": {"ownerId": meta["ownerUserId"], "key": key},
            "UpdateExpression": "SET " + ", ".join(f"units.#unit{i}.#state = :voided" for i in range(len(units))),
            "ConditionExpression": " AND ".join(f"attribute_exists(units.#unit{i})" for i in range(len(units))),
            "ExpressionAttributeNames": names, "ExpressionAttributeValues": {":voided": "voided"},
        }})
    return operations


def reassign_ranking(dynamo, meta):
    """After a removal, give live top_finish prizes to players who moved into the top."""
    game_type = (meta.get("gameType") or "").upper()
    if game_type not in ATTEMPT_GAMES or meta.get("rewardState", "open") != "open":
        return None
    program = upgrade_program(meta.get("rewardProgram") or legacy_program(meta))
    rules = [r for r in program["rules"] if r["condition"] == "top_finish"]
    if not rules:
        return None
    ranking = get_ranking(
        meta["gameId"], dynamo.Table(os.environ["GAMEPLAYER_TABLE"]), None, game_type=game_type,
    )["results"]
    awarded = {(int(r["playerId"]), r.get("ruleId")) for r in award_records(dynamo, meta["gameId"])
               if r.get("id", "").startswith("award_")}
    winners = [{"playerId": row["playerId"], "rank": row["rank"], "score": row["score"]}
               for row in ranking
               if any(row["rank"] <= rule["topX"] and (row["playerId"], rule["id"]) not in awarded
                      for rule in rules)]
    if not winners:
        return None
    task = {**job(meta, "top_finish", winners), "program": program}
    transact(dynamo, [put(task)])
    enqueue(task)
    return task
