"""Recover due reward tasks and award notifications without a browser."""
import json
import os
import time
import uuid
from urllib.parse import urlencode

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
from stand_common import kivly_registration as registration
from stand_common import rewards as prizes
from stand_common import game_lifecycle
from stand_common import game_forms
from stand_common.reward_data import TASK_KINDS
from stand_common.game_access import KIVLY_GAMES
from stand_common.email_sender import format_sender
from stand_common.reward_email import build_reward_message
from stand_common.utils import _iso_now, _parse_iso, is_valid_email, is_valid_phone, issue_prize_token, log, worker_metric

dynamo = boto3.resource("dynamodb")
LEASE_SECONDS = 90


class DeliveryFailure(Exception):
    def __init__(self, stage, error):
        super().__init__(getattr(error, "code", "DeliveryUnavailable"))
        self.code = getattr(error, "code", "DeliveryUnavailable")
        self.http_status = getattr(error, "http_status", None)
        self.retry_after = getattr(error, "retry_after", None)
        self.stage = stage


class RewardEmailAssetError(Exception):
    pass


def _pause_if_archived(row):
    game = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item")
    if game and not any(game.get(key) for key in ("archivedAt", "deletionStartedAt", "deletedAt")):
        return False
    if row.get("kind") in TASK_KINDS:
        prizes.task_checkpoint(dynamo, row, due_at=int(time.time()) + 300)
        return True
    try:
        prizes.table(dynamo).update_item(
            Key={"gameId": row["gameId"], "id": row["id"]},
            UpdateExpression="SET dueAt = :later",
            ConditionExpression="#w = :pending",
            ExpressionAttributeNames={"#w": "work"},
            ExpressionAttributeValues={":later": int(time.time()) + 300, ":pending": "pending"},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
    return True


def _award_player(dynamo, row):
    return dynamo.Table(os.environ["GAMEPLAYER_TABLE"]).get_item(
        Key={"gameId": row["gameId"], "playerId": row["playerId"]}, ConsistentRead=True,
    ).get("Item") or {}


def _email_disabled(row):
    meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item") or {}
    if not meta or prizes.award_notification_channels(meta, row)["email"]:
        return False
    try:
        prizes.table(dynamo).update_item(
            Key={"gameId": row["gameId"], "id": row["id"]},
            UpdateExpression="REMOVE emailState, emailError, #w, dueAt",
            ConditionExpression="emailState = :pending",
            ExpressionAttributeNames={"#w": "work"},
            ExpressionAttributeValues={":pending": "pending"},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
    return True


def _pause_for_quiz(row):
    meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item") or {}
    if not meta or not game_forms.pending(meta, _award_player(dynamo, row), "prize"):
        return False
    prizes.table(dynamo).update_item(
        Key={"gameId": row["gameId"], "id": row["id"]},
        UpdateExpression="SET dueAt = :later",
        ExpressionAttributeValues={":later": int(time.time()) + 60},
    )
    return True


def _valid_customer_id(value):
    return (isinstance(value, str) and bool(value.strip()) and value == value.strip()
            and value != registration.PENDING_CUSTOMER_ID)


def _confirmed_membership(player, row):
    membership = (player.get("kivly") or {}).get("membership") or {}
    return (
        _valid_customer_id(row.get("customerId"))
        and membership.get("locationId") == row["prize"]["locationId"]
        and membership.get("customerId") == row["customerId"]
        and _valid_customer_id(membership.get("customerId"))
    )


def _block_award(key, row, reason):
    update = "SET #s = :blocked"
    values = {":blocked": "connection_required", ":queued": "queued"}
    if (row.get("prize") or {}).get("source") == "kivly":
        update += ", emailState = :email_blocked, emailError = :error"
        values[":email_blocked"] = "blocked"
        values[":error"] = reason
    update += " REMOVE #w, dueAt"
    try:
        prizes.prize_inventory.update_delivery(dynamo, row, "connection_required", {
            "Key": key, "UpdateExpression": update, "ConditionExpression": "#s = :queued",
            "ExpressionAttributeNames": {"#s": "state", "#w": "work"}, "ExpressionAttributeValues": values,
        })
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise


def _customer_by_confirmed_id(client, conn, row, player):
    if not _confirmed_membership(player, row):
        return None
    try:
        customer = client.get_customer(conn["locationId"], conn["ownerId"], row["customerId"])
    except registration.KivlyError as exc:
        if getattr(exc, "http_status", None) == 404 or getattr(exc, "code", "") in (
            "KivlyCustomerNotFound", "KivlyCustomerInvalid",
        ):
            return None
        raise
    if (not isinstance(customer, dict) or customer.get("id") != row["customerId"]
            or customer.get("is_active") is not True):
        return None
    return customer


def _instagram_wallet_link(row, game, player):
    if not _confirmed_membership(player, row):
        raise prizes.PrizeError("KivlyMembershipRequired")
    try:
        conn = registration.connection(dynamo, row["ownerUserId"])
        if not conn or conn["locationId"] != row["prize"]["locationId"]:
            raise prizes.PrizeError("KivlyConnectionChanged")
        client = registration._client(conn)
        customer = _customer_by_confirmed_id(client, conn, row, player)
        if not customer:
            raise prizes.PrizeError("KivlyCustomerInvalid")
        return _kivly_wallet_link(dynamo, row, conn, client.get_context(), customer)
    except (registration.RegistrationError, registration.KivlyError) as exc:
        raise prizes.PrizeError(exc.code) from exc
    except RewardEmailAssetError as exc:
        raise prizes.PrizeError("KivlyWalletUnavailable") from exc


def _selected_logo(dynamo, owner, *, required=True):
    users_table = os.environ.get("USERS_TABLE")
    bucket = os.environ.get("USER_MEDIA_BUCKET")
    if not users_table or not bucket:
        if not required:
            return None
        raise RewardEmailAssetError("RewardEmailAssetsUnavailable")
    user = dynamo.Table(users_table).get_item(
        Key={"userId": owner}, ConsistentRead=True, ProjectionExpression="media",
    ).get("Item")
    media = user.get("media") if isinstance(user, dict) else None
    logo = media.get("logo") if isinstance(media, dict) else None
    items = logo.get("items") if isinstance(logo, dict) else None
    selected_id = logo.get("selectedId") if isinstance(logo, dict) else None
    selected = next((item for item in items if isinstance(item, dict)
                     and item.get("id") == selected_id), None) if isinstance(items, list) else None
    if selected is None and not required:
        return None
    key = selected.get("key") if selected else None
    if (not isinstance(owner, str) or not owner or not isinstance(key, str)
            or not key.startswith(f"users/{owner}/logos/") or len(key) > 1024):
        raise RewardEmailAssetError("RewardEmailAssetsUnavailable")
    return _read_email_png(boto3.client("s3"), bucket, key)


def _read_email_png(s3, bucket, key):
    response = s3.get_object(Bucket=bucket, Key=key)
    body = response.get("Body")
    try:
        size = response.get("ContentLength")
        if (response.get("ContentType") != "image/png" or type(size) is not int
                or not 0 < size <= 5 * 1024 * 1024 or body is None):
            raise RewardEmailAssetError("RewardEmailAssetsUnavailable")
        data = body.read(5 * 1024 * 1024 + 1)
    finally:
        if body is not None:
            body.close()
    if (not isinstance(data, bytes) or len(data) != size
            or not data.startswith(b"\x89PNG\r\n\x1a\n")):
        raise RewardEmailAssetError("RewardEmailAssetsUnavailable")
    return data


def _stand_prize_image(dynamo, row, prize):
    from stand_common.prize_models import load_model_png

    return load_model_png((prize or {}).get("modelId"))


def _kivly_wallet_link(dynamo, row, conn, context, customer):
    if context.location_id != conn["locationId"] or context.owner_id != conn["ownerId"]:
        raise RewardEmailAssetError("RewardEmailAssetsUnavailable")
    meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item")
    if not meta or meta.get("ownerUserId") != row["ownerUserId"] or meta.get("gameType") not in KIVLY_GAMES:
        raise RewardEmailAssetError("RewardEmailAssetsUnavailable")
    program = meta.get("rewardProgram") or prizes.legacy_program(meta)
    origin = prizes.resolved_storefront(program, conn)
    if not origin or customer.get("id") != row.get("customerId"):
        raise RewardEmailAssetError("RewardEmailAssetsUnavailable")
    return origin + "/add-to-wallet?" + urlencode({
        "customer_id": customer["id"], "location_id": conn["locationId"],
    })


def _due(row, work, now):
    return (row and row.get("work") == work and row.get("dueAt", now + 1) <= now
            and row.get("leaseUntil", 0) <= now)


def dispatch():
    now = int(time.time())
    oldest = now
    for work in (*TASK_KINDS, "pending"):
        source = prizes.table(dynamo) if work == "pending" else prizes.task_table(dynamo)
        page = source.query(
            IndexName="pending-work",
            KeyConditionExpression=prizes.Key("work").eq(work) & prizes.Key("dueAt").lte(now),
            Limit=100,
        )
        for item in page.get("Items", []):
            key = {"gameId": item["gameId"], "id": item["id"]}
            current = source.get_item(Key=key, ConsistentRead=True).get("Item")
            if _due(current, work, now):
                created = _parse_iso(current.get("createdAt"))
                oldest = min(oldest, current["dueAt"] or (created.timestamp() if created else now))
                # Never postpone work after invoke: the worker may already have checkpointed.
                prizes.enqueue(key)
    worker_metric("rewards", "PendingAge", now - oldest, "Seconds")


def _claim(source, key, row):
    now = int(time.time())
    work = row.get("kind") if row.get("kind") in TASK_KINDS else "pending"
    if not _due(row, work, now):
        return None
    owner = uuid.uuid4().hex
    condition = "#w = :work AND dueAt = :due"
    values = {":work": work, ":due": row["dueAt"], ":owner": owner, ":until": now + LEASE_SECONDS,
              ":attempts": int(row.get("attempts", 0)) + 1, ":revision": int(row.get("revision", 0)) + 1}
    for field in ("revision", "leaseUntil"):
        if field in row:
            condition += f" AND {field} = :old{field}"
            values[f":old{field}"] = row[field]
        else:
            condition += f" AND attribute_not_exists({field})"
    update = "SET leaseOwner = :owner, leaseUntil = :until, attempts = :attempts, revision = :revision"
    if work != "pending":
        update += ", dueAt = :until"
    try:
        source.update_item(
            Key=key, UpdateExpression=update, ConditionExpression=condition,
            ExpressionAttributeNames={"#w": "work"}, ExpressionAttributeValues=values,
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return None
        raise
    return {**row, "leaseOwner": owner, "leaseUntil": values[":until"],
            "attempts": values[":attempts"], "revision": values[":revision"]}


def grant(row):
    meta = {"gameId": row["gameId"], "ownerUserId": row["ownerUserId"]}
    game = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item") or {}
    game_type = (game.get("gameType") or "").upper()
    meta["gameType"] = game_type
    if "prizeNotification" in game:
        meta["prizeNotification"] = game["prizeNotification"]
    if "instagram" in game:
        meta["instagram"] = game["instagram"]
    program = prizes.upgrade_program(row["program"])
    if game_type == "BASKET":
        prizes._validate_basket_program(program)
    conditions = {"completed", "top_finish", "score"} if row["condition"] == "finish" else {row["condition"]}
    if row.get("closure"):
        conditions = {"top_final", "top_finish"}
    from stand_common import instagram
    deferred_winners = []
    for winner in row["winners"][:5]:
        player = dynamo.Table(os.environ["GAMEPLAYER_TABLE"]).get_item(
            Key={"gameId": row["gameId"], "playerId": winner["playerId"]}, ConsistentRead=True,
        ).get("Item")
        if not player:
            # Removed players release their prizes; ranking slots are re-granted separately.
            log("stack_prize_grant_player_missing", {"gameId": row["gameId"], "playerId": winner["playerId"]})
            continue
        attempt = ((player.get("type") or {}).get(game_type, {}).get("attempt") or {})
        if attempt.get("status") in ("excluded", "expired"):
            continue
        if ("top_final" in conditions and not row.get("closure")
                and "prizeProgram" not in attempt):
            continue
        player_conditions = conditions
        if (row.get("closure") and game_type != "BASKET"
                and "prizeProgram" not in attempt):
            player_conditions = conditions | {"completed", "score"}
        winner_deferred = False
        for rule in program["rules"]:
            if rule["condition"] in player_conditions and not (
                rule["condition"].startswith("top_")
                and (winner.get("rank") is None or winner["rank"] > rule["topX"])
            ) and (rule["condition"] != "score" or prizes.score_matches(rule, winner.get("score"))):
                try:
                    prizes.allocate_rule(
                        dynamo, meta, player, program, rule, row["id"], winner.get("rank"),
                        score=winner.get("score"),
                    )
                except instagram.InstagramTransientError as exc:
                    # Keep the grant job pending only for affected winner/rules; non-IG rules still allocate.
                    winner_deferred = True
                    log("stack_prize_instagram_check_deferred", {
                        "gameId": row["gameId"], "playerId": winner["playerId"],
                        "ruleId": rule["id"], "code": exc.code,
                    })
        if winner_deferred:
            deferred_winners.append(winner)
    remaining = deferred_winners + row["winners"][5:]
    if remaining:
        attempts = int(row.get("instagramRetryAttempts", 0)) + (1 if deferred_winners else 0)
        backoff = min(300, 60 * attempts) if deferred_winners else 0
        prizes.task_checkpoint(
            dynamo, row, changes={"winners": remaining, "instagramRetryAttempts": attempts},
            due_at=(int(time.time()) + backoff) if deferred_winners else 0,
        )
        if not deferred_winners:
            prizes.enqueue(row)
        return
    prizes.task_checkpoint(dynamo, row, changes={"state": "confirmed"})


def finish_close(row):
    meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item")
    if not meta:
        raise prizes.PrizeError("GameNotFound")
    if row.get("cycle") and row["cycle"] != meta.get("closeCycle"):
        game_lifecycle.complete(dynamo, row)
        return
    prizes.close(dynamo, meta, [])
    current = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    )["Item"]
    if current.get("rewardState") == "closed":
        game_lifecycle.complete(dynamo, row)
    else:
        prizes.task_checkpoint(dynamo, row, due_at=int(time.time()) + 30)


def deliver(row):
    key = {"gameId": row["gameId"], "id": row["id"]}
    meta = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item") or {}
    if ((meta.get("gameType") or "").upper() == "BASKET"
            and (row.get("prize") or {}).get("source") != "stand"):
        prizes.table(dynamo).update_item(
            Key=key, UpdateExpression="SET #s = :invalid REMOVE #w, dueAt",
            ExpressionAttributeNames={"#s": "state", "#w": "work"},
            ExpressionAttributeValues={":invalid": "invalid_source"},
        )
        return
    if row["state"] == "sending":
        # An interrupted earn may have succeeded; never issue it again.
        worker_metric("rewards", "ReconciliationRequired")
        prizes.prize_inventory.update_delivery(dynamo, row, "reconciliation_required", {
            "Key": key, "UpdateExpression": "SET #s = :s REMOVE #w, dueAt",
            "ExpressionAttributeNames": {"#s": "state", "#w": "work"},
            "ExpressionAttributeValues": {":s": "reconciliation_required"},
        })
        return
    if row["state"] != "queued":
        return
    if _pause_for_quiz(row):
        return
    try:
        conn = registration.connection(dynamo, row["ownerUserId"])
    except (registration.RegistrationError, registration.KivlyError) as exc:
        raise DeliveryFailure("connection", exc) from None
    if not conn or conn["locationId"] != row["prize"]["locationId"]:
        raise DeliveryFailure("connection", prizes.PrizeError("KivlyConnectionChanged"))
    try:
        client = registration._client(conn)
    except (registration.RegistrationError, registration.KivlyError) as exc:
        raise DeliveryFailure("connection", exc) from None
    player = _award_player(dynamo, row)
    if not _confirmed_membership(player, row):
        _block_award(key, row, "KivlyMembershipRequired")
        return
    if os.environ.get("KIVLY_EXTERNAL_WRITES_ENABLED", "true").lower() != "true":
        log("stack_prize_delivery_read_only", {"stage": "earn", "result": "skipped"})
        try:
            prizes.table(dynamo).update_item(
                Key=key, UpdateExpression="SET dueAt = :later",
                ConditionExpression="#s = :queued", ExpressionAttributeNames={"#s": "state"},
                ExpressionAttributeValues={":later": int(time.time()) + 3600, ":queued": "queued"},
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
        return
    try:
        customer = _customer_by_confirmed_id(client, conn, row, player)
    except registration.KivlyError as exc:
        raise DeliveryFailure("customer_lookup", exc) from None
    if not customer:
        _block_award(key, row, "KivlyCustomerInvalid")
        return
    try:
        prizes.table(dynamo).update_item(
            Key=key, UpdateExpression="SET #s = :sending REMOVE beforeIds, lastError",
            ConditionExpression="#s = :queued", ExpressionAttributeNames={"#s": "state"},
            ExpressionAttributeValues={":sending": "sending", ":queued": "queued"},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return
        raise
    if _pause_if_archived(row):
        try:
            prizes.table(dynamo).update_item(
                Key=key, UpdateExpression="SET #s = :queued",
                ConditionExpression="#s = :sending",
                ExpressionAttributeNames={"#s": "state"},
                ExpressionAttributeValues={":queued": "queued", ":sending": "sending"},
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
        return
    stage = "earn"
    failure = None
    try:
        result = client.earn_reward(
            conn["locationId"], conn["ownerId"], row["customerId"], row["prize"]["rewardId"],
        )
        if not isinstance(result, dict) or result.get("success") is not True:
            raise registration.KivlyError("KivlyEarnNotConfirmed")
        state, redemption_id = "confirmed", None
    except (registration.KivlyError, prizes.PrizeError) as exc:
        failure = exc
        log("stack_prize_reconciliation_required", {
            "stage": stage, "code": getattr(exc, "code", str(exc)),
            "httpStatus": getattr(exc, "http_status", None),
        })
        state, redemption_id = "reconciliation_required", None
        worker_metric("rewards", "ReconciliationRequired")
    update = "SET #s = :s, redemptionId = :r REMOVE #w, dueAt"
    values = {":s": state, ":r": redemption_id}
    if failure:
        update = "SET #s = :s, redemptionId = :r, lastError = :e, lastErrorStage = :stage, lastErrorHttpStatus = :http REMOVE #w, dueAt"
        values.update({
            ":e": getattr(failure, "code", "KivlyRewardReconciliationRequired"),
            ":stage": stage,
            ":http": getattr(failure, "http_status", None),
        })
    elif prizes.award_notification_channels(meta, row)["email"]:
        update = "SET #s = :s, emailState = :pending, #w = :pending, dueAt = :now REMOVE emailError, redemptionId, lastError, lastErrorStage, lastErrorHttpStatus"
        values = {":s": state, ":pending": "pending", ":now": 0}
    else:
        update = "SET #s = :s REMOVE #w, dueAt, emailState, emailError, redemptionId, lastError, lastErrorStage, lastErrorHttpStatus"
        values = {":s": state}
    prizes.prize_inventory.update_delivery(dynamo, row, state, {
        "Key": key, "UpdateExpression": update,
        "ExpressionAttributeNames": {"#s": "state", "#w": "work"},
        "ExpressionAttributeValues": values,
    })


def email_status(key, state, error=None, attempts=0, retry=False, message_id=None):
    update = "SET emailState = :state"
    values = {":state": state}
    remove = []
    if error:
        update += ", emailError = :error"
        values[":error"] = error
    else:
        remove.append("emailError")
    if attempts:
        update += ", emailAttempts = :attempts"
        values[":attempts"] = attempts
    if message_id:
        update += ", emailMessageId = :message, emailAcceptedAt = :accepted"
        values[":message"] = message_id
        values[":accepted"] = _iso_now()
    if retry:
        update += ", dueAt = :later"
        values[":later"] = int(time.time()) + 60 * max(1, attempts)
    else:
        remove.extend(("#w", "dueAt"))
    if remove:
        update += " REMOVE " + ", ".join(remove)
    prizes.table(dynamo).update_item(
        Key=key, UpdateExpression=update,
        **({} if retry else {"ExpressionAttributeNames": {"#w": "work"}}),
        ExpressionAttributeValues=values,
    )
    if state == "reconciliation_required":
        worker_metric("rewards", "ReconciliationRequired")
    if error:
        log("stack_reward_email_failed", {"code": error, "state": state})


def notify(row):
    key = {"gameId": row["gameId"], "id": row["id"]}
    if row.get("emailState") == "sending":
        # SES may have accepted an interrupted request; never resend automatically.
        email_status(key, "reconciliation_required", "RewardEmailUncertain")
        return
    if row.get("emailState") != "pending":
        return
    if _email_disabled(row):
        return
    if _pause_for_quiz(row):
        return
    if os.environ.get("REWARD_EMAIL_ENABLED", os.environ.get(
            "STACK_REWARD_EMAIL_ENABLED", "false")).lower() != "true":
        prizes.table(dynamo).update_item(
            Key=key, UpdateExpression="SET dueAt = :later",
            ExpressionAttributeValues={":later": int(time.time()) + 3600},
        )
        return
    attempts = int(row.get("emailAttempts", 0)) + 1
    player = _award_player(dynamo, row)
    email = player.get("email")
    if (not player.get("verifiedAt") or player.get("verificationMethod") != "email-code"
            or not is_valid_email(email or "")):
        email_status(key, "failed", "VerifiedEmailRequired")
        return
    sender = os.environ.get("EMAIL_SENDER_ADDRESS")
    if not sender:
        email_status(key, "failed", "RewardEmailUnavailable")
        return
    try:
        from_header = format_sender(sender, os.environ.get("EMAIL_SENDER_NAME", ""))
    except ValueError as exc:
        log("email_sender_configuration_invalid", {"error": str(exc)})
        email_status(key, "failed", "RewardEmailUnavailable")
        return
    try:
        prize = row.get("prize") or {}
        source = prize.get("source")
        expected_state = row.get("state")
        links = []
        qr_value = None
        logo_png = None
        prize_image_png = _stand_prize_image(dynamo, row, prize)
        if source == "kivly":
            if expected_state != "confirmed":
                email_status(key, "failed", "KivlyRewardNotConfirmed")
                return
            conn = registration.connection(dynamo, row["ownerUserId"])
            if not conn or conn["locationId"] != prize.get("locationId"):
                email_status(key, "failed", "KivlyConnectionChanged")
                return
            client = registration._client(conn)
            customer = _customer_by_confirmed_id(client, conn, row, player)
            if not customer:
                email_status(key, "failed", "KivlyCustomerInvalid")
                return
            wallet_url = _kivly_wallet_link(dynamo, row, conn, client.get_context(), customer)
            links.append(("Kivly Wallet", wallet_url))
        elif source == "stand":
            if not is_valid_phone(player.get("phone")):
                email_status(key, "failed", "PrizeEmailPhoneRequired")
                return
            if expected_state not in ("available", "delivered"):
                email_status(key, "failed", "RewardNotAvailable")
                return
            token = issue_prize_token(
                row["gameId"], row["playerId"], "a", os.environ["PLAYER_TOKEN_SECRET"],
                ttl_seconds=315360000, award_id=row["id"],
            )
            qr_value = token
            logo_png = _selected_logo(dynamo, row["ownerUserId"], required=False)
        else:
            email_status(key, "failed", "RewardSourceUnsupported")
            return
        message = build_reward_message(
            from_header, email, player.get("username") or "", prize,
            qr_value=qr_value, wallet_links=links,
            logo_png=logo_png, prize_image_png=prize_image_png,
        )
    except (registration.RegistrationError, registration.KivlyError) as exc:
        retry = attempts < 3
        email_status(key, "pending" if retry else "failed",
                     getattr(exc, "code", "KivlyUnavailable"), attempts, retry=retry)
        return
    except (RewardEmailAssetError, KeyError, TypeError, ValueError):
        email_status(key, "failed", "RewardEmailAssetsUnavailable")
        return
    try:
        prizes.table(dynamo).update_item(
            Key=key, UpdateExpression="SET emailState = :sending, emailAttempts = :attempts",
            ConditionExpression="emailState = :pending AND #s = :expected",
            ExpressionAttributeNames={"#s": "state"},
            ExpressionAttributeValues={
                ":sending": "sending", ":pending": "pending", ":attempts": attempts,
                ":expected": expected_state,
            },
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return
        raise
    if _pause_if_archived(row):
        try:
            prizes.table(dynamo).update_item(
                Key=key, UpdateExpression="SET emailState = :pending",
                ConditionExpression="emailState = :sending",
                ExpressionAttributeValues={":pending": "pending", ":sending": "sending"},
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
        return
    try:
        result = boto3.client(
            "ses", region_name="us-east-1",
            config=Config(retries={"mode": "standard", "total_max_attempts": 1},
                          connect_timeout=5, read_timeout=10),
        ).send_raw_email(
            Source=sender, Destinations=[email], RawMessage={"Data": message},
        )
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        throttled = code in ("Throttling", "ThrottlingException", "TooManyRequestsException")
        rejected = throttled or code in (
            "MessageRejected", "MailFromDomainNotVerifiedException", "ConfigurationSetDoesNotExistException",
            "ConfigurationSetSendingPausedException", "AccountSendingPausedException",
            "AccessDenied", "AccessDeniedException", "InvalidParameterValue", "ValidationError",
        )
        if not rejected or exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0) >= 500:
            email_status(key, "reconciliation_required", "RewardEmailUncertain")
            return
        retry = throttled and attempts < 3
        email_status(key, "pending" if retry else "failed", "RewardEmailRejected", attempts, retry=retry)
        return
    except BotoCoreError:
        email_status(key, "reconciliation_required", "RewardEmailUncertain")
        return
    if not isinstance(result.get("MessageId"), str) or not result["MessageId"]:
        email_status(key, "reconciliation_required", "RewardEmailUncertain")
        return
    email_status(key, "accepted", message_id=result["MessageId"])


class _Deferred(Exception):
    """Row failed but was rescheduled; do not stop the rest of the batch."""


def _process(key):
    row = None
    award = key["id"].startswith("award_")
    source = prizes.table(dynamo) if award else prizes.task_table(dynamo)
    try:
        current = source.get_item(Key=key, ConsistentRead=True).get("Item")
        if not current or not award and current.get("kind") not in TASK_KINDS:
            return
        row = _claim(source, key, current)
        if row:
            if row.get("kind") == "auto_close":
                game_lifecycle.auto_close(dynamo, row)
            elif row.get("kind") == "instagram_claim":
                from stand_common import instagram_delivery
                instagram_delivery.process(dynamo, row, _instagram_wallet_link)
            elif row.get("kind") == "instagram_raffle":
                from stand_common import instagram_delivery
                instagram_delivery.process_raffle(dynamo, row)
            elif row.get("kind") == "raffle_draw":
                from stand_common import raffle_async
                raffle_async.process(dynamo, row)
            elif _pause_if_archived(row):
                return
            elif row.get("kind") == "raffle_notice":
                from stand_common import raffle_notifications
                raffle_notifications.process(dynamo, row)
            elif row.get("kind") == "lifecycle":
                game_lifecycle.finish(dynamo, row)
            elif row.get("kind") == "close":
                finish_close(row)
            elif row.get("kind") == "grant":
                grant(row)
            elif row.get("emailState") in ("pending", "sending"):
                notify(row)
            elif row.get("state") == "confirmed" and row.get("deliveryChannel") == "email":
                notify(row)
            else:
                deliver(row)
    except Exception as exc:
        stage = getattr(exc, "stage", None)
        http_status = getattr(exc, "http_status", None)
        code = getattr(exc, "code", type(exc).__name__)
        log("stack_prize_delivery_failed", {
            "code": code, "stage": stage, "httpStatus": http_status,
        })
        if row and not award:
            prizes.task_checkpoint(dynamo, row, due_at=int(time.time()) + 60, error=code)
            raise
        if row and row.get("state") == "queued":
            current = prizes.table(dynamo).get_item(
                Key={"gameId": row["gameId"], "id": row["id"]}, ConsistentRead=True,
            ).get("Item")
            if current and current.get("state") == "queued":
                prizes.table(dynamo).update_item(
                    Key={"gameId": row["gameId"], "id": row["id"]},
                    UpdateExpression="SET dueAt = :later, lastError = :error, lastErrorStage = :stage, lastErrorHttpStatus = :http",
                    ExpressionAttributeValues={
                        ":later": int(time.time()) + max(60, getattr(exc, "retry_after", None) or 300),
                        ":error": getattr(exc, "code", "DeliveryUnavailable"),
                        ":stage": stage or "delivery",
                        ":http": http_status,
                    },
                )
                raise _Deferred() from exc
        raise
    finally:
        if row and award:
            try:
                source.update_item(
                    Key=key, UpdateExpression="REMOVE leaseOwner, leaseUntil",
                    ConditionExpression="leaseOwner = :owner",
                    ExpressionAttributeValues={":owner": row["leaseOwner"]},
                )
            except ClientError as exc:
                if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise


def lambda_handler(event, context):
    if "gameId" in event and "id" in event:
        # Async invoke from prizes.enqueue; failed rows stay pending for the scheduled dispatcher.
        try:
            _process({"gameId": event["gameId"], "id": event["id"]})
        except _Deferred:
            pass
        return {"ok": True}
    if "Records" not in event:
        dispatch()
        return {"ok": True}
    failed = []
    # Legacy SQS deliveries still in flight during migration.
    for index, record in enumerate(event["Records"]):
        try:
            _process(json.loads(record["body"]))
        except _Deferred:
            continue
        except (ClientError, registration.KivlyError, registration.RegistrationError, prizes.PrizeError, DeliveryFailure):
            failed = [{"itemIdentifier": r["messageId"]} for r in event["Records"][index:]]
            break
    return {"batchItemFailures": failed}
