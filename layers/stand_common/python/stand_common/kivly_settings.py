"""Authenticated owner connection endpoints with private credential storage."""
import hashlib
import json
import os
import uuid

import boto3
from botocore.exceptions import ClientError

from stand_common import kivly_registration as registration
from stand_common.game_access import KIVLY_GAMES
from stand_common.kivly import KivlyClient
from stand_common.kivly_rewards import configured_reward
from stand_common import rewards as stack_prizes
from stand_common.utils import _get_claims, _read_json_body, _resp, log


def _cleanup(reference):
    try:
        if reference.startswith("/"):
            boto3.client("ssm").delete_parameter(Name=reference)
        else:
            boto3.client("secretsmanager").delete_secret(SecretId=reference, RecoveryWindowInDays=7)
        return {}
    except registration.ERRORS:
        log("kivly_secret_cleanup_required", {"code": "KivlySecretCleanupRequired"})
        return {"warning": "KivlySecretCleanupRequired"}


def _change_connection(owner, method, body, dynamo, conn):
    if method == "DELETE" and not conn:
        return _resp(200, {"ok": True})
    if method == "PUT":
        client_id, client_secret = body.get("clientId"), body.get("clientSecret")
        if set(body) != {"clientId", "clientSecret"} or not all(
            isinstance(value, str) and value.strip() for value in (client_id, client_secret)
        ):
            raise registration.RegistrationError("KivlyCredentialsInvalid", 400)
        client = KivlyClient(client_id, client_secret)
    users = dynamo.Table(os.environ["USERS_TABLE"])
    names = {"#c": "kivlyConnection"}
    values = {}
    condition = "attribute_not_exists(#c)"
    if conn:
        condition = "#c.#v = :old"
        names["#v"] = "version"
        values[":old"] = conn["version"]
    if method == "DELETE":
        users.update_item(
            Key={"userId": owner}, UpdateExpression="REMOVE #c",
            ConditionExpression=condition, ExpressionAttributeNames=names,
            ExpressionAttributeValues=values,
        )
        return _resp(200, {"ok": True, **_cleanup(conn["secretArn"])})

    context = client.get_context()
    # Verify read access without changing any Kivly customer.
    client._customers(context.location_id, context.owner_id, page=1)
    version = uuid.uuid4().hex
    name = "stand/{}/kivly/{}/{}".format(
        os.environ["STAGE"], hashlib.sha256(owner.encode()).hexdigest(), version,
    )
    credentials = json.dumps({"client_id": client_id, "client_secret": client_secret})
    store = os.environ.get("KIVLY_CREDENTIALS_STORE", "secretsmanager")
    if store == "parameter":
        if len(credentials.encode("utf-8")) > 4096:
            raise registration.RegistrationError("KivlyCredentialsInvalid", 400)
        reference = "/" + name
        boto3.client("ssm").put_parameter(
            Name=reference, Value=credentials, Type="SecureString", Tier="Standard", Overwrite=False,
        )
    elif store == "secretsmanager":
        secret = boto3.client("secretsmanager").create_secret(Name=name, SecretString=credentials)
        reference = secret["ARN"]
    else:
        raise registration.RegistrationError("KivlyConfigurationInvalid")
    new = {"secretArn": reference, "locationId": context.location_id,
           "ownerId": context.owner_id, "version": version,
           "clubSettings": {
               "clubName": context.location_name[:200],
               "privacyUrl": "https://playstand.app/pages/privacy-es.html",
               "termsUrl": "https://playstand.app/pages/legal.html",
           }}
    if conn and conn["locationId"] == context.location_id and "clubSettings" in conn:
        new["clubSettings"] = conn["clubSettings"]
    values[":new"] = new
    try:
        users.update_item(
            Key={"userId": owner}, UpdateExpression="SET #c = :new",
            ConditionExpression=condition, ExpressionAttributeNames=names,
            ExpressionAttributeValues=values,
        )
    except registration.ERRORS as exc:
        if isinstance(exc, ClientError) and exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            _cleanup(new["secretArn"])
            raise registration.RegistrationError("KivlyConnectionChanged", 409) from None
        # A failed write may still have committed; keep the secret for reconciliation.
        raise registration.RegistrationError("KivlyConnectionReconciliationRequired") from None
    if conn and store == "parameter" and not conn["secretArn"].startswith("/"):
        log("kivly_secret_cleanup_required", {"code": "KivlySecretCleanupRequired"})
        warning = {"warning": "KivlySecretCleanupRequired"}
    else:
        warning = _cleanup(conn["secretArn"]) if conn else {}
    return _resp(200, {"ok": True, **warning})


def _verify_connection(conn):
    if not conn:
        return
    client = registration._client(conn)
    context = client.get_context()
    if context.location_id != conn["locationId"] or context.owner_id != conn["ownerId"]:
        raise registration.RegistrationError("KivlyScopeUnverified", 409)
    client._customers(context.location_id, context.owner_id, page=1)
    return context


def handle_account(event, method, dynamo):
    """Manage the owner's shared Kivly connection without a game context."""
    try:
        claims = _get_claims(event)
        owner = claims.get("sub")
        if not owner:
            return _resp(401, {"ok": False, "error": "Unauthorized"})
        if method not in ("GET", "PUT", "DELETE"):
            return _resp(405, {"ok": False, "error": "MethodNotAllowed"})

        body = _read_json_body(event) if method == "PUT" else {}
        if not isinstance(body, dict):
            return _resp(400, {"ok": False, "error": "InvalidRequest"})

        conn = registration.connection(dynamo, owner)
        if method == "GET":
            context = _verify_connection(conn)
            return _resp(200, {"ok": True, "connection": {
                "connected": bool(conn),
                "locationId": context.location_id if context else None,
                "locations": [{"id": context.location_id, "name": context.location_name}] if context else [],
                "clubSettings": conn.get("clubSettings") if conn else None,
            }})

        if method == "PUT" and "clubSettings" in body:
            if not conn:
                return _resp(409, {"ok": False, "error": "KivlyConnectionRequired"})
            raw = body["clubSettings"]
            if (not isinstance(raw, dict)
                    or not {"clubName", "privacyUrl", "termsUrl"} <= set(raw)
                    or set(raw) - {"clubName", "privacyUrl", "termsUrl", "storefrontUrl"}):
                return _resp(400, {"ok": False, "error": "KivlyConfigurationInvalid"})
            if set(body) != {"clubSettings"}:
                return _resp(400, {"ok": False, "error": "InvalidRequest"})
            settings = registration.prepare_settings({}, {**raw, "enabled": False}, None)
            club = {key: settings[key] for key in ("clubName", "privacyUrl", "termsUrl")}
            if "storefrontUrl" in raw:
                try:
                    value = raw["storefrontUrl"]
                    club["storefrontUrl"] = stack_prizes.storefront(value) if value != "" else ""
                except stack_prizes.PrizeError as exc:
                    return _resp(exc.status, {"ok": False, "error": exc.code})
            elif "storefrontUrl" in (conn.get("clubSettings") or {}):
                club["storefrontUrl"] = conn["clubSettings"]["storefrontUrl"]
            registration.account_game_settings({"gameType": "STACK"}, {**conn, "clubSettings": club})
            dynamo.Table(os.environ["USERS_TABLE"]).update_item(
                Key={"userId": owner},
                UpdateExpression="SET #c.#s = :settings, #c.#v = :new",
                ConditionExpression="#c.#v = :old",
                ExpressionAttributeNames={"#c": "kivlyConnection", "#s": "clubSettings", "#v": "version"},
                ExpressionAttributeValues={":settings": club, ":old": conn["version"], ":new": uuid.uuid4().hex},
            )
            return _resp(200, {"ok": True})

        return _change_connection(owner, method, body, dynamo, conn)
    except registration.ERRORS as exc:
        if isinstance(exc, ClientError) and exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            exc = registration.RegistrationError("KivlyConnectionChanged", 409)
        status, payload = registration.error_response(exc)
        return _resp(status, payload)


def handle_game(event, method, dynamo, games, *, catalog=False):
    try:
        claims = _get_claims(event)
        owner = claims.get("sub")
        if not owner:
            return _resp(401, {"ok": False, "error": "Unauthorized"})
        if method not in (("GET", "POST", "PUT") if catalog else ("GET", "PUT")):
            return _resp(405, {"ok": False, "error": "MethodNotAllowed"})
        body = _read_json_body(event) if method == "POST" or method == "PUT" else event.get("queryStringParameters") or {}
        if not isinstance(body, dict) or not isinstance(body.get("gameId"), str):
            return _resp(400, {"ok": False, "error": "InvalidGameId"})
        meta = games.get_item(Key={"gameId": body["gameId"]}, ConsistentRead=True).get("Item")
        if not meta or meta.get("ownerUserId") != owner:
            return _resp(403, {"ok": False, "error": "Forbidden"})
        if (meta.get("gameType") or "").upper() not in KIVLY_GAMES:
            return _resp(400, {"ok": False, "error": "UnsupportedGameType"})

        conn = registration.connection(dynamo, owner)
        if catalog:
            if method not in ("GET", "POST", "PUT"):
                return _resp(405, {"ok": False, "error": "MethodNotAllowed"})
            if not conn:
                return _resp(409, {"ok": False, "error": "KivlyConnectionRequired"})
            if method in ("POST", "PUT") and os.environ.get(
                "KIVLY_EXTERNAL_WRITES_ENABLED", "true",
            ).lower() != "true":
                log("kivly_reward_write_blocked", {
                    "stage": "reward_update" if method == "PUT" else "reward_create",
                    "code": "KivlyWritesDisabled",
                })
                raise registration.RegistrationError("KivlyWritesDisabled", 503)
            if method == "GET":
                client = registration._client(conn)
                reward_id = body.get("rewardId")
                if reward_id is not None:
                    if (
                        set(body) != {"gameId", "rewardId"}
                        or not isinstance(reward_id, str) or not reward_id.strip()
                    ):
                        raise registration.RegistrationError("KivlyRewardInvalid", 400)
                    try:
                        reward = client.get_reward(conn["locationId"], conn["ownerId"], reward_id)
                    except registration.KivlyError as exc:
                        registration._log_upstream_failure("reward_read", exc)
                        raise
                    return _resp(200, {"ok": True, "reward": reward})
                return _resp(200, {"ok": True, "rewards": client.list_rewards(
                    conn["locationId"], conn["ownerId"],
                )})
            allowed = {
                "gameId", "title", "description", "rewardType", "value", "pointsRequired",
                "image", "termsAndConditions", "validFrom", "validUntil",
                "maxRedemptions", "maxRedemptionsPerUser",
            }
            if method == "POST" and set(body) - allowed:
                raise registration.RegistrationError("KivlyRewardInvalid", 400)
            if method == "PUT":
                allowed.add("rewardId")
                if (
                    set(body) - allowed
                    or not isinstance(body.get("rewardId"), str)
                    or not body["rewardId"].strip()
                    or not {
                        "title", "description", "rewardType", "value", "pointsRequired",
                    } <= set(body)
                ):
                    raise registration.RegistrationError("KivlyRewardInvalid", 400)
            client = registration._client(conn)
            try:
                if method == "POST":
                    reward = client.create_reward(
                        conn["locationId"], conn["ownerId"],
                        {key: value for key, value in body.items() if key != "gameId"},
                    )
                else:
                    reward_id = body["rewardId"]
                    reward = client.update_reward(
                        conn["locationId"], conn["ownerId"], reward_id,
                        {key: value for key, value in body.items()
                         if key not in {"gameId", "rewardId"}},
                    )
            except registration.KivlyError as exc:
                registration._log_upstream_failure(
                    "reward_update" if method == "PUT" else "reward_create", exc,
                )
                if exc.code == "KivlyRewardInvalid":
                    raise registration.RegistrationError("KivlyRewardInvalid", 400) from None
                raise
            return _resp(200 if method == "PUT" else 201, {"ok": True, "reward": reward})

        if method == "GET":
            return _resp(200, {"ok": True, "connection": {"connected": bool(conn)},
                               "reward": configured_reward(meta, conn)})

        if set(body) != {"gameId", "rewardId"}:
            return _resp(400, {"ok": False, "error": "InvalidRequest"})
        reward_id = body["rewardId"]
        reward = None
        if reward_id is not None:
            if not conn or not registration.account_game_settings(meta, conn)["enabled"]:
                return _resp(409, {"ok": False, "error": "KivlyConnectionRequired"})
            if not isinstance(reward_id, str) or not reward_id.strip():
                return _resp(400, {"ok": False, "error": "KivlyRewardInvalid"})
            rewards = registration._client(conn).list_rewards(conn["locationId"], conn["ownerId"])
            selected = next((item for item in rewards if item["id"] == reward_id), None)
            if not selected:
                return _resp(409, {"ok": False, "error": "KivlyRewardUnavailable"})
            reward = {**selected, "locationId": conn["locationId"]}
        games.update_item(
            Key={"gameId": body["gameId"]},
            UpdateExpression="SET kivlyReward = :reward",
            ConditionExpression="ownerUserId = :owner",
            ExpressionAttributeValues={":reward": reward, ":owner": owner},
        )
        return _resp(200, {"ok": True})
    except registration.ERRORS as exc:
        status, payload = registration.error_response(exc)
        return _resp(status, payload)


handle = handle_game
