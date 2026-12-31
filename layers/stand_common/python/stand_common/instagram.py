"""Instagram Professional account integration via Meta Unified Login (Graph API v27.0).

Lean vertical slice:
- One Instagram professional account connected per admin user (USERS_TABLE + Secrets Manager / SSM).
- OAuth state, participant referral tokens, per-event IGSID claims, and short-lived follower cache
  reuse EMAIL_VERIFICATION_TABLE (which already has TTL on `expiresAt`).
- Follow verification strictly requires Graph API `is_user_follow_business === true`.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import secrets
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from stand_common.game_access import ATTEMPT_GAMES
from stand_common.utils import _as_int, _get_claims, _iso_now, _parse_iso, _read_json_body, _resp, log

GRAPH_VERSION = "v27.0"
GRAPH_API_BASE = f"https://graph.facebook.com/{GRAPH_VERSION}"
OAUTH_DIALOG_URL = "https://www.facebook.com/dialog/oauth"
DEFAULT_TIMEOUT_SECONDS = 10
OAUTH_STATE_TTL_SECONDS = 600
REF_TOKEN_TTL_SECONDS = 7 * 24 * 3600
FOLLOWER_CACHE_TTL_SECONDS = 300
CHECK_COOLDOWN_SECONDS = 5
CHAT_WINDOW_SECONDS = 24 * 3600
SUBSCRIBED_FIELDS = "messages,messaging_postbacks,messaging_referral"

_USERNAME_RE = re.compile(r"^[A-Za-z0-9._]{1,64}$")
_ID_RE = re.compile(r"^[0-9]{1,64}$")
_STATE_RE = re.compile(r"^[A-Za-z0-9_-]{16,128}$")


class InstagramError(Exception):
    def __init__(self, code: str, status: int = 400, *, http_status: int | None = None):
        super().__init__(code)
        self.code = code
        self.status = status
        self.http_status = http_status


class InstagramTransientError(InstagramError):
    """Retryable upstream error (timeout, network, HTTP 429 or 5xx)."""

    def __init__(self, code: str = "InstagramUpstreamUnavailable", *, http_status: int | None = None):
        super().__init__(code, 503, http_status=http_status)


def _stage() -> str:
    return os.environ.get("STAGE", "prod")


def _credentials_store(env_key: str) -> str:
    return (
        os.environ.get(env_key)
        or os.environ.get("KIVLY_CREDENTIALS_STORE")
        or "secretsmanager"
    ).strip().lower()


def _verification_table(dynamo):
    name = os.environ.get("EMAIL_VERIFICATION_TABLE")
    if not name:
        raise InstagramError("InstagramStorageUnavailable", 503)
    return dynamo.Table(name)


def _users_table(dynamo):
    return dynamo.Table(os.environ["USERS_TABLE"])


def _games_table(dynamo):
    return dynamo.Table(os.environ["GAMES_TABLE"])


def _players_table(dynamo):
    return dynamo.Table(os.environ["GAMEPLAYER_TABLE"])


def _clean_username(value) -> str | None:
    if not isinstance(value, str):
        return None
    cleaned = value.strip().lstrip("@")
    if not cleaned or not _USERNAME_RE.fullmatch(cleaned):
        return None
    return cleaned


def linked_username(player: dict) -> str | None:
    ig = player.get("instagram") if isinstance(player, dict) else None
    if not isinstance(ig, dict) or not ig.get("igsid"):
        return None
    return _clean_username(ig.get("username"))


def _clean_id(value) -> str | None:
    if value is None:
        return None
    cleaned = str(value).strip()
    if not cleaned or not _ID_RE.fullmatch(cleaned):
        return None
    return cleaned


# ---------------- Secret / Meta App Config Storage ----------------

def load_meta_config(*, required: bool = True) -> dict | None:
    """Load Meta App credentials (appId, appSecret, configId, webhookVerifyToken, redirectUri)."""
    store = _credentials_store("META_CREDENTIALS_STORE")
    raw = None
    try:
        if store == "parameter":
            name = os.environ.get("META_PARAMETER_NAME") or f"/stand/{_stage()}/meta"
            resp = boto3.client("ssm").get_parameter(Name=name, WithDecryption=True)
            raw = resp["Parameter"]["Value"]
        else:
            name = os.environ.get("META_SECRET_NAME") or f"stand/{_stage()}/meta"
            resp = boto3.client("secretsmanager").get_secret_value(SecretId=name)
            raw = resp.get("SecretString")
    except ClientError as exc:
        code = (exc.response.get("Error") or {}).get("Code", "")
        if code in ("ResourceNotFoundException", "ParameterNotFound"):
            if required:
                raise InstagramError("InstagramNotConfigured", 503) from None
            return None
        log("instagram_meta_config_load_failed", {"errorCode": code})
        raise InstagramError("InstagramConfigUnavailable", 503) from None

    try:
        parsed = json.loads(raw or "{}")
    except ValueError:
        if required:
            raise InstagramError("InstagramConfigInvalid", 503) from None
        return None
    if not isinstance(parsed, dict):
        if required:
            raise InstagramError("InstagramConfigInvalid", 503)
        return None

    config = {
        "appId": str(parsed.get("appId") or "").strip(),
        "appSecret": str(parsed.get("appSecret") or "").strip(),
        "configId": str(parsed.get("configId") or "").strip(),
        "webhookVerifyToken": str(parsed.get("webhookVerifyToken") or "").strip(),
        "redirectUri": str(parsed.get("redirectUri") or "").strip(),
    }
    if required and not (config["appId"] and config["appSecret"] and config["configId"] and config["redirectUri"]):
        raise InstagramError("InstagramNotConfigured", 503)
    return config


def _save_owner_token(owner_user_id: str, access_token: str) -> dict:
    payload = json.dumps({"accessToken": access_token})
    suffix = secrets.token_hex(12)
    store = _credentials_store("INSTAGRAM_CREDENTIALS_STORE")
    if store == "parameter":
        name = f"/stand/{_stage()}/instagram/{owner_user_id}/{suffix}"
        boto3.client("ssm").put_parameter(Name=name, Value=payload, Type="SecureString", Overwrite=False)
        return {"secretType": "parameter", "parameterName": name}
    name = f"stand/{_stage()}/instagram/{owner_user_id}/{suffix}"
    arn = boto3.client("secretsmanager").create_secret(Name=name, SecretString=payload)["ARN"]
    return {"secretType": "secretsmanager", "secretArn": arn}


def _read_owner_token(conn: dict) -> str:
    if not isinstance(conn, dict):
        raise InstagramError("InstagramNotConnected", 400)
    secret_type = conn.get("secretType") or ("parameter" if conn.get("parameterName") else "secretsmanager")
    try:
        if secret_type == "parameter":
            name = conn.get("parameterName")
            if not name:
                raise InstagramError("InstagramNotConnected", 400)
            raw = boto3.client("ssm").get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]
        else:
            arn = conn.get("secretArn")
            if not arn:
                raise InstagramError("InstagramNotConnected", 400)
            raw = boto3.client("secretsmanager").get_secret_value(SecretId=arn).get("SecretString")
    except ClientError as exc:
        code = (exc.response.get("Error") or {}).get("Code", "")
        log("instagram_owner_token_read_failed", {"errorCode": code})
        if code in ("ResourceNotFoundException", "ParameterNotFound"):
            raise InstagramError("InstagramTokenMissing", 400) from None
        raise InstagramTransientError("InstagramTokenStoreUnavailable") from None

    try:
        data = json.loads(raw or "{}")
    except ValueError as exc:
        raise InstagramError("InstagramTokenInvalid", 500) from exc
    token = data.get("accessToken")
    if not isinstance(token, str) or not token.strip():
        raise InstagramError("InstagramTokenInvalid", 500)
    return token.strip()


def _delete_owner_token(conn: dict | None) -> bool:
    if not isinstance(conn, dict):
        return True
    try:
        if conn.get("parameterName"):
            boto3.client("ssm").delete_parameter(Name=conn["parameterName"])
        elif conn.get("secretArn"):
            boto3.client("secretsmanager").delete_secret(
                SecretId=conn["secretArn"], ForceDeleteWithoutRecovery=True,
            )
        return True
    except ClientError as exc:
        code = (exc.response.get("Error") or {}).get("Code", "")
        if code in ("ResourceNotFoundException", "ParameterNotFound"):
            return True
        log("instagram_owner_token_delete_failed", {"errorCode": code})
        return False


# ---------------- Meta Graph API HTTP Client ----------------

def _graph_request(
    path: str,
    *,
    method: str = "GET",
    params: dict | None = None,
    json_body: dict | None = None,
    access_token: str | None = None,
    timeout: int = DEFAULT_TIMEOUT_SECONDS,
) -> dict:
    """Execute a request strictly against https://graph.facebook.com/v27.0."""
    clean_path = "/" + path.lstrip("/")
    query_params = {k: str(v) for k, v in (params or {}).items() if v is not None}
    headers = {"Accept": "application/json"}
    if access_token:
        headers["Authorization"] = f"Bearer {access_token}"

    data = None
    url = f"{GRAPH_API_BASE}{clean_path}"
    if method.upper() == "GET":
        if query_params:
            url = f"{url}?{urllib.parse.urlencode(query_params)}"
    elif json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    else:
        data = urllib.parse.urlencode(query_params).encode("utf-8")
        headers["Content-Type"] = "application/x-www-form-urlencoded"

    req = urllib.request.Request(url, data=data, headers=headers, method=method.upper())
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = getattr(resp, "status", 200)
            body = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        status = exc.code
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            err_body = json.loads(raw)
        except ValueError:
            err_body = {}
        meta_err = err_body.get("error") if isinstance(err_body, dict) else {}
        meta_code = meta_err.get("code") if isinstance(meta_err, dict) else None
        meta_subcode = meta_err.get("error_subcode") if isinstance(meta_err, dict) else None
        log("instagram_graph_http_error", {
            "path": clean_path, "httpStatus": status, "metaCode": meta_code, "metaSubcode": meta_subcode,
        })
        if status == 429 or status >= 500 or meta_code in (1, 2, 4, 17, 32, 613):
            raise InstagramTransientError("InstagramRateOrServerError", http_status=status) from None
        if meta_code == 190 or status == 401:
            raise InstagramError("InstagramTokenExpired", 401, http_status=status) from None
        if meta_code in (10, 200, 230) or status == 403:
            raise InstagramError("InstagramPermissionDenied", 403, http_status=status) from None
        raise InstagramError("InstagramGraphError", 502, http_status=status) from None
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        log("instagram_graph_network_error", {"path": clean_path, "errorType": type(exc).__name__})
        raise InstagramTransientError("InstagramNetworkError") from None

    try:
        parsed = json.loads(body or "{}")
    except ValueError as exc:
        raise InstagramTransientError("InstagramInvalidResponse", http_status=status) from exc
    if not isinstance(parsed, dict):
        raise InstagramTransientError("InstagramInvalidResponse", http_status=status)
    return parsed


def send_message(dynamo, game, igsid, message):
    conn = get_connection(dynamo, game["ownerUserId"])
    account = game["instagram"]["igAccountId"]
    if not conn or conn.get("status") != "connected" or conn.get("igAccountId") != account:
        raise InstagramError("InstagramAccountDisconnected")
    result = _graph_request(
        f"/{account}/messages", method="POST", access_token=_read_owner_token(conn),
        json_body={"recipient": {"id": igsid}, "message": message},
    )
    if not result.get("message_id"):
        raise InstagramTransientError("InstagramSendUnconfirmed")


def build_oauth_url(config: dict, state: str, redirect_uri: str) -> str:
    query = urllib.parse.urlencode({
        "client_id": config["appId"],
        "config_id": config["configId"],
        "redirect_uri": redirect_uri,
        "response_type": "code",
        "state": state,
        "prompt": "login",
    })
    return f"{OAUTH_DIALOG_URL}?{query}"


def exchange_oauth_code(config: dict, code: str, redirect_uri: str) -> str:
    """Exchange Meta Unified Login authorization code for a System User Access Token."""
    data = _graph_request(
        "/oauth/access_token",
        method="GET",
        params={
            "client_id": config["appId"],
            "client_secret": config["appSecret"],
            "redirect_uri": redirect_uri,
            "code": code,
        },
    )
    token = data.get("access_token")
    if not isinstance(token, str) or not token.strip():
        raise InstagramError("InstagramOAuthExchangeFailed", 502)
    return token.strip()


def fetch_client_business_id(access_token: str) -> str | None:
    data = _graph_request("/me", params={"fields": "client_business_id"}, access_token=access_token)
    cid = data.get("client_business_id")
    return str(cid).strip() if cid else None


def fetch_assigned_accounts(access_token: str) -> list[dict]:
    data = _graph_request(
        "/me/assigned_instagram_accounts",
        params={"fields": "id,username"},
        access_token=access_token,
    )
    raw = data.get("data")
    if not isinstance(raw, list):
        return []
    accounts = []
    seen = set()
    for entry in raw:
        if not isinstance(entry, dict):
            continue
        ig_id = _clean_id(entry.get("id"))
        username = _clean_username(entry.get("username"))
        if not ig_id or ig_id in seen:
            continue
        seen.add(ig_id)
        accounts.append({"id": ig_id, "username": username or ig_id})
    return accounts


def subscribe_account_webhooks(ig_account_id: str, access_token: str) -> bool:
    ig_id = _clean_id(ig_account_id)
    if not ig_id:
        raise InstagramError("InstagramInvalidAccountId", 400)
    data = _graph_request(
        f"/{ig_id}/subscribed_apps",
        method="POST",
        params={"subscribed_fields": SUBSCRIBED_FIELDS},
        access_token=access_token,
    )
    return data.get("success") is True


def fetch_account_profile(ig_account_id: str, access_token: str) -> dict:
    ig_id = _clean_id(ig_account_id)
    if not ig_id:
        raise InstagramError("InstagramInvalidAccountId", 400)
    data = _graph_request(
        f"/{ig_id}",
        params={"fields": "id,username,followers_count"},
        access_token=access_token,
    )
    count = data.get("followers_count")
    followers_count = int(count) if isinstance(count, int) and not isinstance(count, bool) and count >= 0 else None
    return {
        "id": _clean_id(data.get("id")) or ig_id,
        "username": _clean_username(data.get("username")),
        "followersCount": followers_count,
    }


def fetch_user_follow_status(igsid: str, access_token: str) -> dict:
    """Query Meta Graph API for `is_user_follow_business`.

    Only `is_user_follow_business is True` proves the user follows the business account.
    """
    clean_igsid = _clean_id(igsid)
    if not clean_igsid:
        raise InstagramError("InstagramInvalidIgsid", 400)
    data = _graph_request(
        f"/{clean_igsid}",
        params={"fields": "username,is_user_follow_business"},
        access_token=access_token,
    )
    raw_follow = data.get("is_user_follow_business")
    is_following = raw_follow if isinstance(raw_follow, bool) else None
    return {
        "username": _clean_username(data.get("username")),
        "isFollowing": is_following,
    }


# ---------------- Account Connection Helpers ----------------

def get_connection(dynamo, owner_user_id: str) -> dict | None:
    if not owner_user_id:
        return None
    item = _users_table(dynamo).get_item(
        Key={"userId": owner_user_id}, ConsistentRead=True,
    ).get("Item") or {}
    conn = item.get("instagramConnection")
    return conn if isinstance(conn, dict) else None


def public_connection(conn: dict | None, *, configured: bool = True) -> dict:
    if not isinstance(conn, dict):
        return {
            "configured": configured,
            "connected": False,
            "status": "disconnected",
            "igAccountId": None,
            "username": None,
            "accounts": [],
            "webhookSubscribed": False,
            "connectedAt": None,
            "lastError": None,
        }
    status = conn.get("status") or ("connected" if conn.get("igAccountId") else "pending_selection")
    accounts = [
        {"id": a["id"], "username": a.get("username") or a["id"]}
        for a in (conn.get("accounts") or [])
        if isinstance(a, dict) and a.get("id")
    ]
    return {
        "configured": configured,
        "connected": status == "connected" and bool(conn.get("igAccountId")),
        "status": status,
        "igAccountId": conn.get("igAccountId"),
        "username": conn.get("username"),
        "accounts": accounts,
        "webhookSubscribed": bool(conn.get("webhookSubscribed")),
        "connectedAt": conn.get("connectedAt"),
        "lastError": conn.get("lastError"),
    }


def _complete_account_selection(dynamo, owner_user_id: str, conn: dict, access_token: str, account: dict) -> dict:
    ig_id = account["id"]
    username = _clean_username(account.get("username")) or account["id"]
    try:
        profile = fetch_account_profile(ig_id, access_token)
        if profile.get("username"):
            username = profile["username"]
    except InstagramError:
        pass
    webhook_ok = False
    last_error = None
    try:
        webhook_ok = subscribe_account_webhooks(ig_id, access_token)
    except InstagramError as exc:
        last_error = exc.code
        log("instagram_webhook_subscribe_failed", {"ownerUserId": owner_user_id, "code": exc.code})

    now = _iso_now()
    updated = {
        **conn,
        "status": "connected",
        "igAccountId": ig_id,
        "username": username,
        "webhookSubscribed": webhook_ok,
        "connectedAt": conn.get("connectedAt") or now,
        "updatedAt": now,
        "lastError": last_error,
    }
    _users_table(dynamo).update_item(
        Key={"userId": owner_user_id},
        UpdateExpression="SET instagramConnection = :conn, updatedAt = :now",
        ExpressionAttributeValues={":conn": updated, ":now": now},
    )
    return updated


def handle_account(event: dict, method: str, dynamo):
    """Handle admin endpoints:
    - GET /v2/instagram
    - POST /v2/instagram/connect (action=start | action=callback)
    - PUT /v2/instagram (select igAccountId)
    - DELETE /v2/instagram
    """
    owner_user_id = (_get_claims(event).get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"ok": False, "error": "Unauthorized"})

    path = (
        event.get("rawPath")
        or event.get("path")
        or ((event.get("requestContext") or {}).get("http") or {}).get("path")
        or ""
    ).rstrip("/")

    try:
        if method == "GET" and path.endswith("/v2/instagram"):
            cfg = load_meta_config(required=False)
            configured = bool(cfg and cfg.get("appId") and cfg.get("appSecret") and cfg.get("configId") and cfg.get("redirectUri"))
            conn = get_connection(dynamo, owner_user_id)
            return _resp(200, {"ok": True, "connection": public_connection(conn, configured=configured)})

        if method == "POST" and path.endswith("/v2/instagram/connect"):
            body = _read_json_body(event)
            if not isinstance(body, dict):
                return _resp(400, {"ok": False, "error": "InvalidJson"})
            config = load_meta_config(required=True)

            # Complete OAuth callback when code + state are provided.
            code = body.get("code")
            state = body.get("state")
            if code is not None or state is not None:
                if not isinstance(code, str) or not code.strip() or not isinstance(state, str) or not _STATE_RE.fullmatch(state.strip()):
                    return _resp(400, {"ok": False, "error": "InvalidOAuthCallback"})
                state = state.strip()
                vtable = _verification_table(dynamo)
                try:
                    consumed = vtable.delete_item(
                        Key={"id": f"ig_oauth#{state}"},
                        ConditionExpression="ownerUserId = :owner AND expiresAt >= :now",
                        ExpressionAttributeValues={":owner": owner_user_id, ":now": int(time.time())},
                        ReturnValues="ALL_OLD",
                    ).get("Attributes")
                except ClientError as exc:
                    if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                        return _resp(400, {"ok": False, "error": "InvalidOrExpiredOAuthState"})
                    raise
                if not consumed:
                    return _resp(400, {"ok": False, "error": "InvalidOrExpiredOAuthState"})

                redirect_uri = consumed.get("redirectUri")
                if not isinstance(redirect_uri, str) or not redirect_uri.strip():
                    return _resp(400, {"ok": False, "error": "InvalidOAuthState"})
                access_token = exchange_oauth_code(config, code.strip(), redirect_uri)
                client_business_id = None
                try:
                    client_business_id = fetch_client_business_id(access_token)
                except InstagramError:
                    pass
                accounts = fetch_assigned_accounts(access_token)
                if not accounts:
                    return _resp(400, {"ok": False, "error": "NoInstagramProfessionalAccount"})

                previous = get_connection(dynamo, owner_user_id)
                secret_ref = _save_owner_token(owner_user_id, access_token)
                now = _iso_now()
                base_conn = {
                    **secret_ref,
                    "status": "pending_selection" if len(accounts) > 1 else "connected",
                    "igAccountId": None,
                    "username": None,
                    "clientBusinessId": client_business_id,
                    "accounts": accounts,
                    "webhookSubscribed": False,
                    "connectedAt": now,
                    "updatedAt": now,
                    "lastError": None,
                }
                if len(accounts) == 1:
                    saved_conn = _complete_account_selection(dynamo, owner_user_id, base_conn, access_token, accounts[0])
                else:
                    _users_table(dynamo).update_item(
                        Key={"userId": owner_user_id},
                        UpdateExpression="SET instagramConnection = :conn, updatedAt = :now",
                        ExpressionAttributeValues={":conn": base_conn, ":now": now},
                    )
                    saved_conn = base_conn

                cleanup_ok = _delete_owner_token(previous)
                resp_payload = {"ok": True, "connection": public_connection(saved_conn, configured=True)}
                if not cleanup_ok:
                    resp_payload["warning"] = "InstagramSecretCleanupRequired"
                return _resp(200, resp_payload)

            # Otherwise start OAuth: issue single-use state token and return Meta Unified Login URL.
            state_token = secrets.token_urlsafe(32)
            now_ts = int(time.time())
            _verification_table(dynamo).put_item(Item={
                "id": f"ig_oauth#{state_token}",
                "kind": "ig_oauth_state",
                "ownerUserId": owner_user_id,
                "redirectUri": config["redirectUri"],
                "createdAt": _iso_now(),
                "expiresAt": now_ts + OAUTH_STATE_TTL_SECONDS,
            })
            authorize_url = build_oauth_url(config, state_token, config["redirectUri"])
            return _resp(200, {"ok": True, "authorizeUrl": authorize_url})

        if method == "PUT" and path.endswith("/v2/instagram"):
            body = _read_json_body(event)
            if not isinstance(body, dict):
                return _resp(400, {"ok": False, "error": "InvalidJson"})
            ig_id = _clean_id(body.get("igAccountId"))
            if not ig_id:
                return _resp(400, {"ok": False, "error": "InvalidInstagramAccountId"})
            conn = get_connection(dynamo, owner_user_id)
            if not conn:
                return _resp(400, {"ok": False, "error": "InstagramNotConnected"})
            match = next((a for a in (conn.get("accounts") or []) if isinstance(a, dict) and a.get("id") == ig_id), None)
            if not match:
                return _resp(400, {"ok": False, "error": "InstagramAccountNotAssigned"})
            access_token = _read_owner_token(conn)
            saved = _complete_account_selection(dynamo, owner_user_id, conn, access_token, match)
            return _resp(200, {"ok": True, "connection": public_connection(saved, configured=True)})

        if method == "DELETE" and path.endswith("/v2/instagram"):
            previous = get_connection(dynamo, owner_user_id)
            _users_table(dynamo).update_item(
                Key={"userId": owner_user_id},
                UpdateExpression="REMOVE instagramConnection SET updatedAt = :now",
                ExpressionAttributeValues={":now": _iso_now()},
            )
            cleanup_ok = _delete_owner_token(previous)
            payload = {"ok": True, "connection": public_connection(None, configured=True)}
            if not cleanup_ok:
                payload["warning"] = "InstagramSecretCleanupRequired"
            return _resp(200, payload)

        return _resp(405, {"ok": False, "error": f"Method {method} not allowed"})
    except InstagramError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})


# ---------------- Event Activation & Follower Counts ----------------

def dm_enabled(game):
    test_game = os.environ.get("STACK_INSTAGRAM_DM_TEST_GAME")
    global_instagram = ((game.get("prizeNotification") or {}).get("instagram") is True
                        or (game.get("instagram") or {}).get("dmDeliveryEnabled") is True)
    return ((game.get("gameType") in ATTEMPT_GAMES or global_instagram)
            and os.environ.get("STACK_INSTAGRAM_DM_ENABLED") == "true"
            and (not test_game or game.get("gameId") == test_game))


def claim_buttons_enabled(game):
    return dm_enabled(game) and os.environ.get("STACK_INSTAGRAM_CLAIM_BUTTON_ENABLED") == "true"


def raffle_enabled(game):
    return bool(game.get("raffleInstagramEnabledAt") and dm_enabled(game)
                and (game.get("prizeNotification") or {}).get("instagram") is True
                and (game.get("instagram") or {}).get("enabled"))


def raffle_requires_follow(game):
    program = game.get("rewardProgram")
    rules = program.get("rules") if isinstance(program, dict) else None
    if isinstance(rules, list):
        raffle_rules = [rule for rule in rules if isinstance(rule, dict) and rule.get("condition") == "raffle"]
        if raffle_rules:
            return any(rule.get("instagramFollowRequired") is True for rule in raffle_rules)
    catalog = game.get("prizeCatalog")
    raffle = catalog.get("raffle") if isinstance(catalog, dict) else None
    return isinstance(raffle, dict) and raffle.get("instagramFollowRequired") is True


def raffle_enrolled(game, player):
    """Determine enrollment only; live following and other event rules still apply."""
    activated = _parse_iso(game.get("raffleInstagramEnabledAt"))
    if not activated or activated.utcoffset() is None:
        return False
    meta = game.get("instagram") if isinstance(game.get("instagram"), dict) else {}
    account = meta.get("igAccountId")
    linked = player.get("instagram") if isinstance(player.get("instagram"), dict) else {}
    if (not account or not linked.get("igsid") or linked.get("igAccountId") != account
            or linked.get("followStatus") == "conflict"):
        return False
    enrollment = player.get("raffleEnrollment") if isinstance(player.get("raffleEnrollment"), dict) else {}
    if (enrollment.get("igAccountId") == account and enrollment.get("igsid") == linked["igsid"]
            and enrollment.get("enrolledAt")):
        return True
    verified = _parse_iso(linked.get("firstVerifiedAt") or linked.get("verifiedAt"))
    return bool(verified and verified.utcoffset() is not None and verified <= activated)


def raffle_message_window_open(dynamo, game, player):
    """Only a recent user message or postback proves a usable messaging window."""
    meta = game.get("instagram") if isinstance(game.get("instagram"), dict) else {}
    linked = player.get("instagram") if isinstance(player.get("instagram"), dict) else {}
    account, igsid = meta.get("igAccountId"), linked.get("igsid")
    if not account or not igsid or linked.get("igAccountId") != account or linked.get("followStatus") == "conflict":
        return False
    chat = _verification_table(dynamo).get_item(
        Key={"id": f"ig_chat#{account}#{igsid}"}, ConsistentRead=True,
    ).get("Item") or {}
    timestamp = _as_int(chat.get("midAt"))
    if not timestamp or chat.get("intent") not in ("prize", "raffle"):
        return False
    age = time.time() - timestamp / 1000
    return 0 <= age < CHAT_WINDOW_SECONDS - 60


def event_requires_instagram(game: dict | None) -> bool:
    if not isinstance(game, dict):
        return False
    if (game.get("prizeNotification") or {}).get("instagram") is True:
        return True
    catalog = game.get("prizeCatalog")
    if isinstance(catalog, dict) and any(
        isinstance(prize, dict) and prize.get("deliveryChannel") == "instagram"
        for prize in catalog.values()
    ):
        return True
    program = game.get("rewardProgram")
    if not isinstance(program, dict):
        return False
    rules = program.get("rules")
    if not isinstance(rules, list):
        return False
    return any(
        isinstance(rule, dict) and (
            rule.get("requireInstagramFollow") is True
            or any(
                isinstance(allocation, dict) and allocation.get("deliveryChannel") == "instagram"
                for group in rule.get("groups", []) if isinstance(group, dict)
                for allocation in group.get("allocations", [])
            )
        )
        for rule in rules
    )


def _cached_followers_count(dynamo, ig_account_id: str, access_token: str, *, allow_cache: bool = True) -> dict:
    """Return {followersCount: int | None, fetchedAt: str, status: 'ok' | 'unavailable'}."""
    now_ts = int(time.time())
    vtable = None
    cache_key = f"ig_followers#{ig_account_id}"
    try:
        vtable = _verification_table(dynamo)
        if allow_cache:
            cached = vtable.get_item(Key={"id": cache_key}).get("Item")
            if cached and _as_int(cached.get("expiresAt")) and int(cached["expiresAt"]) > now_ts:
                count = _as_int(cached.get("followersCount"))
                if count is not None:
                    return {
                        "followersCount": count,
                        "fetchedAt": cached.get("fetchedAt"),
                        "status": "ok",
                        "cached": True,
                    }
    except Exception:
        vtable = None

    try:
        profile = fetch_account_profile(ig_account_id, access_token)
        count = profile.get("followersCount")
        if count is None:
            return {"followersCount": None, "fetchedAt": _iso_now(), "status": "unavailable", "cached": False}
        now_iso = _iso_now()
        if vtable is not None:
            try:
                vtable.put_item(Item={
                    "id": cache_key,
                    "kind": "ig_followers_cache",
                    "igAccountId": ig_account_id,
                    "followersCount": count,
                    "fetchedAt": now_iso,
                    "expiresAt": now_ts + FOLLOWER_CACHE_TTL_SECONDS,
                })
            except Exception:
                pass
        return {"followersCount": count, "fetchedAt": now_iso, "status": "ok", "cached": False}
    except InstagramError as exc:
        log("instagram_followers_fetch_failed", {"igAccountId": ig_account_id, "code": exc.code})
        return {"followersCount": None, "fetchedAt": _iso_now(), "status": "unavailable", "error": exc.code, "cached": False}


def prepare_event_activation(dynamo, game: dict, *, connection=None) -> dict:
    """Validate owner's connected IG account and prepare the event's `instagram` tracking map.

    Preserves the original `initialFollowersCount` / `activatedAt` if already activated for the same account.
    """
    owner_user_id = game.get("ownerUserId")
    conn = connection if connection is not None else get_connection(dynamo, owner_user_id)
    if not conn or conn.get("status") != "connected" or not conn.get("igAccountId") or not conn.get("username"):
        raise InstagramError("InstagramNotConnected", 400)

    ig_id = conn["igAccountId"]
    username = conn["username"]
    existing = game.get("instagram") if isinstance(game.get("instagram"), dict) else None
    if existing and existing.get("enabled") and existing.get("igAccountId") == ig_id:
        if existing.get("username") != username:
            return {**existing, "username": username}
        return existing

    now_iso = _iso_now()
    initial_count = None
    initial_status = "unavailable"
    try:
        token = _read_owner_token(conn)
        result = _cached_followers_count(dynamo, ig_id, token, allow_cache=False)
        initial_count = result.get("followersCount")
        initial_status = result.get("status") or "unavailable"
    except InstagramError as exc:
        log("instagram_initial_followers_unavailable", {"gameId": game.get("gameId"), "code": exc.code})

    return {
        "enabled": True,
        "igAccountId": ig_id,
        "username": username,
        "activatedAt": now_iso,
        "initialFollowersCount": initial_count,
        "initialFollowersStatus": initial_status,
        "initialFollowersAt": now_iso,
    }


def capture_close_followers(dynamo, game: dict) -> dict | None:
    """Best-effort capture of final follower count when an event closes. Never raises."""
    if not isinstance(game, dict):
        return None
    ig_meta = game.get("instagram")
    if not isinstance(ig_meta, dict) or not ig_meta.get("enabled"):
        return None
    if ig_meta.get("finalFollowersAt"):
        return ig_meta

    ig_id = ig_meta.get("igAccountId")
    owner_user_id = game.get("ownerUserId")
    now_iso = _iso_now()
    final_count = None
    final_status = "unavailable"
    try:
        conn = get_connection(dynamo, owner_user_id)
        if conn and conn.get("igAccountId") == ig_id:
            token = _read_owner_token(conn)
            result = _cached_followers_count(dynamo, ig_id, token, allow_cache=False)
            final_count = result.get("followersCount")
            final_status = result.get("status") or "unavailable"
    except Exception as exc:
        log("instagram_close_followers_failed", {"gameId": game.get("gameId"), "error": str(exc)})

    updated = {
        **ig_meta,
        "finalFollowersCount": final_count,
        "finalFollowersStatus": final_status,
        "finalFollowersAt": now_iso,
    }
    try:
        _games_table(dynamo).update_item(
            Key={"gameId": game["gameId"]},
            UpdateExpression="SET instagram = :ig",
            ExpressionAttributeValues={":ig": updated},
        )
    except Exception as exc:
        log("instagram_close_followers_persist_failed", {"gameId": game.get("gameId"), "error": str(exc)})
    return updated


# ---------------- Participant Linking, Webhook & Follow Verification ----------------

def build_ig_me_url(username: str, ref: str) -> str:
    clean = _clean_username(username)
    if not clean:
        raise InstagramError("InstagramUsernameUnavailable", 400)
    return f"https://ig.me/m/{clean}?{urllib.parse.urlencode({'ref': ref})}"


def public_game_instagram(game: dict | None) -> dict | None:
    if not isinstance(game, dict) or not event_requires_instagram(game):
        return None
    ig_meta = game.get("instagram")
    if not isinstance(ig_meta, dict) or not ig_meta.get("enabled") or not ig_meta.get("username"):
        return None
    return {
        "required": True,
        "username": ig_meta["username"],
    }


def public_player_instagram(game: dict | None, player: dict | None) -> dict | None:
    ig_meta = game.get("instagram") if isinstance(game, dict) else None
    if not isinstance(ig_meta, dict) or not ig_meta.get("enabled") or not ig_meta.get("username"):
        return None
    promo = {"username": ig_meta["username"]}
    p_ig = player.get("instagram") if isinstance(player, dict) and isinstance(player.get("instagram"), dict) else {}
    ref = p_ig.get("ref")
    chat_url = build_ig_me_url(promo["username"], ref) if isinstance(ref, str) and ref else None
    status = p_ig.get("followStatus") or ("linked_unverified" if p_ig.get("igsid") else "not_linked")
    return {
        "required": True,
        "username": promo["username"],
        "status": status,
        "isFollowing": p_ig.get("isFollowing") if isinstance(p_ig.get("isFollowing"), bool) else None,
        "linked": bool(p_ig.get("igsid")),
        "igUsername": p_ig.get("username"),
        "chatUrl": chat_url,
        "verifiedAt": p_ig.get("verifiedAt"),
        "checkedAt": p_ig.get("checkedAt"),
        **({"claimButtonEnabled": True} if claim_buttons_enabled(game) else {}),
    }


def create_participant_link(dynamo, game: dict, player: dict, *, purpose: str = "prize") -> dict:
    """Create or reuse an opaque referral link `https://ig.me/m/<username>?ref=<ref>` for a participant."""
    if purpose not in ("prize", "raffle") or (purpose == "raffle" and not raffle_enabled(game)):
        raise InstagramError("InstagramNotEnabledForGame", 400)
    promo = public_player_instagram(game, player)
    if not promo:
        raise InstagramError("InstagramNotEnabledForGame", 400)
    ig_meta = game["instagram"]
    ig_account_id = ig_meta["igAccountId"]
    game_id = game["gameId"]
    player_id = int(player["playerId"])

    p_ig = player.get("instagram") if isinstance(player.get("instagram"), dict) else {}
    ref_field = "raffleRef" if purpose == "raffle" else "ref"
    ref = p_ig.get(ref_field) if isinstance(p_ig.get(ref_field), str) and p_ig.get(ref_field) else None
    now_ts = int(time.time())
    vtable = _verification_table(dynamo)

    if ref:
        existing_ref = vtable.get_item(Key={"id": f"ig_ref#{ref}"}).get("Item")
        if (
            not existing_ref
            or existing_ref.get("gameId") != game_id
            or _as_int(existing_ref.get("playerId")) != player_id
            or existing_ref.get("igAccountId") != ig_account_id
            or existing_ref.get("purpose", "prize") != purpose
            or (_as_int(existing_ref.get("expiresAt")) or 0) <= now_ts + 3600
        ):
            ref = None

    if not ref:
        ref = secrets.token_urlsafe(24)
        now_iso = _iso_now()
        vtable.put_item(Item={
            "id": f"ig_ref#{ref}",
            "kind": "ig_participant_ref",
            "gameId": game_id,
            "playerId": player_id,
            "igAccountId": ig_account_id,
            "ownerUserId": game.get("ownerUserId"),
            **({"purpose": "raffle"} if purpose == "raffle" else {}),
            "createdAt": now_iso,
            "expiresAt": now_ts + REF_TOKEN_TTL_SECONDS,
        })
        next_ig = {
            **p_ig,
            ref_field: ref,
            "igAccountId": ig_account_id,
            "followStatus": p_ig.get("followStatus") or "not_linked",
        }
        try:
            _players_table(dynamo).update_item(
                Key={"gameId": game_id, "playerId": player_id},
                UpdateExpression="SET instagram = :ig",
                ConditionExpression="attribute_exists(playerId) AND " + (
                    "instagram = :previous" if "instagram" in player else "attribute_not_exists(instagram)"),
                ExpressionAttributeValues={":ig": next_ig, **({":previous": player["instagram"]} if "instagram" in player else {})},
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            current = _players_table(dynamo).get_item(
                Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True,
            ).get("Item")
            latest = (current or {}).get("instagram") or {}
            if (latest.get("igAccountId") != ig_account_id or not latest.get(ref_field)
                    or latest[ref_field] == p_ig.get(ref_field)):
                raise InstagramError("InstagramLinkChanged", 409) from exc
            if purpose == "raffle":
                return {"ok": True, "chatUrl": build_ig_me_url(promo["username"], latest[ref_field])}
            return {"ok": True, "instagram": public_player_instagram(game, current)}
        player = {**player, "instagram": next_ig}

    if purpose == "raffle":
        return {"ok": True, "chatUrl": build_ig_me_url(promo["username"], ref)}
    state = public_player_instagram(game, player)
    return {
        "ok": True,
        "instagram": state,
    }


def _claim_igsid_for_event(dynamo, game_id: str, ig_account_id: str, igsid: str, player_id: int) -> bool:
    """Ensure one Instagram identity (`igsid`) cannot satisfy follow verification for multiple players in one event."""
    vtable = _verification_table(dynamo)
    claim_id = f"ig_claim#{game_id}#{ig_account_id}#{igsid}"
    try:
        vtable.put_item(
            Item={
                "id": claim_id,
                "kind": "ig_event_claim",
                "gameId": game_id,
                "igAccountId": ig_account_id,
                "igsid": igsid,
                "playerId": int(player_id),
                "createdAt": _iso_now(),
            },
            ConditionExpression="attribute_not_exists(id) OR playerId = :pid",
            ExpressionAttributeValues={":pid": int(player_id)},
        )
        return True
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return False
        raise


def _persist_player_instagram(dynamo, game_id: str, player_id: int, ig_state: dict, *, expected=None):
    kwargs = {}
    if expected is not None:
        kwargs = {"ConditionExpression": "instagram = :previous",
                  "ExpressionAttributeValues": {":ig": ig_state, ":previous": expected}}
    else:
        kwargs = {"ExpressionAttributeValues": {":ig": ig_state}}
    try:
        _players_table(dynamo).update_item(
            Key={"gameId": game_id, "playerId": int(player_id)},
            UpdateExpression="SET instagram = :ig", **kwargs,
        )
    except ClientError as exc:
        if expected is not None and exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            raise InstagramTransientError("InstagramStateChanged") from exc
        raise


def refresh_linked_username(dynamo, game, player):
    linked = player.get("instagram") if isinstance(player.get("instagram"), dict) else {}
    account = (game.get("instagram") or {}).get("igAccountId")
    if linked_username(player) or not linked.get("igsid") or not account or linked.get("igAccountId") != account:
        return
    conn = get_connection(dynamo, game.get("ownerUserId"))
    if not conn or conn.get("status") != "connected" or conn.get("igAccountId") != account:
        return
    result = fetch_user_follow_status(linked["igsid"], _read_owner_token(conn))
    if result.get("username"):
        _persist_player_instagram(dynamo, game["gameId"], player["playerId"],
                                  {**linked, "username": result["username"]}, expected=linked)


def verify_player_follow(
    dynamo,
    game: dict,
    player: dict,
    *,
    force_live: bool = True,
) -> dict:
    """Verify whether a participant follows the event's Instagram account via Graph API.

    Returns dict: {
      "eligible": bool,
      "status": "not_linked" | "following" | "not_following" | "conflict" | "no_consent" | "account_disconnected",
      "isFollowing": bool | None,
      "verifiedAt": str | None,
      "checkedAt": str | None,
      "igUsername": str | None,
    }
    Raises InstagramTransientError on retryable Meta API/network failures.
    """
    ig_meta = game.get("instagram") if isinstance(game.get("instagram"), dict) else None
    if not ig_meta or not ig_meta.get("enabled") or not ig_meta.get("igAccountId"):
        return {
            "eligible": False,
            "status": "account_disconnected",
            "isFollowing": None,
            "verifiedAt": None,
            "checkedAt": _iso_now(),
            "igUsername": None,
        }

    game_id = game["gameId"]
    player_id = int(player["playerId"])
    ig_account_id = ig_meta["igAccountId"]
    p_ig = dict(player.get("instagram") or {}) if isinstance(player.get("instagram"), dict) else {}
    igsid = _clean_id(p_ig.get("igsid"))
    if not igsid:
        return {
            "eligible": False,
            "status": "not_linked",
            "isFollowing": None,
            "verifiedAt": None,
            "checkedAt": _iso_now(),
            "igUsername": None,
        }

    if p_ig.get("followStatus") == "conflict" or not _claim_igsid_for_event(dynamo, game_id, ig_account_id, igsid, player_id):
        now_iso = _iso_now()
        next_ig = {
            **p_ig,
            "followStatus": "conflict",
            "isFollowing": False,
            "checkedAt": now_iso,
            "lastError": "InstagramIdentityConflict",
        }
        _persist_player_instagram(dynamo, game_id, player_id, next_ig, expected=p_ig)
        return {
            "eligible": False,
            "status": "conflict",
            "isFollowing": False,
            "verifiedAt": None,
            "checkedAt": now_iso,
            "igUsername": p_ig.get("username"),
        }

    # Short cooldown for manual participant polling to prevent Meta API spam.
    if not force_live and p_ig.get("checkedAt"):
        parsed_checked = _parse_iso(p_ig["checkedAt"])
        checked_epoch = parsed_checked.timestamp() if parsed_checked else 0
        if p_ig.get("followStatus") in ("following", "not_following") and (time.time() - checked_epoch) < CHECK_COOLDOWN_SECONDS:
            return {
                "eligible": p_ig.get("isFollowing") is True and p_ig.get("followStatus") == "following",
                "status": p_ig["followStatus"],
                "isFollowing": p_ig.get("isFollowing"),
                "verifiedAt": p_ig.get("verifiedAt"),
                "checkedAt": p_ig.get("checkedAt"),
                "igUsername": p_ig.get("username"),
            }

    conn = get_connection(dynamo, game.get("ownerUserId"))
    if not conn or conn.get("status") != "connected" or conn.get("igAccountId") != ig_account_id:
        return {
            "eligible": False,
            "status": "account_disconnected",
            "isFollowing": None,
            "verifiedAt": p_ig.get("verifiedAt"),
            "checkedAt": _iso_now(),
            "igUsername": p_ig.get("username"),
        }

    try:
        access_token = _read_owner_token(conn)
        result = fetch_user_follow_status(igsid, access_token)
    except InstagramTransientError:
        raise
    except InstagramError as exc:
        now_iso = _iso_now()
        status = "no_consent" if exc.code == "InstagramPermissionDenied" else "account_disconnected"
        next_ig = {
            **p_ig,
            "followStatus": status,
            "isFollowing": None,
            "checkedAt": now_iso,
            "lastError": exc.code,
        }
        _persist_player_instagram(dynamo, game_id, player_id, next_ig, expected=p_ig)
        return {
            "eligible": False,
            "status": status,
            "isFollowing": next_ig["isFollowing"],
            "verifiedAt": p_ig.get("verifiedAt"),
            "checkedAt": now_iso,
            "igUsername": p_ig.get("username"),
        }

    now_iso = _iso_now()
    is_following = result.get("isFollowing") is True
    ig_username = result.get("username") or p_ig.get("username")
    if result.get("isFollowing") is None:
        follow_status = "no_consent"
    else:
        follow_status = "following" if is_following else "not_following"

    next_ig = {
        **p_ig,
        "igAccountId": ig_account_id,
        "igsid": igsid,
        "username": ig_username,
        "followStatus": follow_status,
        "isFollowing": is_following if result.get("isFollowing") is not None else None,
        "checkedAt": now_iso,
        "lastError": None,
    }
    if is_following:
        next_ig["firstVerifiedAt"] = p_ig.get("firstVerifiedAt") or p_ig.get("verifiedAt") or now_iso
        next_ig["verifiedAt"] = now_iso
    _persist_player_instagram(dynamo, game_id, player_id, next_ig, expected=p_ig)
    return {
        "eligible": is_following,
        "status": follow_status,
        "isFollowing": next_ig["isFollowing"],
        "verifiedAt": next_ig.get("verifiedAt"),
        "checkedAt": now_iso,
        "igUsername": ig_username,
    }


# ---------------- Webhook Signature & Payload Processing ----------------

def verify_webhook_signature(raw_body: bytes, signature_header: str | None, app_secret: str) -> bool:
    if not app_secret or not signature_header or not isinstance(signature_header, str):
        return False
    prefix = "sha256="
    if not signature_header.startswith(prefix):
        return False
    provided = signature_header[len(prefix):].strip().lower()
    expected = hmac.new(app_secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest().lower()
    return hmac.compare_digest(provided, expected)


def _messaging_events(payload: dict) -> list[dict]:
    """Keep only referrals and explicit prize actions, never inbox text."""
    if not isinstance(payload, dict):
        return []
    entries = payload.get("entry")
    if not isinstance(entries, list):
        return []
    events = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        entry_id = _clean_id(entry.get("id"))
        if not entry_id:
            continue
        messaging = entry.get("messaging")
        if not isinstance(messaging, list):
            continue
        for item in messaging:
            if not isinstance(item, dict):
                continue
            sender = item.get("sender")
            igsid = _clean_id(sender.get("id")) if isinstance(sender, dict) else None
            if not igsid:
                continue
            recipient = item.get("recipient")
            if recipient is not None and (
                not isinstance(recipient, dict) or _clean_id(recipient.get("id")) != entry_id
            ):
                continue
            # Ignore echo messages sent by the business account itself.
            if isinstance(item.get("message"), dict) and item["message"].get("is_echo") is True:
                continue
            if entry_id and igsid == entry_id:
                continue
            message = item.get("message") if isinstance(item.get("message"), dict) else {}
            postback = item.get("postback") if isinstance(item.get("postback"), dict) else {}
            referral = item.get("referral") or message.get("referral") or postback.get("referral")
            ref = referral.get("ref") if isinstance(referral, dict) else None
            if referral is not None and (not isinstance(ref, str) or not _STATE_RE.fullmatch(ref)):
                continue
            ev = {"entryId": entry_id, "igsid": igsid, "ref": ref}
            if os.environ.get("STACK_INSTAGRAM_DM_ENABLED") == "true":
                reply = message.get("quick_reply")
                value = reply.get("payload") if isinstance(reply, dict) else None
                if value is None:
                    value = postback.get("payload")
                retry = isinstance(value, str) and value.startswith("stand_follow:")
                buttons = os.environ.get("STACK_INSTAGRAM_CLAIM_BUTTON_ENABLED") == "true"
                claim_prompt = buttons and isinstance(value, str) and value.startswith("stand_claim:")
                claim = buttons and (value == "stand_claim" or claim_prompt)
                keyword = str(message.get("text") or "").strip().upper() == "PREMIO"
                raffle_prompt = isinstance(value, str) and value.startswith("stand_raffle:")
                raffle = value == "stand_raffle" or raffle_prompt or str(message.get("text") or "").strip().upper() == "SORTEO"
                mid = message.get("mid") or postback.get("mid")
                timestamp = _as_int(item.get("timestamp"))
                recent = bool(timestamp) and -30000 <= time.time() * 1000 - timestamp < 600000
                # Anything else a player types gets a short guide (throttled when processed).
                if (buttons and recent and not ref and value is None and message and not message.get("is_deleted")
                        and not (keyword or raffle) and isinstance(mid, str) and mid):
                    ev.update(timestamp=timestamp, mid=mid, help=True)
                if (ref or keyword or retry or claim or raffle) and recent:
                    ev["timestamp"] = timestamp
                    if (keyword or retry or claim or raffle) and isinstance(mid, str) and mid:
                        ev["mid"] = mid
                        ev["intent"] = "raffle" if raffle else "prize"
                        if retry:
                            ev["retry"] = value.removeprefix("stand_follow:")
                        elif claim_prompt:
                            ev["claimPrompt"] = value.removeprefix("stand_claim:")
                        elif raffle_prompt:
                            ev["rafflePrompt"] = value.removeprefix("stand_raffle:")
                    if (ref and not message and not postback
                            and referral.get("source") in ("SHORTLINK", "SHORTLINKS")
                            and referral.get("type") == "OPEN_THREAD"):
                        ev["openThread"] = True
            if ref or ev.get("mid"):
                events.append(ev)
    return events


def _match_chat(table, ev):
    """Instagram may send OPEN_THREAD separately, even after the message."""
    if "timestamp" not in ev:
        return ev
    if ev.get("help"):
        chat = table.get_item(Key={"id": f"ig_chat#{ev['entryId']}#{ev['igsid']}"}, ConsistentRead=True).get("Item")
        return {**ev, "ref": chat["ref"]} if chat and chat.get("ref") else None
    if "retry" in ev or "claimPrompt" in ev or "rafflePrompt" in ev:
        token = ev.get("retry") if "retry" in ev else ev.get("claimPrompt", ev.get("rafflePrompt"))
        if not _STATE_RE.fullmatch(token):
            return None
        prompt = table.get_item(Key={"id": "ig_prompt#" + token}, ConsistentRead=True).get("Item")
        action = "claim" if "claimPrompt" in ev else "raffle" if "rafflePrompt" in ev else "follow"
        if (not prompt or prompt["expiresAt"] <= time.time() or prompt["igsid"] != ev["igsid"]
                or prompt["igAccountId"] != ev["entryId"] or prompt.get("action", "follow") != action):
            return None
        return {**ev, "ref": prompt["ref"], **({"awardIds": prompt["awardIds"]} if action != "raffle" else {})}

    key = {"id": f"ig_chat#{ev['entryId']}#{ev['igsid']}"}
    # Save each half independently. Conditional timestamps prevent old webhook
    # deliveries from replacing a more recent conversation.
    for field in ("ref", "mid"):
        if not ev.get(field):
            continue
        names = {"#field": field, "#at": field + "At"}
        values = {":value": ev[field], ":at": ev["timestamp"],
                  ":ttl": int(time.time()) + CHAT_WINDOW_SECONDS + 300}
        update = "SET #field = :value, #at = :at, expiresAt = :ttl"
        if field == "mid":
            names["#intent"] = "intent"
            values[":intent"] = ev["intent"]
            update += ", #intent = :intent"
        try:
            table.update_item(
                Key=key, UpdateExpression=update,
                ConditionExpression="attribute_not_exists(#at) OR #at <= :at",
                ExpressionAttributeNames=names, ExpressionAttributeValues=values,
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            return None
    chat = table.get_item(Key=key, ConsistentRead=True)["Item"]
    if (chat.get("mid") and chat.get("ref") and chat.get("intent") in ("prize", "raffle")
            and 0 <= chat["midAt"] - chat["refAt"] <= 600000
            and chat["midAt"] >= time.time() * 1000 - 600000):
        return {**ev, "ref": chat["ref"], "mid": chat["mid"], "intent": chat.get("intent"),
                "timestamp": int(chat["midAt"])}
    return ev if ev["ref"] and not ev.get("mid") else None


def _claim_help(table, ev) -> bool:
    """At most one automatic guide per chat and day."""
    try:
        table.update_item(
            Key={"id": f"ig_chat#{ev['entryId']}#{ev['igsid']}"}, UpdateExpression="SET #at = :at",
            ConditionExpression="attribute_not_exists(#at) OR #at <= :cutoff",
            ExpressionAttributeNames={"#at": "helpAt"},
            ExpressionAttributeValues={":at": ev["timestamp"], ":cutoff": ev["timestamp"] - CHAT_WINDOW_SECONDS * 1000},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        return False
    return True


def _queue_claim(dynamo, ev, game_id, player_id, awards, *, prompt=False):
    from stand_common import rewards as stack_prizes
    identity = (f"{ev['entryId']}:{ev['igsid']}:{ev['ref']}:{ev['timestamp']}" if prompt
                else f"{ev['entryId']}:{ev['mid']}")
    digest = hashlib.sha256(identity.encode()).hexdigest()
    job = {
        "gameId": game_id, "id": ("ig_prompt#" if prompt else "ig#") + digest, "kind": "instagram_claim",
        "playerId": player_id, "ref": ev["ref"], "igsid": ev["igsid"], "igAccountId": ev["entryId"],
        "awardIds": awards, "expiresAt": ev["timestamp"] // 1000 + 24 * 3600,
        "work": "instagram_claim", "dueAt": 0, "attempts": 0, "createdAt": _iso_now(),
        **({"action": "prompt"} if prompt else {}),
        **({"help": True} if ev.get("help") else {}),
    }
    try:
        stack_prizes.task_table(dynamo).put_item(Item=job, ConditionExpression="attribute_not_exists(id)")
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        return
    stack_prizes.enqueue(job)


def _queue_raffle(dynamo, ev, game_id, player_id, *, prompt=False):
    from stand_common import rewards as stack_prizes
    identity = (f"{ev['entryId']}:{ev['igsid']}:{ev['ref']}:{ev['timestamp']}" if prompt
                else f"{ev['entryId']}:{ev['mid']}")
    digest = hashlib.sha256(identity.encode()).hexdigest()
    job = {
        "gameId": game_id, "id": "ig_raffle#" + digest, "kind": "instagram_raffle",
        "playerId": player_id, "ref": ev["ref"], "igsid": ev["igsid"], "igAccountId": ev["entryId"],
        "expiresAt": ev["timestamp"] // 1000 + 24 * 3600, "work": "instagram_raffle", "dueAt": 0,
        "attempts": 0, "createdAt": _iso_now(), "action": "prompt" if prompt else "join",
    }
    try:
        stack_prizes.task_table(dynamo).put_item(Item=job, ConditionExpression="attribute_not_exists(id)")
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return
        raise
    stack_prizes.enqueue(job)


def process_webhook_payload(dynamo, payload: dict) -> dict:
    """Link participants from signed webhook referral events and check their follow status."""
    referrals = _messaging_events(payload)
    processed = 0
    matched = 0
    vtable = _verification_table(dynamo)

    for event in referrals:
        processed += 1
        ev = _match_chat(vtable, event)
        if not ev:
            continue
        ref_item = vtable.get_item(Key={"id": f"ig_ref#{ev['ref']}"}, ConsistentRead=True).get("Item")
        if not ref_item:
            continue
        if (_as_int(ref_item.get("expiresAt")) or 0) <= int(time.time()):
            continue

        game_id = ref_item.get("gameId")
        player_id = _as_int(ref_item.get("playerId"))
        expected_ig_id = ref_item.get("igAccountId")
        if not game_id or player_id is None or not expected_ig_id:
            continue
        if ev.get("entryId") and ev["entryId"] != expected_ig_id:
            continue

        game = _games_table(dynamo).get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
        player = _players_table(dynamo).get_item(
            Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True,
        ).get("Item")
        if not game or not player:
            continue
        game_ig = game.get("instagram") if isinstance(game.get("instagram"), dict) else {}
        p_ig = dict(player.get("instagram") or {}) if isinstance(player.get("instagram"), dict) else {}
        purpose = ref_item.get("purpose", "prize")
        ref_field = "raffleRef" if purpose == "raffle" else "ref"
        if (purpose not in ("prize", "raffle")
                or game_ig.get("igAccountId") != expected_ig_id or p_ig.get(ref_field) != ev["ref"]
                or game.get("ownerUserId") != ref_item.get("ownerUserId")):
            continue

        if purpose == "raffle":
            if not raffle_enabled(game) or not game.get("isActive", True) or "timestamp" not in ev:
                continue
            prompt = bool(ev.get("openThread") and not ev.get("mid"))
            if not prompt and (ev.get("intent") != "raffle" or not ev.get("mid")):
                continue
            if p_ig.get("igsid") and p_ig.get("igsid") != ev["igsid"]:
                continue
            matched += 1
            _queue_raffle(dynamo, ev, game_id, player_id, prompt=prompt)
            continue
        if ev.get("intent") == "raffle":
            continue

        dm_awards = []
        prompt_request = claim_buttons_enabled(game) and ev.get("openThread") and not ev.get("mid")
        if dm_enabled(game):
            from stand_common import rewards as stack_prizes
            pending = [row for row in stack_prizes.player_records(dynamo, game_id, player_id)
                       if row.get("playerId") == player_id and row.get("state") == "instagram_required"]
            if ev.get("mid") or prompt_request:
                dm_awards = [row["id"] for row in pending if stack_prizes.award_uses_instagram_dm(game, row)
                             and ("awardIds" not in ev or row["id"] in ev["awardIds"])]
            # A mixed allocation can still link its Kivly award through the web path.
            if not dm_awards and not any(not stack_prizes.award_uses_instagram_dm(game, row) for row in pending):
                continue
        if ev.get("help"):
            if (dm_awards and claim_buttons_enabled(game) and p_ig.get("igsid") == ev["igsid"]
                    and _claim_help(vtable, ev)):
                matched += 1
                _queue_claim(dynamo, ev, game_id, player_id, dm_awards, prompt=True)
            continue
        if not dm_awards and (not event.get("ref") or ev.get("retry") or ev.get("claimPrompt")):
            continue
        if (dm_enabled(game) and p_ig.get("igsid") and p_ig["igsid"] != ev["igsid"]
                and p_ig.get("followStatus") != "conflict"):
            continue
        matched += 1
        now_iso = _iso_now()
        claimed = _claim_igsid_for_event(dynamo, game_id, expected_ig_id, ev["igsid"], player_id)
        next_ig = {
            **p_ig,
            "ref": ev["ref"],
            "igAccountId": expected_ig_id,
            "igsid": ev["igsid"],
            "linkedAt": p_ig.get("linkedAt") or now_iso,
            "followStatus": "linked_unverified",
            "isFollowing": None,
            "lastError": None,
        }
        if p_ig.get("igsid") != ev["igsid"]:
            next_ig.pop("username", None)
            next_ig.pop("verifiedAt", None)
            next_ig.pop("firstVerifiedAt", None)
        if not claimed:
            next_ig.update(followStatus="conflict", isFollowing=False, checkedAt=now_iso,
                           lastError="InstagramIdentityConflict")
        if dm_awards:
            if p_ig.get("igsid") != ev["igsid"] or not claimed:
                try:
                    _players_table(dynamo).update_item(
                        Key={"gameId": game_id, "playerId": player_id},
                        UpdateExpression="SET instagram = :next", ConditionExpression="instagram = :previous",
                        ExpressionAttributeValues={":next": next_ig, ":previous": p_ig},
                    )
                except ClientError as exc:
                    if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                        raise
                    current = _players_table(dynamo).get_item(
                        Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True,
                    ).get("Item", {}).get("instagram", {})
                    if current.get("igsid") != ev["igsid"] or current.get("ref") != ev["ref"]:
                        continue
            _queue_claim(dynamo, ev, game_id, player_id, dm_awards, prompt=bool(prompt_request))
            continue
        try:
            _persist_player_instagram(dynamo, game_id, player_id, next_ig, expected=p_ig)
        except InstagramTransientError:
            log("instagram_webhook_link_changed", {"gameId": game_id, "playerId": player_id})
            continue
        if not claimed:
            continue
        player["instagram"] = next_ig
        try:
            verify_player_follow(dynamo, game, player, force_live=True)
        except InstagramTransientError as exc:
            log("instagram_webhook_follow_check_deferred", {
                "gameId": game_id, "playerId": player_id, "code": exc.code,
            })

    return {"processed": processed, "matched": matched}


# ---------------- Event Analytics ----------------

def _query_event_players(dynamo, game_id: str) -> list[dict]:
    table = _players_table(dynamo)
    items = []
    last = None
    while True:
        kwargs = {"KeyConditionExpression": Key("gameId").eq(game_id)}
        if last:
            kwargs["ExclusiveStartKey"] = last
        resp = table.query(**kwargs)
        items.extend(resp.get("Items") or [])
        last = resp.get("LastEvaluatedKey")
        if not last:
            break
    return items


def get_event_analytics(dynamo, game: dict) -> dict:
    """Return lean Instagram analytics for an event.

    Strictly separates:
    - Net follower variation of the connected account (initial -> current/final)
    - Verified-following participants in this event
    Missing snapshots remain `null` with explicit status (never fabricated as 0).
    """
    ig_meta = game.get("instagram") if isinstance(game.get("instagram"), dict) else None
    if not ig_meta or not ig_meta.get("enabled"):
        return {
            "enabled": False,
            "username": None,
            "igAccountId": None,
            "activatedAt": None,
            "closedAt": None,
            "accountFollowers": {
                "initial": None,
                "initialStatus": "not_enabled",
                "current": None,
                "currentStatus": "not_enabled",
                "final": None,
                "finalStatus": "not_enabled",
                "netChange": None,
                "netChangeBasis": None,
            },
            "participants": {
                "total": 0,
                "linked": 0,
                "verifiedFollowers": 0,
                "notFollowing": 0,
                "conflicts": 0,
            },
            "linkedAccounts": [],
        }

    players = _query_event_players(dynamo, game["gameId"])
    linked = 0
    verified_followers = 0
    not_following = 0
    conflicts = 0
    linked_accounts = []
    for p in players:
        p_ig = p.get("instagram") if isinstance(p.get("instagram"), dict) else {}
        if p_ig.get("igsid"):
            linked += 1
            linked_accounts.append({"username": linked_username(p)})
        status = p_ig.get("followStatus")
        if status == "following" and p_ig.get("isFollowing") is True:
            verified_followers += 1
        elif status == "not_following":
            not_following += 1
        elif status == "conflict":
            conflicts += 1

    initial = _as_int(ig_meta.get("initialFollowersCount"))
    initial_status = ig_meta.get("initialFollowersStatus") or ("ok" if initial is not None else "unavailable")
    final = _as_int(ig_meta.get("finalFollowersCount"))
    final_status = ig_meta.get("finalFollowersStatus") or ("ok" if final is not None else "not_closed")
    is_closed = (
        game.get("rewardState") == "closed"
        or game.get("lifecycleState") == "inactive"
        or game.get("isActive") is False
    )

    current = None
    current_status = "closed" if is_closed else "unavailable"
    current_at = None
    if not is_closed:
        conn = get_connection(dynamo, game.get("ownerUserId"))
        if conn and conn.get("status") == "connected" and conn.get("igAccountId") == ig_meta.get("igAccountId"):
            try:
                token = _read_owner_token(conn)
                res = _cached_followers_count(dynamo, ig_meta["igAccountId"], token, allow_cache=True)
                current = res.get("followersCount")
                current_status = res.get("status") or "unavailable"
                current_at = res.get("fetchedAt")
            except InstagramError:
                current_status = "unavailable"
        else:
            current_status = "account_disconnected"

    comparison_value = final if is_closed else current
    net_change = (comparison_value - initial) if (initial is not None and comparison_value is not None) else None
    net_basis = ("final" if is_closed else "current") if net_change is not None else None

    return {
        "enabled": True,
        "username": ig_meta.get("username"),
        "igAccountId": ig_meta.get("igAccountId"),
        "activatedAt": ig_meta.get("activatedAt"),
        "closedAt": ig_meta.get("finalFollowersAt") or game.get("stackClosedAt"),
        "isClosed": is_closed,
        "accountFollowers": {
            "initial": initial,
            "initialStatus": initial_status,
            "initialAt": ig_meta.get("initialFollowersAt"),
            "current": current,
            "currentStatus": current_status,
            "currentAt": current_at,
            "final": final,
            "finalStatus": final_status if is_closed else "pending_close",
            "finalAt": ig_meta.get("finalFollowersAt"),
            "netChange": net_change,
            "netChangeBasis": net_basis,
        },
        "participants": {
            "total": len(players),
            "linked": linked,
            "verifiedFollowers": verified_followers,
            "notFollowing": not_following,
            "conflicts": conflicts,
        },
        "linkedAccounts": linked_accounts,
    }


def handle_game_analytics(event: dict, dynamo):
    owner_user_id = (_get_claims(event).get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"ok": False, "error": "Unauthorized"})
    params = (event or {}).get("queryStringParameters") or {}
    game_id = (params.get("gameId") or "").strip()
    if not game_id:
        return _resp(400, {"ok": False, "error": "MissingGameId"})
    game = _games_table(dynamo).get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
    if not game or game.get("ownerUserId") != owner_user_id:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    return _resp(200, {"ok": True, "gameId": game_id, "instagram": get_event_analytics(dynamo, game)})
