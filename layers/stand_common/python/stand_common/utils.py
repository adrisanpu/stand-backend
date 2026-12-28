"""
stand_common.utils — shared utilities for all Stand Lambda functions.

Import from handlers:
    from stand_common.utils import log, _resp, _iso_now, _parse_iso, _get_claims, \
        _get_http_method, _read_json_body, _json_sanitize, _as_int, HEADERS, \
        get_game_type_blob, set_game_type_blob
"""
import base64
import json
import os
import time
from datetime import datetime, timezone
from decimal import Decimal
from stand_common.game_access import KIVLY_GAMES

HEADERS = {"Content-Type": "application/json"}

# gameId format from game create
JOIN_CODE_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTUVWXYZ"
JOIN_CODE_LENGTH = 6
_JOIN_CODE_CHARS = frozenset(JOIN_CODE_ALPHABET)


def is_valid_join_code(s: str) -> bool:
    return len(s) == JOIN_CODE_LENGTH and all(c in _JOIN_CODE_CHARS for c in s)


def log(msg, obj=None):
    """Structured JSON logger. Sanitizes obj so DynamoDB Decimals never crash json.dumps."""
    if obj is not None:
        print(json.dumps({"msg": msg, "data": _json_sanitize(obj)}, ensure_ascii=False))
    else:
        print(json.dumps({"msg": msg}, ensure_ascii=False))


def worker_metric(worker, name, value=1, unit="Count"):
    print(json.dumps({
        "_aws": {"Timestamp": int(time.time() * 1000), "CloudWatchMetrics": [{
            "Namespace": "Stand", "Dimensions": [["Stage", "Worker"]],
            "Metrics": [{"Name": name, "Unit": unit}],
        }]},
        "Stage": os.environ.get("STAGE", "local"), "Worker": worker, name: int(value),
    }))


def batch_get(dynamo, name, keys, unavailable):
    for start in range(0, len(keys), 100):
        pending = keys[start:start + 100]
        for retry in range(5):
            if retry:
                time.sleep(0.05 * 2 ** (retry - 1))
            result = dynamo.batch_get_item(RequestItems={name: {"Keys": pending, "ConsistentRead": True}})
            yield from result.get("Responses", {}).get(name, ())
            pending = result.get("UnprocessedKeys", {}).get(name, {}).get("Keys")
            if not pending:
                break
        else:
            raise unavailable


def _json_sanitize(obj):
    """Convert DynamoDB Decimals to int/float recursively so json.dumps never raises."""
    if isinstance(obj, Decimal):
        return int(obj) if obj % 1 == 0 else float(obj)
    if isinstance(obj, dict):
        return {k: _json_sanitize(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_json_sanitize(v) for v in obj]
    return obj


def _resp(status: int, body):
    """Build an API Gateway HTTP response. Sanitizes body if it is not already a string."""
    if not isinstance(body, str):
        body = json.dumps(_json_sanitize(body), ensure_ascii=False)
    return {
        "statusCode": int(status),
        "headers": HEADERS,
        "body": body,
    }


def _iso_now() -> str:
    """Return the current UTC time as an ISO-8601 string ending in Z."""
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _parse_iso(s) -> datetime | None:
    """
    Parse an ISO-8601 string (with optional trailing Z) into a timezone-aware datetime.
    Returns None if s is None, not a string, or cannot be parsed.
    """
    if not s or not isinstance(s, str):
        return None
    try:
        return datetime.fromisoformat(s.replace("Z", "+00:00"))
    except Exception:
        return None


def _get_claims(event: dict) -> dict:
    """Extract Cognito JWT claims from an API Gateway authorizer context."""
    rc = (event or {}).get("requestContext") or {}
    auth = rc.get("authorizer") or {}
    jwt = auth.get("jwt") or {}
    return jwt.get("claims") or auth.get("claims") or {}


def _get_http_method(event: dict) -> str:
    """Return the HTTP method from an API Gateway v1 or v2 event, uppercased."""
    method = (
        (event or {}).get("httpMethod")
        or (event or {}).get("requestContext", {}).get("http", {}).get("method", "")
    )
    return (method or "").upper()


def _get_path(event: dict) -> str:
    return (
        event.get("rawPath")
        or event.get("path")
        or event.get("requestContext", {}).get("http", {}).get("path")
        or ""
    )


def _read_json_body(event: dict):
    """
    Parse the JSON body from an API Gateway event.
    Handles base64-encoded bodies (isBase64Encoded=true).
    Returns a dict on success, None if the body is invalid JSON, {} if empty.
    """
    raw = (event or {}).get("body") or ""
    if raw and (event or {}).get("isBase64Encoded"):
        try:
            raw = base64.b64decode(raw).decode("utf-8")
        except Exception:
            return None
    if not raw:
        return {}
    try:
        return json.loads(raw) if isinstance(raw, str) else (raw or {})
    except Exception:
        return None


def _read_legacy_body(event: dict):
    """These endpoints historically use query parameters when JSON decoding fails."""
    raw = (event or {}).get("body")
    if isinstance(raw, dict):
        return dict(raw)
    if not raw:
        return {}
    try:
        if event.get("isBase64Encoded"):
            raw = base64.b64decode(raw).decode("utf-8")
        return json.loads(raw)
    except (ValueError, TypeError) as exc:
        log("invalid_http_body", {"method": _get_http_method(event), "errorType": type(exc).__name__})
        return {}


def _as_int(x) -> int | None:
    """Safely convert a DynamoDB Decimal or other numeric value to int. Returns None on failure."""
    try:
        return int(x)
    except Exception:
        return None


# ---------- Game table type blob (stand-prod-events) ----------
# Same pattern as stand-prod-players: generic "type" map keyed by game type.


def get_game_type_blob(game_item: dict, game_type_upper: str) -> dict:
    """
    Return the type-specific blob for a game from the game item.
    game_item: item from stand-prod-events (get_item/query).
    game_type_upper: e.g. "EMPAREJA2".
    """
    t = (game_item or {}).get("type") or {}
    return t.get((game_type_upper or "").upper()) or {}


GAME_MUTABLE_CONDITION = (
    "attribute_exists(gameId) AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)"
)


def set_game_type_blob(table, game_id: str, game_type_upper: str, payload: dict, *, updated_at: str | None = None, condition_expression: str | None = None, condition_values: dict | None = None):
    """
    Write the type-specific blob for a game in stand-prod-events.
    table: boto3 dynamodb Table resource (games_table).
    game_id: PK of the game.
    game_type_upper: e.g. "EMPAREJA2".
    payload: dict to store under type.<game_type_upper>.
    updated_at: optional ISO string to set updatedAt.
    condition_expression: optional e.g. "attribute_exists(gameId)".
    condition_values: optional dict merged into ExpressionAttributeValues for the condition.
    """
    g = (game_type_upper or "").upper()
    key = {"gameId": game_id}
    condition = GAME_MUTABLE_CONDITION
    if condition_expression:
        condition += " AND (" + condition_expression + ")"

    # 1) Ensure the type map exists (single path [type]); avoids "invalid document path" when type is missing.
    kwargs1 = {
        "Key": key,
        "UpdateExpression": "SET #type = if_not_exists(#type, :empty)",
        "ExpressionAttributeNames": {"#type": "type"},
        "ExpressionAttributeValues": {":empty": {}},
    }
    kwargs1["ConditionExpression"] = condition
    if condition_values:
        kwargs1["ExpressionAttributeValues"] = {**kwargs1["ExpressionAttributeValues"], **condition_values}
    table.update_item(**kwargs1)

    # 2) Set the game-type blob (single path [type, <g>]); no overlap with first call.
    names = {"#type": "type", "#g": g}
    values = {":payload": payload, **(condition_values or {})}
    expr = "SET #type.#g = :payload"
    if updated_at is not None:
        expr += ", updatedAt = :now"
        values[":now"] = updated_at
    table.update_item(
        Key=key,
        UpdateExpression=expr,
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
        ConditionExpression=condition,
    )


GAME_DISPLAY_NAMES = {
    "T1MER": "T1MER",
    "RULETA": "RULETA",
    "LETRAS": "LETRAS",
    "EMPAREJA2": "EMPAREJA2",
    "IMPOSTOR": "IMPOSTOR",
    "STACK": "STACK",
}


def game_display_name(game_type: str) -> str:
    key = (game_type or "").upper()
    if not key:
        return "JUEGO"
    return GAME_DISPLAY_NAMES.get(key, key)


# ---------- Participant tokens (web join) ----------

import re
import hmac
import hashlib

_EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


def is_valid_email(s: str) -> bool:
    return bool(s and _EMAIL_RE.match(s.strip()))


def normalize_email(s: str) -> str:
    return s.strip().lower()


def mask_email(email: str) -> str:
    e = normalize_email(email)
    if "@" not in e:
        return "***"
    local, domain = e.split("@", 1)
    show = "*" if len(local) <= 1 else local[0] + "***"
    return f"{show}@{domain}"


OPTIONAL_PARTICIPANT_FIELDS = ("address", "company", "sex", "jobTitle", "birthDate")
REQUIRED_CAPABLE_PARTICIPANT_FIELDS = ("phone", "address", "company", "sex", "birthDate")


def default_participant_fields(game_type: str) -> dict:
    return {"email": {"required": True}, "instagram": {"required": False},
            "phone": {"required": False, "enabled": False},
            "profilePhoto": {"enabled": False},
            **{name: {"enabled": False, **({"required": False} if name != "jobTitle" else {})}
               for name in OPTIONAL_PARTICIPANT_FIELDS}}


def normalize_participant_fields(game_type: str, fields: dict | None = None, *, strict=False) -> dict:
    """Resolve omitted options without converting legacy optional fields to required."""
    result = default_participant_fields(game_type)
    if fields is None:
        return result
    if not isinstance(fields, dict):
        raise ValueError("participantFields must be an object.")
    for name, config in fields.items():
        if name not in result:
            raise ValueError(f"Unsupported participant field: {name}.")
        if not isinstance(config, dict):
            raise ValueError(f"participantFields.{name} must be an object.")
        allowed = ({"required", "enabled"} if name in REQUIRED_CAPABLE_PARTICIPANT_FIELDS
                   else {"enabled"} if name in ("jobTitle", "profilePhoto") else {"required"})
        if set(config) - allowed:
            raise ValueError(f"Unsupported participantFields.{name} option.")
        if "required" in config:
            if not isinstance(config["required"], bool):
                raise ValueError(f"participantFields.{name}.required must be a boolean.")
            result[name]["required"] = config["required"]
        if "enabled" in config:
            if not isinstance(config["enabled"], bool):
                raise ValueError(f"participantFields.{name}.enabled must be a boolean.")
            result[name]["enabled"] = config["enabled"]
        if name in REQUIRED_CAPABLE_PARTICIPANT_FIELDS:
            if config.get("required") is True and "enabled" not in config:
                result[name]["enabled"] = True
            if result[name]["required"] and not result[name]["enabled"]:
                raise ValueError(f"participantFields.{name}.required requires enabled=true.")
    if strict and result["email"]["required"] is False:
        raise ValueError("All games require name and verified email.")
    result["email"] = {"required": True}
    return result


def web_participant_fields(game_type: str, fields: dict | None = None) -> dict:
    result = normalize_participant_fields(game_type, fields)
    return result


def participant_phone_requirement(meta: dict) -> str | None:
    """Runtime dependencies remain authoritative even when activated after setup."""
    if ((meta.get("gameType") or "").upper() in KIVLY_GAMES
            and isinstance(meta.get("kivly"), dict) and meta["kivly"].get("enabled") is True):
        return "KivlyPhoneRequired"
    notification = meta.get("prizeNotification")
    if (isinstance(notification, dict) and notification.get("email") is True
            and notification.get("play") is not True and notification.get("instagram") is not True):
        return "PrizeEmailPhoneRequired"
    return None


def effective_participant_fields(meta: dict) -> dict:
    result = normalize_participant_fields(meta.get("gameType") or "", meta.get("participantFields"))
    if participant_phone_requirement(meta):
        result["phone"] = {"enabled": True, "required": True}
    return result


def validate_participant_phone_requirement(meta: dict, fields: dict) -> None:
    error = participant_phone_requirement(meta)
    if error and not (fields["phone"]["enabled"] and fields["phone"]["required"]):
        raise ValueError(error)


def is_valid_phone(value) -> bool:
    return (isinstance(value, str) and 3 <= len(value) <= 64
            and re.fullmatch(r"\+?[0-9][0-9 ()-]*", value, re.ASCII) is not None
            and sum(c.isdigit() for c in value) >= 3)


def issue_player_token(game_id: str, player_id: int, secret: str, ttl_seconds: int = 43200) -> str:
    payload = {"gid": game_id, "pid": int(player_id), "exp": int(time.time()) + ttl_seconds}
    body = base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode().rstrip("=")
    sig = hmac.new(secret.encode("utf-8"), body.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return f"{body}.{sig}"


def verify_player_token(token: str, secret: str) -> dict | None:
    if not token or not secret or "." not in token:
        return None
    body, sig = token.rsplit(".", 1)
    expected = hmac.new(secret.encode("utf-8"), body.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(sig, expected):
        return None
    pad = "=" * (-len(body) % 4)
    try:
        payload = json.loads(base64.urlsafe_b64decode(body + pad).decode("utf-8"))
    except Exception:
        return None
    if int(payload.get("exp") or 0) < int(time.time()):
        return None
    gid = (payload.get("gid") or "").strip()
    pid = payload.get("pid")
    if not gid or pid is None:
        return None
    return {"gameId": gid, "playerId": int(pid)}


# Prize kinds: "v" = validation, "r" = raffle, "k" = ranking
PRIZE_KINDS = frozenset({"v", "r", "k", "a"})


def issue_prize_token(
    game_id: str, player_id: int, kind: str, secret: str, ttl_seconds: int = 604800,
    award_id: str | None = None,
) -> str:
    """HMAC claim for validation ('v'), raffle ('r') or ranking ('k'). Default TTL 7 days."""
    k = (kind or "").strip().lower()
    if k not in PRIZE_KINDS:
        raise ValueError(f"invalid prize kind: {kind}")
    payload = {
        "gid": game_id,
        "pid": int(player_id),
        "k": k,
        "exp": int(time.time()) + ttl_seconds,
    }
    if k == "a":
        if not isinstance(award_id, str) or not re.fullmatch(r"award_[0-9a-f]{64}", award_id):
            raise ValueError("invalid award id")
        payload["aid"] = award_id
    body = base64.urlsafe_b64encode(json.dumps(payload, separators=(",", ":")).encode()).decode().rstrip("=")
    sig = hmac.new(secret.encode("utf-8"), body.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    return f"{body}.{sig}"


def verify_prize_token(token: str, secret: str, allow_expired: bool = False) -> dict | None:
    if not token or not secret or "." not in token:
        return None
    body, sig = token.rsplit(".", 1)
    expected = hmac.new(secret.encode("utf-8"), body.encode("utf-8"), hashlib.sha256).hexdigest()[:32]
    if not hmac.compare_digest(sig, expected):
        return None
    pad = "=" * (-len(body) % 4)
    try:
        payload = json.loads(base64.urlsafe_b64decode(body + pad).decode("utf-8"))
    except Exception:
        return None
    if not allow_expired and int(payload.get("exp") or 0) < int(time.time()):
        return None
    gid = (payload.get("gid") or "").strip()
    pid = payload.get("pid")
    k = (payload.get("k") or "").strip().lower()
    if not gid or pid is None or k not in PRIZE_KINDS:
        return None
    if k == "a":
        aid = payload.get("aid")
        if not isinstance(aid, str) or not re.fullmatch(r"award_[0-9a-f]{64}", aid):
            return None
        return {"gameId": gid, "playerId": int(pid), "kind": k, "awardId": aid}
    return {"gameId": gid, "playerId": int(pid), "kind": k}