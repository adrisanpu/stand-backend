"""Shared HTTP boundary. Never use a caller-supplied identity or module name."""
import base64
import hashlib
import hmac
import json
import os
import re
from time import monotonic
from functools import wraps
from uuid import uuid4

from botocore.exceptions import ClientError

from stand_common.utils import (
    _get_claims, _get_http_method, _get_path, _json_sanitize, _read_json_body, _resp, log,
)


class RequestError(ValueError):
    def __init__(self, code, status=400):
        self.code = code
        self.status = status
        super().__init__(code)


def header(event, name):
    return next((v for k, v in (event.get("headers") or {}).items() if k.lower() == name.lower()), "")


def endpoint(handler):
    @wraps(handler)
    def handle(event, context):
        request_id = (event.get("requestContext") or {}).get("requestId") or str(uuid4())
        started = monotonic()
        try:
            response = handler(event, context)
        except RequestError as exc:
            response = _resp(exc.status, {"error": exc.code})
        except Exception as exc:
            log("request_failed", {"requestId": request_id, "errorType": type(exc).__name__})
            response = _resp(500, {"error": "InternalError"})
        status = response["statusCode"]
        log("request", {"requestId": request_id, "route": event.get("routeKey", "internal"),
                        "status": status, "conflict": status in (409, 412),
                        "latencyMs": round(1000 * (monotonic() - started))})
        if status < 400:
            return response
        try:
            error = json.loads(response.get("body") or "{}")
        except (TypeError, ValueError):
            error = {}
        if not isinstance(error, dict):
            error = {}
        error.pop("detail", None)
        code = error.get("code") or error.get("error") or "RequestFailed"
        if not isinstance(code, str) or not re.fullmatch(r"[A-Za-z][\w.-]{0,95}", code):
            code = "RequestFailed"
        if status >= 500:
            error = {"error": code, **{k: error[k] for k in ("retryAfter", "catalogUpdated")
                                       if isinstance(error.get(k), (int, bool))}}
        error.update(ok=False, code=code, requestId=request_id,
                     message=error.get("message") or error.get("error") or code)
        return {**response, "body": json.dumps(error, ensure_ascii=False)}
    return handle


def resource(event, *, public=False):
    """Bind a path to exactly one event; normalize only the internal handler input."""
    path = _get_path(event).rstrip("/")
    prefix = "/v2/public/" if public else "/v2/"
    match = re.fullmatch(r"(?:/[^/]+)?" + prefix + r"(.+)", path)
    if not match:
        raise RequestError("NotFound", 404)
    route = match[1]
    if route.startswith("event/"):
        raise RequestError("NotFound", 404)
    body = _read_json_body(event)
    if not isinstance(body, dict):
        raise RequestError("InvalidJson")
    body = dict(body)
    query = dict(event.get("queryStringParameters") or {})
    if public and ("playerToken" in query or "playerToken" in body):
        raise RequestError("UseBearerToken")
    if route.startswith("events/") and (public or route != "events/by-name"):
        game_id, _, route = route[7:].partition("/")
        if not game_id or any(source.get("gameId", game_id) != game_id for source in (query, body)):
            raise RequestError("EventMismatch")
        query["gameId"] = game_id
        body["gameId"] = game_id
        route = "event/" + route
    elif route in ("events", "events/by-name") and "gameId" in query:
        raise RequestError("InvalidEventPath")
    if public and route.removeprefix("event/").split("/")[0] == "me":
        scheme, _, token = header(event, "authorization").partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise RequestError("MissingPlayerToken", 401)
        body["playerToken"] = token.strip()
        if _get_http_method(event) == "GET":
            if "action" in query:
                raise RequestError("MethodNotAllowed", 405)
            query["playerToken"] = token.strip()
    return route, {**event, "body": body, "isBase64Encoded": False, "queryStringParameters": query}


def event_endpoint(handler):
    @endpoint
    @wraps(handler)
    def handle(event, context):
        route, event = resource(event)
        if not route.startswith("event/"):
            raise RequestError("NotFound", 404)
        return handler(event, context)
    return handle


def page(table, query, params, scope, secret):
    """One evaluated page. Empty filtered pages can still have a cursor."""
    try:
        limit = int(params.get("limit", "50"))
        if not 1 <= limit <= 100:
            raise ValueError
    except (TypeError, ValueError):
        raise RequestError("InvalidLimit") from None
    binding = json.dumps(scope, sort_keys=True).encode() + b"\0"

    def sign(data):
        return hmac.digest(secret.encode(), b"stand-page-v2\0" + binding + data, "sha256")

    if cursor := params.get("cursor"):
        try:
            if len(cursor) > 4096:
                raise ValueError
            raw = base64.b64decode(cursor, altchars=b"-_", validate=True)
            if not hmac.compare_digest(sign(raw[32:]), raw[:32]):
                raise ValueError
            query["ExclusiveStartKey"] = json.loads(raw[32:])
        except (ValueError, TypeError):
            raise RequestError("InvalidCursor") from None
    result = table.query(**query, Limit=limit)
    cursor = None
    if key := result.get("LastEvaluatedKey"):
        data = json.dumps(_json_sanitize(key), separators=(",", ":")).encode()
        cursor = base64.urlsafe_b64encode(sign(data) + data).decode()
    return result.get("Items") or [], cursor


def once(dynamo, event, operation, run):
    """Fence non-repeatable commands; an interrupted execution requires reconciliation."""
    owner = _get_claims(event).get("sub")
    if not owner:
        raise RequestError("Unauthorized", 401)
    key = header(event, "idempotency-key")
    if not re.fullmatch(r"[\w.:-]{1,128}", key):
        raise RequestError("InvalidIdempotencyKey")
    body = event["body"]
    scope = json.dumps([owner, operation, key]).encode()
    identity = {"gameId": body["gameId"], "key": "OP#" + hashlib.sha256(scope).hexdigest()}
    digest = hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()
    table = dynamo.Table(os.environ["EVENT_RUNTIME_TABLE"])
    try:
        table.put_item(Item={**identity, "digest": digest}, ConditionExpression="attribute_not_exists(gameId)")
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        saved = table.get_item(Key=identity, ConsistentRead=True)["Item"]
        if saved["digest"] != digest:
            raise RequestError("IdempotencyConflict", 409) from None
        if "response" not in saved:
            raise RequestError("OperationPending", 409) from None
        return json.loads(saved["response"])
    result = run()
    table.update_item(Key=identity, UpdateExpression="SET #response = :response",
                      ExpressionAttributeNames={"#response": "response"},
                      ExpressionAttributeValues={":response": json.dumps(result)},
                      ConditionExpression="attribute_exists(gameId)")
    return result
