"""Instagram webhook Lambda handler (GET challenge verification + POST signed notifications)."""

import base64
import hmac
import json

import boto3

from stand_common import instagram
from stand_common.utils import _get_http_method, _resp, log

dynamo = boto3.resource("dynamodb")


def _header(headers: dict | None, name: str) -> str | None:
    if not isinstance(headers, dict):
        return None
    target = name.lower()
    for key, value in headers.items():
        if isinstance(key, str) and key.lower() == target and isinstance(value, str):
            return value
    return None


def _raw_body(event: dict) -> bytes:
    body = event.get("body") or ""
    if isinstance(body, bytes):
        return body
    if event.get("isBase64Encoded"):
        return base64.b64decode(body)
    return str(body).encode("utf-8")


def lambda_handler(event, context):
    method = _get_http_method(event)
    if method == "OPTIONS":
        return {"statusCode": 204, "body": ""}

    try:
        config = instagram.load_meta_config(required=False)
    except instagram.InstagramError as exc:
        log("instagram_webhook_config_error", {"code": exc.code})
        return _resp(503, {"ok": False, "error": exc.code})

    if not config:
        return _resp(503, {"ok": False, "error": "InstagramNotConfigured"})

    if method == "GET":
        qs = (event or {}).get("queryStringParameters") or {}
        mode = qs.get("hub.mode")
        token = qs.get("hub.verify_token") or ""
        challenge = qs.get("hub.challenge") or ""
        expected = config.get("webhookVerifyToken") or ""
        if (
            mode == "subscribe"
            and expected
            and isinstance(token, str)
            and hmac.compare_digest(token, expected)
            and isinstance(challenge, str)
            and challenge
        ):
            return {
                "statusCode": 200,
                "headers": {"Content-Type": "text/plain"},
                "body": challenge,
            }
        return _resp(403, {"ok": False, "error": "InvalidWebhookVerification"})

    if method == "POST":
        raw = _raw_body(event or {})
        signature = _header((event or {}).get("headers"), "X-Hub-Signature-256")
        if not instagram.verify_webhook_signature(raw, signature, config.get("appSecret") or ""):
            log("instagram_webhook_invalid_signature")
            return _resp(403, {"ok": False, "error": "InvalidSignature"})

        try:
            payload = json.loads(raw.decode("utf-8")) if raw else {}
        except (ValueError, UnicodeDecodeError):
            return _resp(400, {"ok": False, "error": "InvalidJson"})
        if not isinstance(payload, dict):
            return _resp(400, {"ok": False, "error": "InvalidJson"})

        result = instagram.process_webhook_payload(dynamo, payload)
        return _resp(200, {"ok": True, **result})

    return _resp(405, {"ok": False, "error": f"Method {method} not allowed"})
