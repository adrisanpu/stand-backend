import os
import boto3
from decimal import Decimal
from botocore.exceptions import ClientError
from stand_common.utils import log, _resp, _get_claims, _read_json_body, _iso_now, get_game_type_blob, set_game_type_blob
from stand_common import game_lifecycle

# ========= ENV VARS =========
GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-game-table")
INFOCARDS_BUCKET = os.environ.get("INFOCARDS_BUCKET", "")

# ========= AWS =========
dynamodb = boto3.resource("dynamodb")
games_table = dynamodb.Table(GAMES_TABLE)
s3 = boto3.client("s3")

PRESIGNED_GET_TTL = 3600  # 1 hour


def _to_dynamodb_number(value):
    """Convert Python float numbers to Decimal recursively for DynamoDB."""
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {k: _to_dynamodb_number(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_dynamodb_number(v) for v in value]
    return value


def _get_query_params(event):
    return event.get("queryStringParameters") or {}


def _presign_card_urls(card: dict) -> dict:
    """Inject fresh presigned GET URLs for imageKey/videoKey."""
    if not INFOCARDS_BUCKET:
        return card

    card = dict(card)
    image_key = card.get("imageKey")
    video_key = card.get("videoKey")

    if image_key:
        try:
            card["imageUrl"] = s3.generate_presigned_url(
                "get_object",
                Params={"Bucket": INFOCARDS_BUCKET, "Key": image_key},
                ExpiresIn=PRESIGNED_GET_TTL,
            )
        except ClientError as e:
            log("Presign imageKey failed", {"key": image_key, "error": str(e)})
            card["imageUrl"] = None
    else:
        card["imageUrl"] = None

    if video_key:
        try:
            card["videoUrl"] = s3.generate_presigned_url(
                "get_object",
                Params={"Bucket": INFOCARDS_BUCKET, "Key": video_key},
                ExpiresIn=PRESIGNED_GET_TTL,
            )
        except ClientError as e:
            log("Presign videoKey failed", {"key": video_key, "error": str(e)})
            card["videoUrl"] = None
    else:
        card["videoUrl"] = None

    return card


def _handle_get(event, owner_user_id):
    params = _get_query_params(event)
    game_id = (params.get("gameId") or "").strip()

    if not game_id:
        return _resp(400, {"error": "Missing required query parameter 'gameId'."})

    try:
        resp = games_table.get_item(Key={"gameId": game_id})
        item = resp.get("Item")
    except ClientError as e:
        log("GetItem failed", {"error": str(e)})
        return _resp(500, {"error": "GetItemFailed", "detail": str(e)})

    if not item:
        return _resp(404, {"error": "GameNotFound", "gameId": game_id})

    if (item.get("ownerUserId") or "") != owner_user_id:
        return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})

    blob = get_game_type_blob(item, "INFOCARDS")
    raw_cards = blob.get("cards") or []
    cards = [_presign_card_urls(c) for c in raw_cards]

    # Participation/sorteo: defaults for existing games
    requires_validation = blob.get("requiresValidation", False)
    if not isinstance(requires_validation, bool):
        requires_validation = False
    quiz_completed_message = (blob.get("quizCompletedMessage") or "").strip()

    return _resp(200, {
        "ok": True,
        "gameId": game_id,
        "cards": cards,
        "requiresValidation": requires_validation,
        "quizCompletedMessage": quiz_completed_message,
    })


def _handle_put(event, owner_user_id):
    body = _read_json_body(event)
    if body is None:
        return _resp(400, {"error": "Invalid JSON body"})

    game_id = (body.get("gameId") or "").strip()
    cards = body.get("cards")

    if not game_id:
        return _resp(400, {"error": "Missing required field 'gameId'."})

    if not isinstance(cards, list):
        return _resp(400, {"error": "Field 'cards' must be an array."})

    # Verify ownership
    try:
        resp = games_table.get_item(Key={"gameId": game_id})
        item = resp.get("Item")
    except ClientError as e:
        log("GetItem failed", {"error": str(e)})
        return _resp(500, {"error": "GetItemFailed", "detail": str(e)})

    if not item:
        return _resp(404, {"error": "GameNotFound", "gameId": game_id})

    if (item.get("ownerUserId") or "") != owner_user_id:
        return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})

    # Optional participation settings (merge into blob)
    if game_lifecycle.state(item) != "active" or item.get("archivedAt"):
        return _resp(409, {"error": "GameInactive"})
    requires_validation = body.get("requiresValidation")
    quiz_completed_message = body.get("quizCompletedMessage")

    # Current blob to merge (preserve other keys)
    blob = get_game_type_blob(item, "INFOCARDS")
    new_blob = dict(blob)
    new_blob["cards"] = []  # set below

    if requires_validation is not None:
        new_blob["requiresValidation"] = bool(requires_validation)
    if quiz_completed_message is not None:
        new_blob["quizCompletedMessage"] = (quiz_completed_message or "").strip()
    if "cardLayouts" in body:
        layouts = body["cardLayouts"]
        if (not isinstance(layouts, dict) or any(
                not isinstance(key, str) or value not in ("top", "left", "right", "bottom")
                for key, value in layouts.items())):
            return _resp(400, {"error": "InvalidCardLayouts"})
        new_blob["cardLayouts"] = layouts

    # Strip ephemeral client-side fields; keep only persisted fields
    clean_cards = []
    for card in cards:
        clean = {
            "id": card.get("id", ""),
            "title": card.get("title", ""),
            "body": card.get("body", ""),
            "imageKey": card.get("imageKey"),
            "videoKey": card.get("videoKey"),
            "order": card.get("order", 0),
        }
        for media_key in (clean["imageKey"], clean["videoKey"]):
            if media_key and (
                not isinstance(media_key, str)
                or not media_key.startswith(f"infocards/{game_id}/")
            ):
                return _resp(400, {"error": "Card media keys must belong to this game."})
        if card.get("imagePositionX") is not None:
            clean["imagePositionX"] = card["imagePositionX"]
        if card.get("imagePositionY") is not None:
            clean["imagePositionY"] = card["imagePositionY"]
        clean_cards.append(_to_dynamodb_number(clean))

    new_blob["cards"] = clean_cards

    active_condition = "isActive = :active" if "isActive" in item else "attribute_not_exists(isActive)"
    condition_values = {":owner": owner_user_id, **({":active": True} if "isActive" in item else {})}
    try:
        set_game_type_blob(
            games_table,
            game_id,
            "INFOCARDS",
            new_blob,
            updated_at=_iso_now(),
            condition_expression="attribute_exists(gameId) AND ownerUserId = :owner AND " + active_condition,
            condition_values=condition_values,
        )
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return _resp(409, {"error": "GameInactive"})
        log("UpdateItem failed", {"error": str(e)})
        return _resp(500, {"error": "UpdateItemFailed", "detail": str(e)})

    return _resp(200, {"ok": True, "gameId": game_id, "cardsCount": len(clean_cards)})


def lambda_handler(event, context):
    method = (
        event.get("httpMethod")
        or event.get("requestContext", {}).get("http", {}).get("method", "GET")
    )

    if method == "OPTIONS":
        return _resp(204, "")

    try:
        claims = _get_claims(event)
        owner_user_id = (claims.get("sub") or "").strip()
        if not owner_user_id:
            return _resp(401, {"error": "Missing sub claim (unauthorized)"})

        if method == "GET":
            return _handle_get(event, owner_user_id)
        elif method == "PUT":
            return _handle_put(event, owner_user_id)
        else:
            return _resp(405, {"error": f"Method {method} not allowed"})

    except Exception as e:
        log("UnhandledError", {"error": str(e)})
        return _resp(500, {"error": "UnhandledError", "detail": str(e)})
