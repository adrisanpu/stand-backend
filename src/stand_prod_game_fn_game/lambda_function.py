import os
import json
import random
import uuid
import secrets
from decimal import Decimal
from datetime import datetime, timezone

import boto3
from stand_common import empareja2_contributions
from stand_common import kivly_settings, stack_prize_api, stack_prizes, kivly_registration_api, instagram
from stand_common import game_lifecycle, game_deletion, reward_conditions
from stand_common import shared_prizes, prize_inventory
from stand_common import client_index, clients_api
from stand_common import game_forms
from stand_common import home_canvas
from stand_common import empareja2_catalog
from stand_common.stack import game_config as stack_game_config, validate_config as validate_stack_config
from stand_common import basket as basket_rules
from stand_common import drive as drive_rules
from stand_common.ruleta import game_config as ruleta_game_config, validate_config as validate_ruleta_config
from stand_common.letras_word import normalize_letras_hex_color
from botocore.exceptions import ClientError
from boto3.dynamodb.conditions import Key
from stand_common.utils import (
    log,
    _json_sanitize,
    _as_int,
    _resp,
    _iso_now,
    _parse_iso,
    _get_claims,
    _read_json_body,
    set_game_type_blob,
    JOIN_CODE_ALPHABET,
    JOIN_CODE_LENGTH,
    is_valid_join_code,
    normalize_participant_fields,
    effective_participant_fields,
    validate_participant_phone_requirement,
)
from stand_common.game_access import (
    GameAccessError,
    access_for_create,
    access_for_update,
    resolve_game_access,
)
from stand_common.email_verification import identity_id
from stand_common.prizes import (
    MAX_PRIZE_IMAGE_BYTES,
    allowed_prize_slots,
    serialize_prize_catalog,
    staged_prize_image_key,
    validate_png,
    validate_prize_catalog,
)

# ========= ENV VARS =========
GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-game-table")
USERS_TABLE = os.environ.get("USERS_TABLE", "stand-prod-user-table")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-gameplayer-table")
EMAIL_VERIFICATION_TABLE = os.environ.get("EMAIL_VERIFICATION_TABLE", "")
PLAYER_TOKEN_SECRET = os.environ.get("PLAYER_TOKEN_SECRET", "stand-dev-player-token-v1")
CATALOG_TABLE = os.environ.get("CATALOG_TABLE", "stand-prod-catalog-table")
USER_MEDIA_BUCKET = os.environ.get("USER_MEDIA_BUCKET", "")

# GSI names (recommended)
GSI_OWNER = os.environ.get("GSI_OWNER", "gsi-ownerUserId")
GSI_GAMENAME = os.environ.get("GSI_GAMENAME", "gsi-gameName")  # optional; only if you created it

# ========= AWS =========
dynamodb = boto3.resource("dynamodb")
games_table = dynamodb.Table(GAMES_TABLE)
users_table = dynamodb.Table(USERS_TABLE)
gp_table = dynamodb.Table(GAMEPLAYER_TABLE)
catalog_table = dynamodb.Table(CATALOG_TABLE)
prize_s3 = boto3.client("s3")

# ========= CONST =========
SUPPORTED_GAME_TYPES = {"EMPAREJA2", "T1MER", "RULETA", "LETRAS", "SEMAFORO", "IMPOSTOR", "STACK", "BASKET", "DRIVE"}

JOIN_CODE_MAX_ATTEMPTS = 10
LEGACY_SETUP_REVIEW_SECTIONS = ("appearance", "configuration", "form", "questionnaire", "conditions", "prizes")
SETUP_REVIEW_SECTIONS = ("appearance", "client", "form", "configuration", "questionnaire", "conditions", "prizes")


def _initial_setup_review():
    return {"version": 2, "revision": str(uuid.uuid4()), "confirmedSections": [], "completed": False}


def _review_for_client(progress, version):
    if version == 2 or not isinstance(progress, dict) or progress.get("version") != 2:
        return progress
    confirmed = progress.get("confirmedSections")
    if (not isinstance(confirmed, list)
            or any(not isinstance(section, str) or section not in SETUP_REVIEW_SECTIONS for section in confirmed)
            or len(set(confirmed)) != len(confirmed)
            or type(progress.get("completed")) is not bool
            or (progress["completed"] and len(confirmed) != len(SETUP_REVIEW_SECTIONS))):
        return progress
    legacy = [section for section in LEGACY_SETUP_REVIEW_SECTIONS
              if section in confirmed and (section != "form" or "client" in confirmed)]
    return {**progress, "version": 1, "confirmedSections": legacy}


def _save_setup_review(item, owner_user_id, body):
    """Keep initial review metadata separate from the event's live lifecycle."""
    if set(body) != {"gameId", "setupReview"} or not isinstance(body["setupReview"], dict):
        return _resp(400, {"error": "InvalidSetupReviewUpdate"})
    update = body["setupReview"]
    client_version = update.get("version", 1)
    if client_version not in (1, 2) or type(client_version) is not int:
        return _resp(400, {"error": "InvalidSetupReviewUpdate"})
    update = {key: value for key, value in update.items() if key != "version"}
    finishing = set(update) == {"finish", "expectedRevision"} and update["finish"] is True
    confirming = (
        set(update) == {"section", "confirmed", "expectedRevision"}
        and isinstance(update["section"], str) and update["section"] in (SETUP_REVIEW_SECTIONS if client_version == 2 else LEGACY_SETUP_REVIEW_SECTIONS)
        and type(update["confirmed"]) is bool
    )
    if (not finishing and not confirming) or not isinstance(update.get("expectedRevision"), str) or not update["expectedRevision"]:
        return _resp(400, {"error": "InvalidSetupReviewUpdate"})
    if (game_lifecycle.state(item) != "active" or not item.get("isActive", True)
            or item.get("stackPrizeState") in {"closing", "closed"}
            or item.get("archivedAt") or item.get("deletedAt") or item.get("deletionStartedAt")):
        return _resp(409, {"error": "GameInactive"})
    if "setupReview" not in item:
        return _resp(409, {"error": "SetupReviewNotRequired"})
    current = item["setupReview"]
    version = current.get("version") if isinstance(current, dict) else None
    allowed = LEGACY_SETUP_REVIEW_SECTIONS if version == 1 else SETUP_REVIEW_SECTIONS
    if (not isinstance(current, dict) or version not in (1, 2)
            or not isinstance(current.get("revision"), str) or not current["revision"]
            or type(current.get("completed")) is not bool
            or not isinstance(current.get("confirmedSections"), list)
            or any(not isinstance(section, str) or section not in allowed
                   for section in current["confirmedSections"])
            or len(set(current["confirmedSections"])) != len(current["confirmedSections"])
            or (current["completed"] and len(current["confirmedSections"]) != len(allowed))):
        return _resp(409, {"error": "InvalidSetupReviewState"})
    if update["expectedRevision"] != current["revision"]:
        return _resp(409, {"error": "SetupReviewChanged"})
    confirmed = set(current["confirmedSections"])
    if version == 1 and (current["completed"] or "form" in confirmed):
        confirmed.add("client")
    if finishing:
        if confirmed != set(SETUP_REVIEW_SECTIONS):
            return _resp(409, {"error": "SetupReviewIncomplete"})
    elif update["confirmed"]:
        confirmed.add(update["section"])
        if client_version == 1 and update["section"] == "form":
            confirmed.add("client")
    else:
        confirmed.discard(update["section"])
        if client_version == 1 and update["section"] == "form":
            confirmed.discard("client")
    progress = {
        "version": 2,
        "revision": str(uuid.uuid4()),
        "confirmedSections": [section for section in SETUP_REVIEW_SECTIONS if section in confirmed],
        "completed": finishing or (current["completed"] and len(confirmed) == len(SETUP_REVIEW_SECTIONS)),
    }
    try:
        result = games_table.update_item(
            Key={"gameId": item["gameId"]},
            UpdateExpression="SET #review = :review, updatedAt = :now",
            ConditionExpression=(
                "attribute_exists(gameId) AND ownerUserId = :owner AND #review.#revision = :expected"
                " AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)"
                " AND attribute_not_exists(deletionStartedAt)"
                " AND (attribute_not_exists(isActive) OR isActive = :active)"
                " AND (attribute_not_exists(lifecycleState) OR lifecycleState = :activeState)"
                " AND (attribute_not_exists(stackPrizeState) OR (stackPrizeState <> :closing AND stackPrizeState <> :closed))"
            ),
            ExpressionAttributeNames={"#review": "setupReview", "#revision": "revision"},
            ExpressionAttributeValues={
                ":review": progress, ":now": _iso_now(), ":owner": owner_user_id,
                ":expected": update["expectedRevision"], ":active": True, ":activeState": "active",
                ":closing": "closing", ":closed": "closed",
            },
            ReturnValues="UPDATED_NEW",
        )
    except ClientError as exc:
        if (exc.response.get("Error") or {}).get("Code") == "ConditionalCheckFailedException":
            return _resp(409, {"error": "SetupReviewChanged"})
        log("Setup review update failed", {"gameId": item["gameId"], "error": str(exc)})
        return _resp(500, {"error": "SetupReviewUpdateFailed"})
    return _resp(200, {
        "ok": True, "gameId": item["gameId"], "setupReview": _review_for_client(result["Attributes"]["setupReview"], client_version),
    })

def _get_query_params(event):
    return event.get("queryStringParameters") or {}

def _is_user_pro(user_item: dict) -> bool:
    # Dev skips billing limits so QA can create multiple games without Stripe.
    if os.environ.get("STAGE") == "dev":
        return True
    if not user_item:
        return False
    plan = (user_item.get("plan") or "FREE").upper().strip()
    if plan == "FREE":
        return False
    au = _parse_iso(user_item.get("activeUntil"))
    if not au:
        return False
    return au > datetime.now(timezone.utc)

def _get_user(user_id: str):
    resp = users_table.get_item(Key={"userId": user_id})
    return resp.get("Item")


def _home_canvas_shape(item):
    canvas = home_canvas.resolved(item, item.get("ownerUserId"))
    return {
        "homeCanvas": canvas,
        "homeRevision": item.get("homeRevision") or home_canvas.revision(canvas),
        "homeBackgroundUrls": home_canvas.background_urls(
            canvas, item.get("ownerUserId") or "", USER_MEDIA_BUCKET, prize_s3,
        ),
        "readOnly": (
            game_lifecycle.state(item) != "active"
            or not item.get("isActive", True)
            or item.get("stackPrizeState") in {"closing", "closed"}
            or bool(item.get("archivedAt") or item.get("deletedAt") or item.get("deletionStartedAt"))
        ),
        "showRaffleOnHome": item.get("showRaffleOnHome", True) is not False,
    }


def _home_backgrounds_owned(canvas, owner_user_id):
    allowed_types = {
        "image/png": (5 * 1024 * 1024, "image"),
        "image/jpeg": (5 * 1024 * 1024, "image"),
        "image/webp": (5 * 1024 * 1024, "image"),
        "image/svg+xml": (5 * 1024 * 1024, "image"),
        "video/mp4": (100 * 1024 * 1024, "video"),
        "video/webm": (100 * 1024 * 1024, "video"),
    }
    for orientation in ("landscape", "portrait"):
        background = canvas[orientation]["background"]
        if not background:
            continue
        key = background["key"]
        if not USER_MEDIA_BUCKET or not key.startswith(f"users/{owner_user_id}/home-backgrounds/"):
            raise home_canvas.HomeCanvasError("InvalidHomeCanvasBackground")
        try:
            metadata = prize_s3.head_object(Bucket=USER_MEDIA_BUCKET, Key=key)
        except Exception:
            raise home_canvas.HomeCanvasError("InvalidHomeCanvasBackground") from None
        content_type = metadata.get("ContentType")
        max_bytes, media_type = allowed_types.get(content_type, (0, None))
        size = metadata.get("ContentLength", 0)
        if (media_type != background["type"] or type(size) is not int or not 0 < size <= max_bytes):
            raise home_canvas.HomeCanvasError("InvalidHomeCanvasBackground")


def _save_home_canvas(item, owner_user_id, body):
    if set(body) != {"gameId", "homeCanvas", "expectedHomeRevision"}:
        return _resp(400, {"error": "InvalidHomeCanvasUpdate"})
    if (game_lifecycle.state(item) != "active" or not item.get("isActive", True)
            or item.get("stackPrizeState") in {"closing", "closed"}
            or item.get("archivedAt") or item.get("deletedAt") or item.get("deletionStartedAt")):
        return _resp(409, {"error": "GameInactive"})
    current_canvas = home_canvas.resolved(item, owner_user_id)
    current_revision = item.get("homeRevision") or home_canvas.revision(current_canvas)
    if not isinstance(body["expectedHomeRevision"], str) or not body["expectedHomeRevision"]:
        return _resp(400, {"error": "InvalidHomeCanvasRevision"})
    if body["expectedHomeRevision"] != current_revision:
        return _resp(409, {"error": "HomeCanvasChanged", "homeRevision": current_revision})
    try:
        canvas = home_canvas.validate(body["homeCanvas"], owner_user_id)
        home_canvas.validate_availability(canvas, item)
        if not _is_user_pro(_get_user(owner_user_id)):
            for orientation in ("landscape", "portrait"):
                old_composition = current_canvas[orientation]
                new_composition = canvas[orientation]
                if old_composition["background"] != new_composition["background"]:
                    return _resp(403, {"error": "PlanUpgradeRequired"})
                if any(old_composition.get(key) != new_composition.get(key)
                       for key in ("backgroundColor", "accentColor", "color")):
                    return _resp(403, {"error": "PlanUpgradeRequired"})
                previous_colors = {
                    element["id"]: (element.get("color"), element.get("accentColor"))
                    for element in old_composition["items"]
                }
                for element in new_composition["items"]:
                    if (element.get("color"), element.get("accentColor")) != previous_colors.get(element["id"], (None, None)):
                        return _resp(403, {"error": "PlanUpgradeRequired"})
        _home_backgrounds_owned(canvas, owner_user_id)
    except home_canvas.HomeCanvasError as exc:
        return _resp(400, {"error": str(exc)})

    next_revision = home_canvas.next_revision(canvas)
    values = {
        ":canvas": canvas,
        ":revision": next_revision,
        ":now": _iso_now(),
        ":owner": owner_user_id,
        ":active": True,
        ":activeState": "active",
        ":closing": "closing",
        ":closed": "closed",
        ":gameType": item.get("gameType"),
    }
    condition = (
        "attribute_exists(gameId) AND ownerUserId = :owner"
        " AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)"
        " AND attribute_not_exists(deletionStartedAt)"
        " AND #gameType = :gameType"
        " AND (attribute_not_exists(isActive) OR isActive = :active)"
        " AND (attribute_not_exists(lifecycleState) OR lifecycleState = :activeState)"
        " AND (attribute_not_exists(stackPrizeState) OR (stackPrizeState <> :closing AND stackPrizeState <> :closed))"
    )
    if "showRaffleOnHome" in item:
        condition += " AND showRaffleOnHome = :showRaffle"
        values[":showRaffle"] = item["showRaffleOnHome"]
    else:
        condition += " AND attribute_not_exists(showRaffleOnHome)"
    names = {
        "#homeCanvas": "homeCanvas",
        "#homeRevision": "homeRevision",
        "#gameType": "gameType",
    }
    if item.get("homeRevision"):
        condition += " AND #homeRevision = :expected"
        values[":expected"] = current_revision
    elif "homeCanvas" in item:
        condition += " AND attribute_not_exists(#homeRevision) AND attribute_exists(#homeCanvas)"
    else:
        condition += " AND attribute_not_exists(#homeRevision) AND attribute_not_exists(#homeCanvas)"
    try:
        games_table.update_item(
            Key={"gameId": item["gameId"]},
            UpdateExpression="SET #homeCanvas = :canvas, #homeRevision = :revision, updatedAt = :now",
            ConditionExpression=condition,
            ExpressionAttributeNames=names,
            ExpressionAttributeValues=values,
        )
    except ClientError as exc:
        if (exc.response.get("Error") or {}).get("Code") == "ConditionalCheckFailedException":
            return _resp(409, {"error": "HomeCanvasChanged"})
        log("Home canvas update failed", {"gameId": item["gameId"], "error": str(exc)})
        return _resp(500, {"error": "HomeCanvasUpdateFailed"})

    updated = {**item, "homeCanvas": canvas, "homeRevision": next_revision}
    return _resp(200, {
        "ok": True,
        "gameId": item["gameId"],
        "gameType": item["gameType"],
        **_home_canvas_shape(updated),
    })


def _handle_shared_prize_catalog(event, method):
    claims = _get_claims(event)
    owner_id = (claims.get("sub") or "").strip()
    if not owner_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})
    try:
        if method == "POST":
            body = _read_json_body(event)
            if not isinstance(body, dict) or body.get("action") != "upload-url":
                return _resp(400, {"error": "Unsupported shared prize action."})
            if not USER_MEDIA_BUCKET:
                return _resp(500, {"error": "Missing USER_MEDIA_BUCKET env var"})
            if body.get("contentType") != "image/png":
                return _resp(400, {"error": "contentType must be image/png."})
            size = body.get("sizeBytes")
            if type(size) is not int or size < 1 or size > MAX_PRIZE_IMAGE_BYTES:
                return _resp(400, {"error": "Prize image must be between 1 byte and 5 MB."})
            key = f"prizes/{owner_id}/{uuid.uuid4()}.png"
            url = prize_s3.generate_presigned_url(
                "put_object",
                Params={"Bucket": USER_MEDIA_BUCKET, "Key": key, "ContentType": "image/png"},
                ExpiresIn=3600,
            )
            return _resp(200, {"ok": True, "key": key, "uploadUrl": url})
        if method == "GET":
            catalog = shared_prizes.migrate(users_table, games_table, owner_id)
            shared_prizes.synchronize(games_table, owner_id, catalog)
            user = users_table.get_item(Key={"userId": owner_id}, ConsistentRead=True).get("Item") or {}
            output = []
            for prize in catalog:
                item = dict(prize)
                key = item.get("imageKey")
                if key:
                    if not USER_MEDIA_BUCKET:
                        raise RuntimeError("Missing USER_MEDIA_BUCKET for configured prize image.")
                    item["imageUrl"] = prize_s3.generate_presigned_url(
                        "get_object", Params={"Bucket": USER_MEDIA_BUCKET, "Key": key}, ExpiresIn=3600,
                    )
                else:
                    item["imageUrl"] = None
                output.append(item)
            return _resp(200, {
                "ok": True, "catalog": output,
                "revision": int(user.get("sharedPrizeCatalogRevision", 1)),
            })
        if method != "PUT":
            return _resp(405, {"error": f"Method {method} not allowed"})
        body = _read_json_body(event)
        if not isinstance(body, dict) or set(body) != {"catalog", "expectedRevision"}:
            return _resp(400, {"error": "Invalid shared prize catalog request."})
        current = shared_prizes.migrate(users_table, games_table, owner_id)
        current_user = users_table.get_item(Key={"userId": owner_id}, ConsistentRead=True).get("Item") or {}
        revision = int(current_user.get("sharedPrizeCatalogRevision", 1))
        if type(body["expectedRevision"]) is not int or body["expectedRevision"] != revision:
            return _resp(409, {"error": "SharedPrizeCatalogChanged"})
        updated = shared_prizes.validate(body["catalog"])
        current_ids = {prize["id"] for prize in current}
        removed = current_ids - {prize["id"] for prize in updated}
        if removed:
            if prize_inventory.enabled():
                for pid in removed:
                    stock = prize_inventory.balance(dynamodb, owner_id, pid)
                    if stock["initialized"] or stock["assigned"] or stock["historicalAssigned"]:
                        return _resp(409, {"error": "SharedPrizeInUse"})
            for game in shared_prizes._read_games(games_table, owner_id):
                assignments = list((game.get("prizeCatalog") or {}).values())
                program = game.get("stackPrizeProgram") or {}
                assignments.extend(program.get("catalog", []) if isinstance(program, dict) else [])
                ruleta_cfg = (game.get("type") or {}).get("RULETA")
                if isinstance(ruleta_cfg, dict):
                    assignments.extend(ruleta_cfg.get("panels") or [])
                if any(isinstance(item, dict) and item.get("sharedPrizeId") in removed for item in assignments):
                    return _resp(409, {"error": "SharedPrizeInUse"})
        current_images = {prize["id"]: prize.get("imageKey") for prize in current}
        for prize in updated:
            key = prize.get("imageKey")
            if not key:
                continue
            if not (key.startswith(f"prizes/{owner_id}/") or key.startswith(f"games/{owner_id}/")):
                return _resp(400, {"error": "Invalid shared prize image key."})
            if current_images.get(prize["id"]) != key:
                _read_verified_prize_image(key)
        try:
            users_table.update_item(
                Key={"userId": owner_id},
                UpdateExpression="SET sharedPrizeCatalog = :catalog, sharedPrizeCatalogRevision = :next",
                ConditionExpression="sharedPrizeCatalogRevision = :expected AND sharedPrizeCatalogState = :ready",
                ExpressionAttributeValues={
                    ":catalog": updated, ":next": revision + 1,
                    ":expected": revision, ":ready": "ready",
                },
            )
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return _resp(409, {"error": "SharedPrizeCatalogChanged"})
            raise
        try:
            shared_prizes.synchronize(games_table, owner_id, updated)
        except RuntimeError as exc:
            log("Shared prize catalog synchronization failed after catalog save", {
                "error": str(exc), "ownerId": owner_id, "revision": revision + 1,
            })
            return _resp(500, {"error": "SharedPrizeCatalogSyncFailed", "catalogUpdated": True})
        return _resp(200, {"ok": True, "revision": revision + 1})
    except ValueError as exc:
        return _resp(400, {"error": str(exc)})
    except RuntimeError as exc:
        log("Shared prize catalog operation failed", {"error": str(exc), "ownerId": owner_id})
        return _resp(500, {"error": "SharedPrizeCatalogFailed"})

def _new_join_code(length: int = JOIN_CODE_LENGTH) -> str:
    return "".join(random.choice(JOIN_CODE_ALPHABET) for _ in range(length))

def _public_game_shape(item: dict, include_prize_catalog: bool = True) -> dict:
    # Safe shape for clients/players
    shape = {
        "gameId": item.get("gameId"),
        "gameName": item.get("gameName"),
        "gameType": item.get("gameType"),
        "isActive": bool(item.get("isActive", True)),
        "lifecycleState": game_lifecycle.state(item),
        "createdAt": item.get("createdAt"),
        "maxPlayers": item.get("maxPlayers"),
        "showRaffleOnHome": item.get("showRaffleOnHome", True),
        "prizeNotification": stack_prizes.notification_channels(item),
        "participantFields": effective_participant_fields(item),
    }
    shape = {k: v for k, v in shape.items() if v is not None}
    # Always the effective (legacy-resolved) pair, so clients never guess defaults.
    shape.update(resolve_game_access(item))
    if (item.get("gameType") or "").upper() == "RULETA":
        shape["type"] = {"RULETA": ruleta_game_config(item)}
        shape["ruletaConfigStored"] = "RULETA" in item.get("type", {})
    if include_prize_catalog and "prizeCatalog" in item:
        shape["prizeCatalog"] = _serialize_prize_catalog(item)
    return shape


def _operator_game_shape(item: dict, include_prize_catalog: bool = True, review_version: int = 1) -> dict:
    shape = _public_game_shape(item, include_prize_catalog)
    if "setupReview" in item:
        shape["setupReview"] = _review_for_client(item["setupReview"], review_version)
    return shape


def _serialize_prize_catalog(item: dict) -> dict:
    owner_id = item.get("ownerUserId") or ""
    shared_catalog = (_get_user(owner_id) or {}).get("sharedPrizeCatalog") or []
    return serialize_prize_catalog(
        item.get("prizeCatalog") or {}, owner_id, item.get("gameId") or "", USER_MEDIA_BUCKET,
        prize_s3.generate_presigned_url, shared_catalog=shared_catalog,
    )


def _stack_prize_settings(payload, item):
    if item.get("gameType") in ("STACK", "BASKET", "DRIVE") and "stackPrizeProgram" in item:
        payload["prizeCatalog"] = {}
        payload["stackPrizeProgram"] = stack_prizes.program_view(
            stack_prizes.effective_program(dynamodb, item), item)
        payload["stackPrizeRules"] = stack_prizes.promotional_rules(item)
        payload["stackPrizeState"] = item.get("stackPrizeState", "open")
        payload["game"]["isActive"] = bool(item.get("isActive", True))


def _get_game(game_id: str):
    return games_table.get_item(Key={"gameId": game_id}).get("Item")


def _read_verified_prize_image(key: str) -> bytes:
    try:
        head = prize_s3.head_object(Bucket=USER_MEDIA_BUCKET, Key=key)
        size = head.get("ContentLength")
        if type(size) is not int or size < 1 or size > MAX_PRIZE_IMAGE_BYTES:
            raise ValueError("Prize image must be between 1 byte and 5 MB.")
        response = prize_s3.get_object(Bucket=USER_MEDIA_BUCKET, Key=key)
        body = response["Body"]
        try:
            data = bytearray()
            while len(data) <= MAX_PRIZE_IMAGE_BYTES:
                chunk = body.read(min(64 * 1024, MAX_PRIZE_IMAGE_BYTES + 1 - len(data)))
                if not chunk:
                    break
                data.extend(chunk)
        finally:
            close = getattr(body, "close", None)
            if close:
                close()
        if len(data) != size:
            raise ValueError("Prize image size does not match the uploaded object.")
        image = bytes(data)
        validate_png(image)
        return image
    except ClientError as exc:
        code = (exc.response.get("Error") or {}).get("Code")
        if code in {"NoSuchKey", "NotFound", "404"}:
            raise ValueError("Prize image upload was not found.") from exc
        log("Prize image object verification failed", {"key": key, "error": str(exc)})
        raise RuntimeError("Could not verify prize image upload.") from exc


def _handle_prize_upload_url(event):
    if not USER_MEDIA_BUCKET:
        return _resp(500, {"error": "Missing USER_MEDIA_BUCKET env var"})
    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "Invalid JSON body"})
    game_id = body.get("gameId")
    slot = body.get("slot")
    file_name = body.get("fileName")
    content_type = body.get("contentType")
    size_bytes = body.get("sizeBytes")
    if not isinstance(game_id, str) or not is_valid_join_code(game_id.strip()):
        return _resp(400, {"error": "Invalid gameId."})
    game_id = game_id.strip()
    if not isinstance(slot, str) or slot not in {"validation", "ranking", "raffle"}:
        return _resp(400, {"error": "slot must be validation, ranking, or raffle."})
    if not isinstance(file_name, str) or not file_name.strip():
        return _resp(400, {"error": "fileName is required."})
    if content_type != "image/png":
        return _resp(400, {"error": "contentType must be image/png."})
    if type(size_bytes) is not int or size_bytes < 1 or size_bytes > MAX_PRIZE_IMAGE_BYTES:
        return _resp(400, {"error": "Prize image must be between 1 byte and 5 MB."})

    item = _get_game(game_id)
    if not item or item.get("deletedAt"):
        return _resp(404, {"error": "GameNotFound", "gameId": game_id})
    if (item.get("ownerUserId") or "") != owner_user_id:
        return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})
    if item.get("archivedAt"):
        return _resp(409, {"error": "GameArchived"})
    raffle_enabled = _is_user_pro(_get_user(owner_user_id))
    if slot not in allowed_prize_slots(item.get("gameType") or "", raffle_enabled):
        return _resp(400, {"error": f"The {slot} prize is not supported for this game or plan."})

    key = f"games/staged/{owner_user_id}/{game_id}/{slot}/{uuid.uuid4()}.png"
    try:
        upload_url = prize_s3.generate_presigned_url(
            "put_object",
            Params={
                "Bucket": USER_MEDIA_BUCKET,
                "Key": key,
                "ContentType": "image/png",
                "Tagging": "staged=true",
            },
            ExpiresIn=3600,
        )
    except ClientError as exc:
        log("Prize image upload URL creation failed", {"gameId": game_id, "error": str(exc)})
        return _resp(500, {"error": "UploadUrlCreationFailed"})
    return _resp(200, {"ok": True, "key": key, "uploadUrl": upload_url})

def _quiz_enabled_from_game(game_item: dict) -> bool:
    order = game_item.get("quizOrder") or []
    return isinstance(order, list) and len(order) > 0

def _raffle_winner_row(winner) -> dict | None:
    if not isinstance(winner, dict):
        return None
    username = winner.get("username")
    if not (isinstance(username, str) and username.strip()):
        # Winners stored before the Web-only migration only kept their historical display name here.
        username = winner.get("instagramUsername")
    row = {
        "playerId": winner.get("playerId"),
        "username": username.strip() if isinstance(username, str) and username.strip() else None,
        "wonAt": winner.get("wonAt"),
    }
    if winner.get("validationCode") is not None:
        row["validationCode"] = winner.get("validationCode")
    return row


def _raffle_winners_from_game(game_item: dict) -> list:
    winners = game_item.get("raffleWinners") or []
    if not isinstance(winners, list):
        return []
    return [row for row in (_raffle_winner_row(w) for w in winners) if row is not None]


def _get_player_prize_delivered(game_id: str, player_id: int, game_type: str) -> bool:
    """Read type.<gameType>.prizeDelivered for a specific player, default False."""
    try:
        resp = gp_table.get_item(Key={"gameId": game_id, "playerId": int(player_id)})
    except ClientError as e:
        log("GetPlayerFailed", {"error": str(e), "gameId": game_id, "playerId": player_id})
        return False
    it = resp.get("Item") or {}
    t = it.get("type") or {}
    blob = t.get((game_type or "").upper()) or {}
    return bool(blob.get("prizeDelivered", False))


EMPAREJA2_CATALOG_ID = "EMPAREJA2#CHARACTERS#v1"
def _empareja2_catalog_pair_count() -> int:
    """Count distinct pair groups in the current empareja2 character catalog."""
    return len(empareja2_catalog.group_items(_empareja2_catalog_items()))


def _empareja2_catalog_items():
    items = []
    kwargs = {"KeyConditionExpression": Key("catalogId").eq(EMPAREJA2_CATALOG_ID), "ConsistentRead": True}
    while True:
        resp = catalog_table.query(**kwargs)
        items.extend(resp.get("Items") or [])
        lek = resp.get("LastEvaluatedKey")
        if not lek:
            break
        kwargs["ExclusiveStartKey"] = lek
    return items


def _handle_empareja2_catalog(event):
    owner = (_get_claims(event).get("sub") or "").strip()
    if not owner:
        return _resp(401, {"error": "Unauthorized"})
    game_id = (_get_query_params(event).get("gameId") or "").strip()
    if not is_valid_join_code(game_id):
        return _resp(400, {"error": "InvalidGameId"})
    game = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
    if not game or game.get("ownerUserId") != owner:
        return _resp(404, {"error": "GameNotFound"})
    if game.get("gameType") != "EMPAREJA2":
        return _resp(400, {"error": "InvalidGameType"})
    bucket = os.environ.get("CHAR_BUCKET")
    if not bucket:
        return _resp(503, {"error": "CatalogImagesUnavailable"})
    pairs = []
    for group, items in empareja2_catalog.group_items(_empareja2_catalog_items()):
        characters = []
        for item in items:
            name = item.get("characterName") or "Personaje"
            key = item.get("imageKey") or f"{name}.png"
            characters.append({
                "id": empareja2_catalog.character_id(item),
                "name": name,
                "imageUrl": prize_s3.generate_presigned_url(
                    "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600,
                ),
            })
        pairs.append({"id": group, "characters": characters})
    return _resp(200, {"ok": True, "pairs": pairs})


def _handle_empareja2_contributions(event, method):
    owner = (_get_claims(event).get("sub") or "").strip()
    if not owner:
        return _resp(401, {"error": "Unauthorized"})
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "InvalidBody"})
    game_id = body.get("gameId")
    if not isinstance(game_id, str) or not is_valid_join_code(game_id):
        return _resp(400, {"error": "InvalidGameId"})
    game = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
    if not game or game.get("ownerUserId") != owner:
        return _resp(404, {"error": "GameNotFound"})
    if game.get("gameType") != "EMPAREJA2":
        return _resp(400, {"error": "InvalidGameType"})
    if game_lifecycle.state(game) != "active" or game.get("archivedAt") or game.get("deletedAt") or game.get("deletionStartedAt"):
        return _resp(409, {"error": "GameInactive"})
    char_bucket = os.environ.get("CHAR_BUCKET")
    if not USER_MEDIA_BUCKET or not char_bucket:
        return _resp(503, {"error": "CatalogImagesUnavailable"})
    try:
        if method == "POST":
            result = empareja2_contributions.upload_url(prize_s3, USER_MEDIA_BUCKET, owner, game_id, body)
        elif method == "PUT":
            result = empareja2_contributions.publish(
                dynamodb, games_table, catalog_table, prize_s3, USER_MEDIA_BUCKET, char_bucket,
                owner, game, body, _empareja2_catalog_items(),
            )
        else:
            return _resp(405, {"error": "Method not allowed"})
        return _resp(200, result)
    except empareja2_contributions.CatalogError as exc:
        return _resp(exc.status, {"error": exc.code})

def _get_path(event):
    return (
        event.get("rawPath")
        or event.get("path")
        or event.get("requestContext", {}).get("http", {}).get("path")
        or ""
    )

def _load_default_quiz_from_catalog(game_type: str, game_id: str):
    """
    Returns (quizOrder, quizQuestions) or (None, None)
    """
    # TODO: now hardcoded to use always v1
    catalog_id = f"{game_type}#QUIZ#v1"

    items = []
    last = None
    while True:
        kwargs = {
            "KeyConditionExpression": Key("catalogId").eq(catalog_id),
        }
        if last:
            kwargs["ExclusiveStartKey"] = last

        resp = catalog_table.query(**kwargs)
        items.extend(resp.get("Items") or [])
        last = resp.get("LastEvaluatedKey")
        if not last:
            break

    if not items:
        return None, None

    # ordenar por orderIndex
    items.sort(key=lambda x: int(x.get("orderIndex", 0)))

    quiz_order = []
    quiz_questions = {}

    for it in items:
        qid = it.get("questionId")
        text = it.get("text")
        options = it.get("options") or []

        if not qid or not text or not options:
            continue

        quiz_order.append(qid)

        quiz_questions[qid] = {
            "text": text,
            "options": [
                {
                    "title": o["title"],
                    "payload": f"{game_id}_{qid}_{o['answerId']}",
                }
                for o in options
            ],
        }

    if not quiz_order:
        return None, None

    return quiz_order, quiz_questions


# ---------------- GET ----------------
def _handle_get(event):
    """
    GET /v1/game (AUTH REQUIRED for all cases)

    Supports (priority):
      1) ?gameId=XXXXXX   -> fetch by PK (owner only)
      2) ?gameName=...    -> fetch by GSI_GAMENAME (owner only, if exists)
      3) ?gameType=TYPE   -> list user's games by type
      4) (no params)      -> list all user's games
    """
    params = _get_query_params(event)
    review_version = 2 if params.get("reviewVersion") == "2" else 1
    body = _read_json_body(event) or {}

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})

    game_id   = (params.get("gameId")   or body.get("gameId")   or "").strip()
    game_name = (params.get("gameName") or body.get("gameName") or "").strip()
    game_type_raw = (params.get("gameType") or body.get("gameType") or "").strip()

    # ---------------- 1) gameId ----------------
    if game_id:
        try:
            resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
            item = resp.get("Item")
        except ClientError as e:
            log("GetItem failed", {"error": str(e)})
            return _resp(500, {"error": "GetItemFailed", "detail": str(e)})

        if not item or item.get("deletedAt"):
            return _resp(404, {"error": "GameNotFound", "gameId": game_id})

        # owner only
        if (item.get("ownerUserId") or "") != owner_user_id:
            return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})

        if item.get("archivedAt") or item.get("deletedAt"):
            return _resp(404, {"error": "GameNotFound", "gameId": game_id})
        if params.get("home") == "true":
            try:
                return _resp(200, {
                    "ok": True,
                    "gameId": item["gameId"],
                    "gameType": item["gameType"],
                    **_home_canvas_shape(item),
                })
            except home_canvas.HomeCanvasError as exc:
                return _resp(409, {"error": str(exc)})

        if params.get("form") == "true":
            try:
                return _resp(200, _json_sanitize(game_forms.operator_shape(dynamodb, item)))
            except game_forms.FormError as exc:
                return _resp(exc.status, {"error": exc.code})
        if item.get("archivedAt"):
            return _resp(404, {"error": "GameNotFound", "gameId": game_id})
        if params.get("configuration") != "true" and not item.get("isActive", True) and not item.get("lifecycleState") and not (
            item.get("gameType") in ("STACK", "BASKET", "DRIVE") and item.get("stackPrizeState") in ("closing", "closed")
        ):
            return _resp(403, {"error": "GameInactive", "gameId": game_id})

        game_shape = _operator_game_shape(item, include_prize_catalog=False, review_version=review_version)
        payload = {"ok": True, "game": game_shape}
        try:
            payload.update(_home_canvas_shape(item))
        except home_canvas.HomeCanvasError as exc:
            return _resp(409, {"error": str(exc)})
        try:
            payload.update(game_forms.public_config(item))
        except game_forms.FormError as exc:
            return _resp(exc.status, {"error": exc.code})
        if params.get("configuration") == "true":
            payload["configuration"] = (item.get("type") or {}).get(item.get("gameType"), {})
            payload["rewardConditionsRevision"] = reward_conditions.revision(item.get("prizeCatalog") or {})
        if "stackPrizeProgram" in item and item.get("gameType") in ("STACK", "BASKET", "DRIVE"):
            payload["prizeCatalog"] = {}
        elif "prizeCatalog" in item:
            payload["prizeCatalog"] = _serialize_prize_catalog(item)
        if (item.get("gameType") or "").upper() == "EMPAREJA2":
            payload["settings"] = {"empareja2": (item.get("type") or {}).get("EMPAREJA2") or {}}
            payload["empareja2CatalogPairCount"] = _empareja2_catalog_pair_count()
        elif (item.get("gameType") or "").upper() == "LETRAS":
            raw_letras = (item.get("type") or {}).get("LETRAS") or {}
            payload["settings"] = {"letras": {k: v for k, v in raw_letras.items() if k != "validationTimeLimitSeconds"}}
        elif (item.get("gameType") or "").upper() == "IMPOSTOR":
            payload["settings"] = {"impostor": (item.get("type") or {}).get("IMPOSTOR") or {}}
        elif (item.get("gameType") or "").upper() == "STACK":
            payload["game"]["type"] = {"STACK": stack_game_config(item)}
        elif (item.get("gameType") or "").upper() == "BASKET":
            payload["game"]["type"] = {"BASKET": basket_rules.game_config(item)}
        elif (item.get("gameType") or "").upper() == "DRIVE":
            payload["game"]["type"] = {"DRIVE": drive_rules.game_config(item)}
        _stack_prize_settings(payload, item)
        return _resp(200, payload)

    # ---------------- 2) gameName (optional) ----------------
    if game_name:
        try:
            q = games_table.query(
                IndexName=GSI_GAMENAME,
                KeyConditionExpression=Key("gameName").eq(game_name),
                Limit=5,
            )
            items = q.get("Items", []) or []
        except ClientError as e:
            log("Query by gameName failed", {"error": str(e)})
            return _resp(500, {"error": "QueryFailed", "detail": str(e)})
        except Exception as e:
            log("Query by gameName error", {"error": repr(e)})
            return _resp(500, {"error": "GameNameIndexError", "detail": repr(e)})

        # filtra por owner
        items = [it for it in items if (it.get("ownerUserId") or "") == owner_user_id]

        if not items:
            return _resp(404, {"error": "GameNotFound", "gameName": game_name})

        item = items[0]
        if item.get("archivedAt"):
            return _resp(404, {"error": "GameNotFound", "gameName": game_name})
        if not item.get("isActive", True) and not item.get("lifecycleState") and not (
            item.get("gameType") in ("STACK", "BASKET", "DRIVE") and item.get("stackPrizeState") in ("closing", "closed")
        ):
            return _resp(403, {"error": "GameInactive", "gameName": game_name})

        game_id = item.get("gameId")
        game_type = (item.get("gameType") or "").upper() or "UNKNOWN"

        # ✅ Cache counters en games_table (de assign/validate)
        player_count = item.get("playersCount", 0)
        validated_count = item.get("validatedCount", 0)

        # sanitiza Decimal -> int
        try:
            if isinstance(player_count, Decimal):
                player_count = int(player_count)
            else:
                player_count = int(player_count)
        except Exception:
            player_count = 0

        try:
            if isinstance(validated_count, Decimal):
                validated_count = int(validated_count)
            else:
                validated_count = int(validated_count)
        except Exception:
            validated_count = 0

        payload = {
            "ok": True,
            "game": _operator_game_shape(item, include_prize_catalog=False, review_version=review_version),
            "playerCount": player_count,
            "validatedCount": validated_count,
            "raffleWinners": _raffle_winners_from_game(item),
            "quiz": {
                "enabled": _quiz_enabled_from_game(item),
                "questionsCount": len(item.get("quizOrder") or []) if _quiz_enabled_from_game(item) else 0
            }
        }
        if "prizeCatalog" in item:
            payload["prizeCatalog"] = _serialize_prize_catalog(item)
        # enrich raffleWinners with prizeDelivered flag per player
        try:
            game_type = (item.get("gameType") or "").upper()
            native_raffle = {
                row["playerId"]: row["state"] == "delivered"
                for row in stack_prizes.records(dynamodb, game_id)
                if row.get("condition") == "raffle" and row.get("prize", {}).get("source") == "stand"
            } if item.get("lifecycleState") else {}
            winners_with_flags = []
            for w in payload.get("raffleWinners") or []:
                pid = w.get("playerId")
                delivered = False
                if pid is not None:
                    delivered = _get_player_prize_delivered(game_id, int(pid), game_type)
                    delivered = native_raffle.get(int(pid), delivered)
                row = dict(w)
                row["prizeDelivered"] = delivered
                winners_with_flags.append(row)
            payload["raffleWinners"] = winners_with_flags
        except Exception as e:
            log("RaffleWinnersPrizeDeliveredEnrichFailed", {"error": repr(e), "gameId": game_id})
        if game_type == "EMPAREJA2":
            payload["settings"] = {"empareja2": (item.get("type") or {}).get("EMPAREJA2") or {}}
            payload["empareja2CatalogPairCount"] = _empareja2_catalog_pair_count()
        elif game_type == "IMPOSTOR":
            payload["settings"] = {"impostor": (item.get("type") or {}).get("IMPOSTOR") or {}}
        elif game_type == "STACK":
            payload["game"]["type"] = {"STACK": stack_game_config(item)}
        elif game_type == "BASKET":
            payload["game"]["type"] = {"BASKET": basket_rules.game_config(item)}
        elif game_type == "DRIVE":
            payload["game"]["type"] = {"DRIVE": drive_rules.game_config(item)}
        _stack_prize_settings(payload, item)
        return _resp(200, payload)
    
    # ---------------- 3) & 4) list user's games ----------------
    game_type = game_type_raw.upper() if game_type_raw else None
    if game_type and game_type not in SUPPORTED_GAME_TYPES:
        return _resp(400, {
            "error": f"Unsupported gameType '{game_type_raw}'.",
            "supportedGameTypes": sorted(SUPPORTED_GAME_TYPES),
        })

    archived = params.get("archived", "false")
    if archived not in ("true", "false"):
        return _resp(400, {"error": "archived must be true or false."})
    try:
        query = {
            "IndexName": GSI_OWNER,
            "KeyConditionExpression": Key("ownerUserId").eq(owner_user_id),
        }
        items = []
        while True:
            page = games_table.query(**query)
            items.extend(page.get("Items") or [])
            last_key = page.get("LastEvaluatedKey")
            if not last_key:
                break
            query["ExclusiveStartKey"] = last_key
    except ClientError as e:
        log("Owner query failed", {"error": str(e)})
        return _resp(500, {"error": "OwnerQueryFailed", "detail": str(e)})

    items = [it for it in items if not it.get("deletedAt")
             and bool(it.get("archivedAt")) == (archived == "true")]
    if game_type:
        items = [it for it in items if (it.get("gameType") or "").upper() == game_type]

    items.sort(key=lambda x: (x.get("createdAt") or ""), reverse=True)

    return _resp(200, {
        "ok": True,
        "ownerUserId": owner_user_id,
        "gameType": game_type,
        "count": len(items),
        "games": [
            {
                **_operator_game_shape(it, review_version=review_version),
                "playerCount": _as_int(it.get("playersCount", 0)),
                "isActive": bool(it.get("isActive", True)),
                "lifecycleState": game_lifecycle.state(it),
                **({"archivedAt": it["archivedAt"]} if it.get("archivedAt") else {}),
                **({"deletionStartedAt": it["deletionStartedAt"]} if it.get("deletionStartedAt") else {}),
                **({"stackPrizeState": it.get("stackPrizeState", "open")}
                   if it.get("gameType") in ("STACK", "BASKET", "DRIVE") else {}),
            }
            for it in items
        ],
    })


def _player_admin_game(event):
    params = _get_query_params(event)
    body = _read_json_body(event)
    if not isinstance(body, dict):
        body = {}
    game_id_raw = params.get("gameId") or body.get("gameId")
    if not isinstance(game_id_raw, str) or not game_id_raw.strip():
        return None, _resp(400, {"error": "Missing required field 'gameId'."})
    game_id = game_id_raw.strip()

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return None, _resp(401, {"error": "Missing sub claim (unauthorized)"})

    try:
        item = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
    except ClientError as exc:
        log("PlayerAdminGetGameFailed", {"error": str(exc), "gameId": game_id})
        return None, _resp(500, {"error": "GetItemFailed"})
    if not item:
        return None, _resp(404, {"error": "GameNotFound", "gameId": game_id})
    if (item.get("ownerUserId") or "") != owner_user_id:
        return None, _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})
    return (game_id, owner_user_id, item), None


def _handle_get_players(event):
    game, error = _player_admin_game(event)
    if error:
        return error
    game_id, _, _ = game
    players = []
    kwargs = {
        "KeyConditionExpression": Key("gameId").eq(game_id),
        "ProjectionExpression": "playerId, #username, instagramUsername",
        "ExpressionAttributeNames": {"#username": "username"},
    }
    try:
        while True:
            response = gp_table.query(**kwargs)
            for item in response.get("Items") or []:
                player_id = int(item["playerId"])
                username = item.get("username") or item.get("instagramUsername")
                players.append({
                    "playerId": player_id,
                    "username": username.strip() if isinstance(username, str) and username.strip() else f"Jugador {player_id}",
                })
            last_key = response.get("LastEvaluatedKey")
            if not last_key:
                break
            kwargs["ExclusiveStartKey"] = last_key
    except (ClientError, KeyError, TypeError, ValueError) as exc:
        log("PlayerAdminListFailed", {"error": str(exc), "gameId": game_id})
        return _resp(500, {"error": "PlayerListFailed"})
    return _resp(200, {"ok": True, "players": players})


def _handle_delete_player(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "Invalid JSON body"})
    player_id_raw = body.get("playerId")
    if isinstance(player_id_raw, bool):
        return _resp(400, {"error": "playerId must be a positive integer."})
    try:
        player_id = int(player_id_raw)
        if player_id <= 0 or str(player_id_raw).strip() != str(player_id):
            raise ValueError
    except (TypeError, ValueError):
        return _resp(400, {"error": "playerId must be a positive integer."})

    game, error = _player_admin_game(event)
    if error:
        return error
    game_id, owner_user_id, game_item = game

    if game_item.get("archivedAt") or game_item.get("lifecycleState") in ("closing", "inactive"):
        return _resp(409, {"error": "GameInactive"})
    if game_item.get("gameType") in ("STACK", "BASKET", "DRIVE") and game_item.get("stackPrizeState") in ("closing", "closed"):
        return _resp(409, {"error": "StackClosing", "detail": "The final ranking cannot be changed."})

    try:
        player_response = gp_table.get_item(
            Key={"gameId": game_id, "playerId": player_id},
            ConsistentRead=True,
        )
    except ClientError as exc:
        log("PlayerAdminGetPlayerFailed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
        return _resp(500, {"error": "GetPlayerFailed"})
    player = player_response.get("Item")
    if not player:
        return _resp(404, {"error": "PlayerNotFound", "playerId": player_id})

    identity_mapping = None
    if player.get("email"):
        if not EMAIL_VERIFICATION_TABLE:
            log("PlayerAdminIdentityTableMissing", {"gameId": game_id, "playerId": player_id})
            return _resp(500, {"error": "PlayerIdentityCleanupUnavailable"})
        identity_key = identity_id(PLAYER_TOKEN_SECRET, game_id, player["email"])
        try:
            identity_mapping = dynamodb.Table(EMAIL_VERIFICATION_TABLE).get_item(
                Key={"id": identity_key},
                ConsistentRead=True,
            ).get("Item")
        except ClientError as exc:
            log("PlayerAdminGetIdentityFailed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
            return _resp(500, {"error": "PlayerIdentityCleanupUnavailable"})

    existing_winners = game_item.get("raffleWinners")
    existing_winners = existing_winners if isinstance(existing_winners, list) else []
    remaining_winners = [
        winner for winner in existing_winners
        if not isinstance(winner, dict) or str(winner.get("playerId")) != str(player_id)
    ]
    try:
        player_count = int(game_item.get("playersCount", 0))
        validated_count = int(game_item.get("validatedCount", 0))
        last_player_id = max(int(game_item.get("lastPlayerId", 0)), player_id)
    except (TypeError, ValueError, OverflowError) as exc:
        log("PlayerAdminInvalidGameCounters", {"error": str(exc), "gameId": game_id})
        return _resp(500, {"error": "InvalidGameCounters"})

    update_expression = (
        "SET playersCount = :playersCount, raffleWinners = :winners, "
        "lastPlayerId = :lastPlayerId, updatedAt = :now"
    )
    values = {
        ":playersCount": max(0, player_count - 1),
        ":winners": remaining_winners,
        ":lastPlayerId": last_player_id,
        ":now": _iso_now(),
        ":owner": owner_user_id,
    }
    conditions = ["ownerUserId = :owner", "attribute_exists(gameId)"]
    if "isActive" in game_item:
        conditions.append("isActive = :expectedActive")
        values[":expectedActive"] = game_item["isActive"]
    else:
        conditions.append("attribute_not_exists(isActive)")
    if game_item.get("gameType") in ("STACK", "BASKET", "DRIVE") and "stackPrizeProgram" in game_item:
        revision = game_item.get("stackPrizeRevision", 0)
        update_expression += ", stackPrizeRevision = :nextRevision"
        values[":nextRevision"] = revision + 1
        if revision == 0:
            conditions.append("attribute_not_exists(stackPrizeRevision)")
        else:
            conditions.append("stackPrizeRevision = :previousRevision")
            values[":previousRevision"] = revision
    if "playersCount" in game_item:
        conditions.append("playersCount = :expectedPlayersCount")
        values[":expectedPlayersCount"] = game_item["playersCount"]
    else:
        conditions.append("attribute_not_exists(playersCount)")
    if "raffleWinners" in game_item:
        conditions.append("raffleWinners = :expectedWinners")
        values[":expectedWinners"] = game_item["raffleWinners"]
    else:
        conditions.append("attribute_not_exists(raffleWinners)")
    release = None
    if game_item.get("lifecycleState") or "stackPrizeProgram" in game_item:
        try:
            release = stack_prizes.release_player(dynamodb, game_item, player_id)
        except (stack_prizes.PrizeError, prize_inventory.InventoryError) as exc:
            log("PlayerAdminPrizeReleaseFailed", {"error": exc.code, "gameId": game_id, "playerId": player_id})
            return _resp(exc.status, {"error": exc.code})
        if release["sets"]:
            update_expression += ", " + ", ".join(release["sets"])
            values.update(release["values"])
            conditions.extend(release["conditions"])
            if ("stackPrizeStock = :releasedStock" in release["sets"]
                    and not any("stackPrizeRevision" in condition for condition in conditions)):
                conditions.append("stackPrizeStock = :previousStock")
                values[":previousStock"] = game_item["stackPrizeStock"]
    if player.get("validated"):
        update_expression += ", validatedCount = :validatedCount"
        values[":validatedCount"] = max(0, validated_count - 1)
        if "validatedCount" in game_item:
            conditions.append("validatedCount = :expectedValidatedCount")
            values[":expectedValidatedCount"] = game_item["validatedCount"]
        else:
            conditions.append("attribute_not_exists(validatedCount)")

    transaction = [
        {
            "Update": {
                "TableName": GAMES_TABLE,
                "Key": {"gameId": game_id},
                "UpdateExpression": update_expression,
                "ConditionExpression": " AND ".join(conditions),
                "ExpressionAttributeValues": values,
                **({"ExpressionAttributeNames": release["names"]} if release and release["names"] else {}),
            }
        },
        {
            "Delete": {
                "TableName": GAMEPLAYER_TABLE,
                "Key": {"gameId": game_id, "playerId": player_id},
                "ConditionExpression": "attribute_exists(gameId) AND attribute_exists(playerId)",
            }
        },
    ]
    if identity_mapping and str(identity_mapping.get("playerId")) == str(player_id):
        transaction.append({
            "Delete": {
                "TableName": EMAIL_VERIFICATION_TABLE,
                "Key": {"id": identity_key},
                "ConditionExpression": "playerId = :removedPlayerId",
                "ExpressionAttributeValues": {":removedPlayerId": player_id},
            }
        })
    try:
        transaction.extend(client_index.delete_actions(
            dynamodb, owner_user_id, game_id, player, PLAYER_TOKEN_SECRET,
        ))
    except (client_index.ClientIndexError, KeyError, ValueError) as exc:
        log("PlayerAdminClientIndexCleanupFailed", {
            "error": str(exc), "gameId": game_id, "playerId": player_id,
        })
        return _resp(500, {"error": "PlayerIdentityCleanupUnavailable"})
    if release:
        transaction.extend(release["operations"])
    if len(transaction) > 100:
        return _resp(409, {"error": "PlayerHasTooManyAwards"})
    try:
        dynamodb.meta.client.transact_write_items(TransactItems=transaction)
    except ClientError as exc:
        code = (exc.response.get("Error") or {}).get("Code")
        reasons = exc.response.get("CancellationReasons") or []
        conditional_failure = code == "TransactionCanceledException" and any(
            reason.get("Code") == "ConditionalCheckFailed" for reason in reasons
        )
        if conditional_failure:
            return _resp(409, {"error": "PlayerChanged", "detail": "Refresh the player list and retry."})
        log("PlayerAdminDeleteFailed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
        return _resp(500, {"error": "PlayerDeleteFailed"})

    if release:
        try:
            current = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
            if current:
                stack_prizes.reassign_ranking(dynamodb, current)
        except Exception as exc:  # The removal is committed; ranking prizes can be re-granted later.
            log("PlayerAdminRankingReassignFailed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
        return _resp(200, {"ok": True, "playerId": player_id, "releasedAwards": len(release["voided"])})
    return _resp(200, {"ok": True, "playerId": player_id})


# ---------------- POST ----------------
def _handle_post(event):
    """
    Create game (auth required).
    body: { "gameType": "...", "gameName": "..."? }
    - gameId is a 6-char alphanumeric join code (PK).
    - FREE plan: max 1 game (uses GSI_OWNER).
    - Optional uniqueness check for gameName if you created GSI_GAMENAME.
    """
    body = _read_json_body(event)
    if body is None:
        return _resp(400, {"error": "Invalid JSON body"})

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})

    game_type_raw = (body.get("gameType") or "").strip()
    game_name = (body.get("gameName") or "").strip()

    if not game_type_raw:
        return _resp(400, {"error": "Missing required field 'gameType'."})

    game_type = game_type_raw.upper()
    if game_type not in SUPPORTED_GAME_TYPES:
        return _resp(400, {
            "error": f"Unsupported gameType '{game_type_raw}'.",
            "supportedGameTypes": sorted(SUPPORTED_GAME_TYPES),
        })

    if "showRaffleOnHome" in body and type(body["showRaffleOnHome"]) is not bool:
        return _resp(400, {"error": "showRaffleOnHome must be a boolean."})

    if ("playMode" in body and body["playMode"] is None) or (
        "joinChannel" in body and body["joinChannel"] is None
    ):
        return _resp(400, {"error": "playMode must be 'mobile' and joinChannel must be 'web'."})
    try:
        access = access_for_create(game_type, body.get("playMode"), body.get("joinChannel"))
    except GameAccessError as exc:
        return _resp(400, {"error": str(exc)})

    try:
        if "participantFields" in body and body["participantFields"] is None:
            raise ValueError("participantFields must be an object.")
        participant_fields = normalize_participant_fields(game_type, body.get("participantFields"), strict=True)
        if "participantFields" in body:
            from stand_common import kivly_registration
            resolved = kivly_registration.apply_account_settings(
                dynamodb, {"gameType": game_type, "ownerUserId": owner_user_id},
            )
            validate_participant_phone_requirement(resolved, participant_fields)
    except ValueError as exc:
        return _resp(400, {"error": str(exc)})

    ruleta_config = None
    if game_type == "RULETA":
        settings = body.get("settings", {})
        if not isinstance(settings, dict):
            return _resp(400, {"error": "settings must be an object."})
        if "ruleta" in settings and not isinstance(settings["ruleta"], dict):
            return _resp(400, {"error": "settings.ruleta must be an object."})
        ruleta_raw = settings.get("ruleta")
        shared_catalog = None
        if isinstance(ruleta_raw, dict) and (
            any(isinstance(p, dict) and p.get("sharedPrizeId") for p in (ruleta_raw.get("panels") or []))
            or ruleta_raw.get("prizeReservations")
        ):
            shared_catalog = shared_prizes.migrate(users_table, games_table, owner_user_id)
        try:
            ruleta_config = validate_ruleta_config(ruleta_raw, shared_catalog=shared_catalog)
        except ValueError as exc:
            return _resp(400, {"error": str(exc)})
    stack_config = None
    if game_type == "STACK":
        settings = body.get("settings", {})
        if not isinstance(settings, dict):
            return _resp(400, {"error": "settings must be an object."})
        if "stack" in settings and not isinstance(settings["stack"], dict):
            return _resp(400, {"error": "settings.stack must be an object."})
        try:
            stack_config = validate_stack_config(settings.get("stack"))
        except ValueError as exc:
            return _resp(400, {"error": str(exc)})
    if game_type == "BASKET":
        settings = body.get("settings", {})
        if not isinstance(settings, dict):
            return _resp(400, {"error": "settings must be an object."})
        if "basket" in settings and settings["basket"] != basket_rules.BASKET_CONFIG:
            return _resp(400, {"error": "BASKET mechanics are fixed for configVersion '1'."})
    if game_type == "DRIVE":
        settings = body.get("settings", {})
        if not isinstance(settings, dict):
            return _resp(400, {"error": "settings must be an object."})
        if "drive" in settings and settings["drive"] != drive_rules.DRIVE_CONFIG:
            return _resp(400, {"error": "DRIVE mechanics are fixed for configVersion '1'."})

    # Plan enforcement: FREE => only 1 game
    user_item = _get_user(owner_user_id)
    is_pro = _is_user_pro(user_item)

    if not is_pro:
        try:
            q = games_table.query(
                IndexName=GSI_OWNER,
                KeyConditionExpression=Key("ownerUserId").eq(owner_user_id),
                Limit=1,
                ProjectionExpression="gameId",
            )
        except ClientError as e:
            log("Owner query failed", {"error": str(e)})
            return _resp(500, {"error": "OwnerQueryFailed", "detail": str(e)})

        if q.get("Items"):
            return _resp(403, {
                "error": "FREE plan limit reached",
                "detail": "On FREE you can only create 1 game. Upgrade to create more."
            })

    # Optional: enforce unique gameName (ONLY if you created gsi-gameName)
    if game_name:
        try:
            existing = games_table.query(
                IndexName=GSI_GAMENAME,
                KeyConditionExpression=Key("gameName").eq(game_name),
                Limit=1,
                ProjectionExpression="gameId",
            )
            if existing.get("Items"):
                return _resp(409, {"error": "Game name already exists.", "gameName": game_name})
        except ClientError as e:
            log("GameName uniqueness check failed", {"error": str(e)})
            return _resp(500, {"error": "GameNameCheckFailed", "detail": str(e)})

    now = _iso_now()
    max_players = 25 if not is_pro else 9000

    # Generate unique join code (gameId) with retries
    game_id = None
    last_err = None

    for _ in range(JOIN_CODE_MAX_ATTEMPTS):
        candidate = _new_join_code()
        requires_validation = True
        item = {
            "gameId": candidate,
            "ownerUserId": owner_user_id,
            "gameType": game_type,
            "gameName": game_name or None,
            "isActive": True,
            "maxPlayers": max_players,
            "validationCodes": {},
            "validationCodesInitialized": True,
            "validationCodeCounter": 0,
            "validationCodeOffset": secrets.randbelow(9000),
            "playersCount": 0,
            "validatedCount": 0,
            "raffleWinners": [],
            "showRaffleOnHome": body.get("showRaffleOnHome", True),
            "homeCanvas": home_canvas.empty(),
            "setupReview": _initial_setup_review(),
            "requiresValidation": requires_validation,
            "playMode": access["playMode"],
            "joinChannel": access["joinChannel"],
            "createdAt": now,
            "updatedAt": now,
        }
        if game_type == "RULETA":
            item["type"] = {"RULETA": ruleta_config}
        item = {k: v for k, v in item.items() if v is not None}

        quiz_order, quiz_questions = _load_default_quiz_from_catalog(game_type, candidate)

        if quiz_order:
            item["quizOrder"] = quiz_order
            item["quizQuestions"] = quiz_questions

        item["participantFields"] = participant_fields
        if game_type == "STACK":
            item["type"] = {"STACK": stack_config}
            item["requiresValidation"] = False
        if game_type == "BASKET":
            item["type"] = {"BASKET": dict(basket_rules.BASKET_CONFIG)}
            item["requiresValidation"] = False
        if game_type == "DRIVE":
            item["type"] = {"DRIVE": dict(drive_rules.DRIVE_CONFIG)}
            item["requiresValidation"] = False
        item["kivly"] = {"enabled": False}
        
        try:
            games_table.put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(gameId)",
            )
            game_id = candidate
            public_item = {
                key: value for key, value in item.items()
                if key not in {"validationCodes", "validationCodesInitialized", "validationCodeCounter", "validationCodeOffset"}
            }
            public_item["setupReview"] = _review_for_client(public_item["setupReview"], 1)
            return _resp(201, {"message": "Game created successfully", "game": public_item})
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code == "ConditionalCheckFailedException":
                # collision -> retry
                last_err = e
                continue
            last_err = e
            log("Create failed", {"error": str(e)})
            return _resp(500, {"error": "CreateFailed", "detail": str(e)})

    log("Join code generation exhausted", {"error": str(last_err) if last_err else "unknown"})
    return _resp(500, {
        "error": "GameIdGenerationFailed",
        "detail": "Unable to generate unique join code. Retry."
    })

# ---------------- PUT ----------------

def _handle_put(event):
    """
    Update game (owner only).
    body: { "gameId": "XXXXXX", "isActive": true/false?, "settings": { "empareja2": { "numPairs": N?, "maxValidations": M? } }? }
    - isActive: optional boolean. If provided, updates isActive and updatedAt.
    - settings.empareja2: optional. If provided, merges into type.EMPAREJA2 (numPairs: int >= 1 or None, maxValidations: int >= 0 or None).
    - settings.letras: optional. Merges into type.LETRAS (objectiveWord, always stored uppercase; optional primaryColor/accentColor).
    - setupReview: exclusive update with {section, confirmed, expectedRevision} or
      {finish: true, expectedRevision}. Returns persisted setupReview; all six
      sections must be confirmed before finishing. Missing setupReview means
      a legacy event is exempt. Review completion does not change isActive.
    """
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "Invalid JSON body"})

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})

    game_id = body.get("gameId")
    game_id = game_id.strip() if isinstance(game_id, str) else ""
    if not game_id:
        return _resp(400, {"error": "Missing required field 'gameId'."})
    prize_catalog_supplied = "prizeCatalog" in body
    raw_prize_catalog = body.get("prizeCatalog")

    is_active = body.get("isActive", None)
    settings = body.get("settings") or {}
    if not isinstance(settings, dict):
        return _resp(400, {"error": "settings must be an object."})
    if "stack" in settings and not isinstance(settings["stack"], dict):
        return _resp(400, {"error": "settings.stack must be an object."})
    if "basket" in settings and not isinstance(settings["basket"], dict):
        return _resp(400, {"error": "settings.basket must be an object."})
    if "drive" in settings and not isinstance(settings["drive"], dict):
        return _resp(400, {"error": "settings.drive must be an object."})
    empareja2_settings = settings.get("empareja2")
    prize_update = settings.get("prizeDelivered")
    letras_settings = settings.get("letras")
    impostor_settings = settings.get("impostor")
    stack_settings = settings.get("stack")
    basket_settings = settings.get("basket")
    drive_settings = settings.get("drive")
    if "ruleta" in settings and not isinstance(settings["ruleta"], dict):
        return _resp(400, {"error": "settings.ruleta must be an object."})
    ruleta_settings = settings.get("ruleta")
    participant_fields = body.get("participantFields")
    if "participantFields" in body and participant_fields is None:
        return _resp(400, {"error": "participantFields must be an object."})
    join_channel = body.get("joinChannel")
    play_mode = body.get("playMode")
    if "showRaffleOnHome" in body and type(body["showRaffleOnHome"]) is not bool:
        return _resp(400, {"error": "showRaffleOnHome must be a boolean."})
    if "prizeNotification" in body:
        try:
            prize_notification = stack_prizes.validate_notification(body["prizeNotification"])
        except stack_prizes.PrizeError as exc:
            return _resp(400, {"error": exc.code})

    if ("playMode" in body and play_mode is None) or (
        "joinChannel" in body and join_channel is None
    ):
        return _resp(400, {"error": "playMode must be 'mobile' and joinChannel must be 'web'."})

    # At least one update
    if (
        is_active is None
        and not empareja2_settings
        and not prize_update
        and not letras_settings
        and not impostor_settings
        and stack_settings is None
        and basket_settings is None
        and drive_settings is None
        and ruleta_settings is None
        and participant_fields is None
        and join_channel is None
        and play_mode is None
        and "showRaffleOnHome" not in body
        and "prizeNotification" not in body
        and not prize_catalog_supplied
        and "archived" not in body
        and "rewardConditions" not in body
        and "form" not in body
        and "homeCanvas" not in body
        and "expectedHomeRevision" not in body
        and "setupReview" not in body
    ):
        return _resp(400, {"error": "Provide at least one game update, including 'prizeCatalog'."})

    now = _iso_now()

    try:
        resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
        item = resp.get("Item")
    except ClientError as e:
        log("GetItem failed on PUT", {"error": str(e)})
        return _resp(500, {"error": "GetItemFailed", "detail": str(e)})

    if not item:
        return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
    if (item.get("ownerUserId") or "") != owner_user_id:
        return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})

    if participant_fields is not None:
        try:
            participant_fields = normalize_participant_fields(item.get("gameType") or "", participant_fields, strict=True)
            from stand_common import kivly_registration
            proposed_meta = {**item, **({"prizeNotification": prize_notification}
                                      if "prizeNotification" in body else {})}
            resolved = kivly_registration.apply_account_settings(dynamodb, proposed_meta)
            validate_participant_phone_requirement(resolved, participant_fields)
        except ValueError as exc:
            return _resp(400, {"error": str(exc)})
        if "formConfig" in item and participant_fields != normalize_participant_fields(item["gameType"], item.get("participantFields")):
            return _resp(409, {"error": "FormEditorRequired"})

    if "setupReview" in body:
        return _save_setup_review(item, owner_user_id, body)

    if "archived" in body:
        if body["archived"] is not False or set(body) != {"gameId", "archived"}:
            return _resp(400, {"error": "Unarchive requires only gameId and archived=false."})
        try:
            updated = game_lifecycle.unarchive(dynamodb, item)
            return _resp(200, _json_sanitize({"message": "Game unarchived successfully", "game": updated}))
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"error": exc.code})
    if item.get("archivedAt"):
        return _resp(409, {"error": "GameArchived"})
    if "homeCanvas" in body or "expectedHomeRevision" in body:
        try:
            return _save_home_canvas(item, owner_user_id, body)
        except home_canvas.HomeCanvasError as exc:
            return _resp(400, {"error": str(exc)})
    if isinstance(prize_update, dict) and prize_update.get("delivered") is True and game_forms.moment(item) == "prize":
        pid = _as_int(prize_update.get("playerId"))
        recipient = gp_table.get_item(
            Key={"gameId": game_id, "playerId": pid or 0}, ConsistentRead=True,
        ).get("Item") or {}
        if game_forms.pending(item, recipient, "prize"):
            return _resp(409, {"error": "QuizRequired"})
    if "isActive" in body:
        if type(is_active) is not bool or set(body) != {"gameId", "isActive"}:
            return _resp(400, {"error": "Activity updates require only gameId and boolean isActive."})
        try:
            updated = game_lifecycle.change_active(dynamodb, item, is_active)
            return _resp(200, _json_sanitize({"message": "Game updated successfully", "game": updated}))
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"error": exc.code})
    if isinstance(prize_update, dict) and item.get("lifecycleState"):
        if set(body) != {"gameId", "settings"} or set(settings) != {"prizeDelivered"}:
            return _resp(400, {"error": "Prize delivery cannot be combined with configuration changes."})
        pid = _as_int(prize_update.get("playerId"))
        if pid is None or pid < 1 or prize_update.get("gameType") != item.get("gameType"):
            return _resp(400, {"error": "Invalid prize recipient."})
        award = next((row for row in stack_prizes.records(dynamodb, game_id)
                      if row.get("playerId") == pid and row.get("condition") == "raffle"
                      and row.get("id", "").startswith("award_")), None)
        if award:
            if prize_update.get("delivered") is not True:
                return _resp(409, {"error": "AwardDeliveryCannotBeReversed"})
            try:
                stack_prizes.redeem(dynamodb, game_id, pid, award["id"])
                public_item = dict(item)
                if "setupReview" in public_item:
                    public_item["setupReview"] = _review_for_client(public_item["setupReview"], 1)
                return _resp(200, _json_sanitize({"message": "Game updated successfully", "game": public_item}))
            except stack_prizes.PrizeError as exc:
                return _resp(exc.status, {"error": exc.code})
    if game_lifecycle.state(item) != "active":
        return _resp(409, {"error": "GameInactive"})
    if "form" in body:
        if set(body) != {"gameId", "form"}:
            return _resp(400, {"error": "InvalidFormUpdate"})
        proposed = body["form"]
        if not isinstance(proposed, dict):
            return _resp(400, {"error": "InvalidFormUpdate"})
        if not _is_user_pro(_get_user(owner_user_id)):
            previous = game_forms.config(item)
            new = proposed.get("formConfig") or {}
            if (proposed.get("questions") != game_forms.questions(item)
                    or (new.get("quizMoment") != previous["quizMoment"] and new.get("quizMoment") != "disabled")
                    or any(new.get(k) != previous[k] for k in ("logoKey", "bannerKey", "appearance"))):
                return _resp(403, {"error": "PlanUpgradeRequired"})
        try:
            return _resp(200, _json_sanitize(game_forms.save(dynamodb, item, proposed)))
        except game_forms.FormError as exc:
            return _resp(exc.status, {"error": exc.code})
    config_condition = "attribute_exists(gameId) AND ownerUserId = :owner AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)"
    config_values = {":owner": owner_user_id}
    if "isActive" in item:
        config_condition += " AND isActive = :configActive"
        config_values[":configActive"] = True
    else:
        config_condition += " AND attribute_not_exists(isActive)"
    if "rewardConditions" in body:
        if set(body) != {"gameId", "rewardConditions"} or not isinstance(body["rewardConditions"], dict):
            return _resp(400, {"error": "InvalidRewardConditions"})
        try:
            updated = reward_conditions.native_update(dynamodb, item, body["rewardConditions"])
            return _resp(200, {"ok": True, "gameId": game_id, "message": "Reward conditions updated successfully",
                               "rewardConditionsRevision": reward_conditions.revision(updated)})
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"error": exc.code})

    prepared_prize_catalog = None
    prepared_prize_response = None
    staged_upload_keys = []
    if prize_catalog_supplied:
        master_catalog = shared_prizes.migrate(users_table, games_table, owner_user_id)
        item = _get_game(game_id) or item
        existing_catalog = item.get("prizeCatalog")
        raffle_enabled = (
            _is_user_pro(_get_user(owner_user_id))
            if (
                isinstance(raw_prize_catalog, dict) and "raffle" in raw_prize_catalog
                or isinstance(existing_catalog, dict) and "raffle" in existing_catalog
            )
            else False
        )
        try:
            prepared_prize_catalog = validate_prize_catalog(
                raw_prize_catalog,
                item.get("gameType") or "",
                raffle_enabled,
                owner_user_id,
                game_id,
                existing_catalog=existing_catalog,
                shared_catalog=master_catalog,
            )
            for slot, prize in prepared_prize_catalog.items():
                image_key = prize["imageKey"]
                if image_key is None:
                    continue
                image_data = _read_verified_prize_image(image_key)
                if prize.get("sharedPrizeId"):
                    continue
                if staged_prize_image_key(owner_user_id, game_id, slot, image_key):
                    committed_key = f"games/{owner_user_id}/{game_id}/{slot}/{uuid.uuid4()}.png"
                    prize_s3.put_object(
                        Bucket=USER_MEDIA_BUCKET,
                        Key=committed_key,
                        Body=image_data,
                        ContentLength=len(image_data),
                        ContentType="image/png",
                    )
                    staged_upload_keys.append(image_key)
                    prize["imageKey"] = committed_key
            prepared_prize_response = _serialize_prize_catalog({
                **item, "prizeCatalog": prepared_prize_catalog,
            })
        except ValueError as exc:
            return _resp(400, {"error": str(exc)})
        except RuntimeError as exc:
            log("Prize catalog image verification failed", {"gameId": game_id, "error": str(exc)})
            return _resp(500, {"error": "PrizeImageVerificationFailed", "detail": str(exc)})

    ruleta_config = None
    if ruleta_settings is not None:
        if (item.get("gameType") or "").upper() != "RULETA":
            return _resp(400, {"error": "settings.ruleta is only valid for RULETA games."})
        shared_catalog = None
        if (
            any(isinstance(p, dict) and p.get("sharedPrizeId") for p in (ruleta_settings.get("panels") or []))
            or ruleta_settings.get("prizeReservations")
        ):
            shared_catalog = shared_prizes.migrate(users_table, games_table, owner_user_id)
        try:
            ruleta_config = validate_ruleta_config(
                ruleta_settings, base=ruleta_game_config(item), shared_catalog=shared_catalog,
            )
        except ValueError as exc:
            return _resp(400, {"error": str(exc)})
    stack_config = None
    if stack_settings is not None:
        if (item.get("gameType") or "").upper() != "STACK":
            return _resp(400, {"error": "settings.stack is only valid for STACK games."})
        try:
            stack_config = validate_stack_config(stack_settings, base=stack_game_config(item))
        except ValueError as exc:
            return _resp(400, {"error": str(exc)})
    if basket_settings is not None:
        if (item.get("gameType") or "").upper() != "BASKET":
            return _resp(400, {"error": "settings.basket is only valid for BASKET games."})
        if basket_settings != basket_rules.BASKET_CONFIG:
            return _resp(400, {"error": "BASKET mechanics are fixed for configVersion '1'."})
    if drive_settings is not None:
        if (item.get("gameType") or "").upper() != "DRIVE":
            return _resp(400, {"error": "settings.drive is only valid for DRIVE games."})
        if drive_settings != drive_rules.DRIVE_CONFIG:
            return _resp(400, {"error": "DRIVE mechanics are fixed for configVersion '1'."})
    access = None
    if join_channel is not None or play_mode is not None:
        try:
            access = access_for_update(item, play_mode, join_channel)
        except GameAccessError as exc:
            return _resp(400, {"error": str(exc)})
    if ruleta_config is not None:
        names = {"#type": "type"}
        values = {":now": now, **config_values, ":gameType": "RULETA"}
        condition = config_condition + " AND gameType = :gameType"
        if "type" in item:
            names["#ruleta"] = "RULETA"
            values[":config"] = ruleta_config
            expression = "SET #type.#ruleta = :config, updatedAt = :now"
        else:
            values[":config"] = {"RULETA": ruleta_config}
            expression = "SET #type = :config, updatedAt = :now"
            condition += " AND attribute_not_exists(#type)"
        try:
            games_table.update_item(
                Key={"gameId": game_id}, UpdateExpression=expression,
                ExpressionAttributeNames=names, ExpressionAttributeValues=values,
                ConditionExpression=condition,
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(409, {"error": "Game changed; reload configuration before saving."})
            log("Update RULETA config failed", {"gameId": game_id, "error": str(exc)})
            return _resp(500, {"error": "UpdateFailed"})

    if stack_config is not None:
        try:
            set_game_type_blob(
                games_table, game_id, "STACK", stack_config, updated_at=now,
                condition_expression=config_condition, condition_values=config_values,
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(409, {"error": "Game changed; reload configuration before saving."})
            raise

    if participant_fields is not None:
        field_values = {":pf": participant_fields, ":u": now, ":owner": owner_user_id}
        field_condition = "attribute_exists(gameId) AND ownerUserId = :owner"
        if item.get("formRevision"):
            field_condition += " AND formRevision = :formRevision"
            field_values[":formRevision"] = item["formRevision"]
        else:
            field_condition += " AND attribute_not_exists(formRevision)"
        try:
            games_table.update_item(
                Key={"gameId": game_id},
                UpdateExpression="SET participantFields = :pf, updatedAt = :u",
                ExpressionAttributeValues=field_values,
                ConditionExpression=field_condition,
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
            log("Update participantFields failed", {"error": str(e)})
            return _resp(500, {"error": "UpdateFailed", "detail": str(e)})

    if "showRaffleOnHome" in body:
        try:
            games_table.update_item(
                Key={"gameId": game_id},
                UpdateExpression="SET showRaffleOnHome = :show, updatedAt = :u",
                ExpressionAttributeValues={
                    ":show": body["showRaffleOnHome"], ":u": now, ":owner": owner_user_id,
                },
                ConditionExpression="attribute_exists(gameId) AND ownerUserId = :owner",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
            log("Update home raffle visibility failed", {"error": str(exc)})
            return _resp(500, {"error": "UpdateFailed"})

    if "prizeNotification" in body:
        try:
            games_table.update_item(
                Key={"gameId": game_id},
                UpdateExpression="SET prizeNotification = :notification, updatedAt = :u",
                ExpressionAttributeValues={
                    ":notification": prize_notification, ":u": now, ":owner": owner_user_id,
                },
                ConditionExpression="attribute_exists(gameId) AND ownerUserId = :owner",
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
            log("Update prize notification failed", {"error": str(exc)})
            return _resp(500, {"error": "UpdateFailed"})

    if access is not None:
        # Single write: playMode and joinChannel are always persisted together.
        try:
            games_table.update_item(
                Key={"gameId": game_id},
                UpdateExpression="SET playMode = :pm, joinChannel = :jc, updatedAt = :u",
                ExpressionAttributeValues={
                    ":pm": access["playMode"], ":jc": access["joinChannel"], ":u": now,
                    ":owner": owner_user_id, ":gt": item.get("gameType"),
                },
                ConditionExpression="attribute_exists(gameId) AND ownerUserId = :owner AND gameType = :gt",
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
            log("Update game access failed", {"error": str(e)})
            return _resp(500, {"error": "UpdateFailed", "detail": str(e)})

    if empareja2_settings is not None and isinstance(empareja2_settings, dict):
        num_pairs = empareja2_settings.get("numPairs")
        max_validations = empareja2_settings.get("maxValidations")
        if num_pairs is not None:
            try:
                n = int(num_pairs)
                if n < 1:
                    return _resp(400, {"error": "settings.empareja2.numPairs must be >= 1 or omitted."})
                num_pairs = n
            except (TypeError, ValueError):
                return _resp(400, {"error": "settings.empareja2.numPairs must be a positive integer or omitted."})
        if max_validations is not None:
            try:
                m = int(max_validations)
                if m < 0:
                    return _resp(400, {"error": "settings.empareja2.maxValidations must be >= 0 or omitted."})
                max_validations = m
            except (TypeError, ValueError):
                return _resp(400, {"error": "settings.empareja2.maxValidations must be a non-negative integer or omitted."})
        current_blob = (item.get("type") or {}).get("EMPAREJA2") or {}
        merged = {**current_blob}
        if num_pairs is not None:
            merged["numPairs"] = num_pairs
        if max_validations is not None:
            merged["maxValidations"] = max_validations
        try:
            set_game_type_blob(
                games_table,
                game_id,
                "EMPAREJA2",
                merged,
                updated_at=now,
                condition_expression=config_condition,
                condition_values=config_values,
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
            log("Update type.EMPAREJA2 failed", {"error": str(e)})
            return _resp(500, {"error": "UpdateFailed", "detail": str(e)})

    if letras_settings is not None and isinstance(letras_settings, dict) and letras_settings:
        if (item.get("gameType") or "").upper() != "LETRAS":
            return _resp(400, {"error": "settings.letras is only valid for LETRAS games."})
        if "validationTimeLimitSeconds" in letras_settings:
            return _resp(400, {"error": "settings.letras.validationTimeLimitSeconds is no longer supported."})
        current_blob = (item.get("type") or {}).get("LETRAS") or {}
        merged = {k: v for k, v in current_blob.items() if k not in ("validationTimeLimitSeconds", "normalize")}
        if "objectiveWord" in letras_settings and letras_settings["objectiveWord"] is not None:
            raw = str(letras_settings["objectiveWord"]).strip()
            letters_only = "".join(c for c in raw if c.isalpha())
            if not letters_only:
                return _resp(400, {"error": "settings.letras.objectiveWord must contain at least one letter."})
            if len(letters_only) > 40:
                return _resp(400, {"error": "settings.letras.objectiveWord must be at most 40 letters."})
            merged["objectiveWord"] = letters_only.upper()
        for color_key in ("primaryColor", "accentColor"):
            if color_key in letras_settings:
                try:
                    normalized_color = normalize_letras_hex_color(letras_settings[color_key])
                except ValueError:
                    return _resp(400, {"error": f"settings.letras.{color_key} must be a valid #RRGGBB hex color."})
                if normalized_color is None:
                    merged.pop(color_key, None)
                else:
                    merged[color_key] = normalized_color
        try:
            set_game_type_blob(
                games_table,
                game_id,
                "LETRAS",
                merged,
                updated_at=now,
                condition_expression=config_condition,
                condition_values=config_values,
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
            log("Update type.LETRAS failed", {"error": str(e)})
            return _resp(500, {"error": "UpdateFailed", "detail": str(e)})

    if impostor_settings is not None and isinstance(impostor_settings, dict) and impostor_settings:
        if (item.get("gameType") or "").upper() != "IMPOSTOR":
            return _resp(400, {"error": "settings.impostor is only valid for IMPOSTOR games."})
        current_blob = (item.get("type") or {}).get("IMPOSTOR") or {}
        merged = {**current_blob}
        if "maxPlayers" in impostor_settings and impostor_settings["maxPlayers"] is not None:
            try:
                mp = int(impostor_settings["maxPlayers"])
            except Exception:
                return _resp(400, {"error": "settings.impostor.maxPlayers must be an integer."})
            if mp < 3 or mp > 25:
                return _resp(400, {"error": "settings.impostor.maxPlayers must be between 3 and 25."})
            merged["maxPlayers"] = mp
            try:
                games_table.update_item(
                    Key={"gameId": game_id},
                    UpdateExpression="SET maxPlayers = :m, updatedAt = :u",
                    ExpressionAttributeValues={":m": mp, ":u": now, **config_values},
                    ConditionExpression=config_condition,
                )
            except ClientError as e:
                if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                    return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
                log("Update maxPlayers failed", {"error": str(e)})
                return _resp(500, {"error": "UpdateFailed", "detail": str(e)})
        if "words" in impostor_settings and impostor_settings["words"] is not None:
            words = impostor_settings["words"]
            if not isinstance(words, list):
                return _resp(400, {"error": "settings.impostor.words must be an array of strings."})
            normalized = []
            for w in words:
                s = str(w).strip()
                if s:
                    normalized.append(s)
            if not normalized:
                return _resp(400, {"error": "settings.impostor.words must contain at least one word."})
            merged["words"] = normalized[:250]
        try:
            set_game_type_blob(
                games_table,
                game_id,
                "IMPOSTOR",
                merged,
                updated_at=now,
                condition_expression=config_condition,
                condition_values=config_values,
            )
        except ClientError as e:
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
            log("Update type.IMPOSTOR failed", {"error": str(e)})
            return _resp(500, {"error": "UpdateFailed", "detail": str(e)})

    # settings.prizeDelivered: { gameType, playerId, delivered: bool }
    if prize_update is not None and isinstance(prize_update, dict):
        p_game_type = (prize_update.get("gameType") or "").upper()
        p_player_id = prize_update.get("playerId")
        delivered_flag = prize_update.get("delivered")
        if not p_game_type or p_player_id is None or not isinstance(delivered_flag, bool):
            return _resp(400, {"error": "settings.prizeDelivered requires 'gameType', 'playerId' and boolean 'delivered'."})
        try:
            pid_int = int(p_player_id)
        except Exception:
            return _resp(400, {"error": "settings.prizeDelivered.playerId must be numeric."})
        try:
            # Three separate updates: DynamoDB does not allow overlapping paths in one expression
            # (e.g. [type] and [type, T1MER], or [type, T1MER] and [type, T1MER, prizeDelivered])
            gp_table.update_item(
                Key={"gameId": game_id, "playerId": pid_int},
                UpdateExpression="SET #type = if_not_exists(#type, :tinit)",
                ExpressionAttributeNames={"#type": "type"},
                ExpressionAttributeValues={":tinit": {}},
            )
            gp_table.update_item(
                Key={"gameId": game_id, "playerId": pid_int},
                UpdateExpression="SET #type.#g = if_not_exists(#type.#g, :ginit)",
                ExpressionAttributeNames={"#type": "type", "#g": p_game_type},
                ExpressionAttributeValues={":ginit": {}},
            )
            gp_table.update_item(
                Key={"gameId": game_id, "playerId": pid_int},
                UpdateExpression="SET #type.#g.prizeDelivered = :d",
                ExpressionAttributeNames={"#type": "type", "#g": p_game_type},
                ExpressionAttributeValues={":d": delivered_flag},
            )
        except ClientError as e:
            log("UpdatePrizeDeliveredFailed", {"error": str(e), "gameId": game_id, "playerId": pid_int})
            return _resp(500, {"error": "UpdateFailed", "detail": str(e)})

    prize_image_cleanup_pending = False
    if prize_catalog_supplied:
        try:
            latest_item = _get_game(game_id)
        except ClientError as e:
            log("GetItem failed before prize catalog update", {"error": str(e), "gameId": game_id})
            return _resp(500, {"error": "PrizeCatalogReadFailed"})
        if not latest_item:
            return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
        if (latest_item.get("ownerUserId") or "") != owner_user_id:
            return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})
        if game_lifecycle.state(latest_item) != "active" or latest_item.get("archivedAt"):
            return _resp(409, {"error": "GameInactive"})
        if (body.get("preserveRewardConditions") is True
                and latest_item.get("gameType") == "T1MER"
                and prepared_prize_catalog.get("ranking")
                and (latest_item.get("prizeCatalog") or {}).get("ranking")):
            prepared_prize_catalog["ranking"]["topX"] = latest_item["prizeCatalog"]["ranking"]["topX"]
            prepared_prize_response["ranking"]["topX"] = prepared_prize_catalog["ranking"]["topX"]

        expression_values = {
            ":catalog": prepared_prize_catalog,
            ":updated": _iso_now(),
            ":owner": owner_user_id,
            ":gameType": latest_item.get("gameType"),
        }
        expression = "SET prizeCatalog = :catalog, updatedAt = :updated"
        expression_names = {}
        if (
            (latest_item.get("gameType") or "").upper() == "EMPAREJA2"
            and "validation" in prepared_prize_catalog
        ):
            current_type = latest_item.get("type")
            if current_type is not None and not isinstance(current_type, dict):
                return _resp(500, {"error": "InvalidStoredGameTypeConfig"})
            current_type = current_type or {}
            empareja2 = current_type.get("EMPAREJA2")
            if empareja2 is not None and not isinstance(empareja2, dict):
                return _resp(500, {"error": "InvalidStoredEmpareja2Config"})
            validation_limit = prepared_prize_catalog["validation"]["limit"]
            if isinstance(empareja2, dict):
                expression_names.update({
                    "#type": "type",
                    "#gameType": "EMPAREJA2",
                    "#maxValidations": "maxValidations",
                })
                if validation_limit is None:
                    expression += " REMOVE #type.#gameType.#maxValidations"
                else:
                    expression += " , #type.#gameType.#maxValidations = :maxValidations"
                    expression_values[":maxValidations"] = validation_limit
            elif validation_limit is not None:
                if isinstance(latest_item.get("type"), dict):
                    expression += ", #type.#gameType = :gameConfig"
                    expression_names.update({"#type": "type", "#gameType": "EMPAREJA2"})
                else:
                    expression += ", #type = :type"
                    expression_names["#type"] = "type"
                if isinstance(latest_item.get("type"), dict):
                    expression_values[":gameConfig"] = {"maxValidations": validation_limit}
                else:
                    expression_values[":type"] = {"EMPAREJA2": {"maxValidations": validation_limit}}

        condition = config_condition + " AND gameType = :gameType"
        expression_values.update(config_values)
        if "prizeCatalog" in latest_item:
            condition += " AND prizeCatalog = :previousCatalog"
            expression_values[":previousCatalog"] = latest_item["prizeCatalog"]
        else:
            condition += " AND attribute_not_exists(prizeCatalog)"
        previous_updated = latest_item.get("updatedAt")
        if previous_updated is None:
            condition += " AND attribute_not_exists(updatedAt)"
        else:
            condition += " AND updatedAt = :previousUpdated"
            expression_values[":previousUpdated"] = previous_updated
        update_kwargs = {
            "Key": {"gameId": game_id},
            "UpdateExpression": expression,
            "ConditionExpression": condition,
            "ExpressionAttributeValues": expression_values,
        }
        if expression_names:
            update_kwargs["ExpressionAttributeNames"] = expression_names
        try:
            games_table.update_item(**update_kwargs)
        except ClientError as e:
            code = (e.response.get("Error") or {}).get("Code")
            if code == "ConditionalCheckFailedException":
                return _resp(409, {"error": "PrizeCatalogChanged", "gameId": game_id})
            log("Prize catalog update failed", {"error": str(e), "gameId": game_id})
            return _resp(500, {"error": "PrizeCatalogUpdateFailed"})

        for key in staged_upload_keys:
            for attempt in range(2):
                try:
                    prize_s3.delete_object_tagging(Bucket=USER_MEDIA_BUCKET, Key=key)
                    break
                except Exception as e:
                    if attempt == 1:
                        prize_image_cleanup_pending = True
                        log("Committed prize image staging tag cleanup failed", {
                            "gameId": game_id, "key": key, "error": str(e),
                        })

    # Return current state
    try:
        resp = games_table.get_item(Key={"gameId": game_id})
        attrs = resp.get("Item") or item
    except Exception:
        attrs = item
    if isinstance(attrs, dict):
        attrs = {**attrs, **resolve_game_access(attrs)}
        attrs = {key: value for key, value in attrs.items()
                 if key not in {"validationCodes", "validationCodesInitialized", "validationCodeCounter", "validationCodeOffset"}}
    payload = {"ok": True, "message": "Game updated successfully", "game": attrs}
    if prize_catalog_supplied:
        attrs = {**attrs, "prizeCatalog": prepared_prize_catalog}
        if (
            (attrs.get("gameType") or "").upper() == "EMPAREJA2"
            and "validation" in prepared_prize_catalog
        ):
            current_type = dict(attrs.get("type") or {})
            empareja2 = dict(current_type.get("EMPAREJA2") or {})
            validation_limit = prepared_prize_catalog["validation"]["limit"]
            if validation_limit is None:
                empareja2.pop("maxValidations", None)
            else:
                empareja2["maxValidations"] = validation_limit
            current_type["EMPAREJA2"] = empareja2
            attrs["type"] = current_type
        payload["prizeCatalog"] = prepared_prize_response
        # The public catalog is returned at the response top level, never as unsigned S3 data.
        attrs = dict(attrs)
        attrs.pop("prizeCatalog", None)
        payload["game"] = attrs
    if prize_image_cleanup_pending:
        payload["warnings"] = ["PrizeImageCleanupPending"]
    return _resp(200, payload)

# ---------------- DELETE ----------------

def _handle_delete(event):
    """
    Archive, or explicitly permanently delete an archived event (owner only).
    """
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "Invalid JSON body"})

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})

    game_id = body.get("gameId")
    game_id = game_id.strip() if isinstance(game_id, str) else ""
    if not game_id:
        return _resp(400, {"error": "Missing required field 'gameId'."})

    try:
        item = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
        if not item or item.get("ownerUserId") != owner_user_id:
            return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
        if "permanent" in body:
            if (body.get("permanent") is not True or set(body) != {"gameId", "permanent", "confirmation"}
                    or not isinstance(body.get("confirmation"), str) or not body["confirmation"]
                    or body.get("confirmation") != item.get("gameName")):
                return _resp(400, {"error": "PermanentDeletionConfirmationRequired"})
            game_deletion.permanent_delete(dynamodb, item, prize_s3, PLAYER_TOKEN_SECRET)
            return _resp(200, {"message": "Game permanently deleted successfully", "gameId": game_id})
        if set(body) != {"gameId"}:
            return _resp(400, {"error": "Archive requires only gameId."})
        game_lifecycle.archive(dynamodb, item)
    except stack_prizes.PrizeError as exc:
        return _resp(exc.status, {"error": exc.code})
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
        log("Delete failed", {"error": str(e)})
        return _resp(500, {"error": "DeleteFailed", "detail": str(e)})

    return _resp(200, {"message": "Game archived successfully", "gameId": game_id})

# ---------------- Router ----------------

def lambda_handler(event, context):
    method = (
        event.get("httpMethod")
        or event.get("requestContext", {}).get("http", {}).get("method", "POST")
    )

    try:
        if method == "OPTIONS":
            return _resp(204, "")

        path = _get_path(event).rstrip("/")
        if path.endswith("/v1/game/empareja2/catalog"):
            if method == "GET":
                return _handle_empareja2_catalog(event)
            return _handle_empareja2_contributions(event, method)
        if path.endswith("/v1/clients") or "/v1/clients/" in path:
            return clients_api.handle(event, method, dynamodb, games_table, gp_table)
        if path.endswith("/v1/game/kivly/registrations"):
            return kivly_registration_api.handle(event, method, dynamodb)
        if path.endswith("/v1/prizes/catalog"):
            return _handle_shared_prize_catalog(event, method)
        if path.endswith("/v1/prizes/inventory"):
            return prize_inventory.handle(event, method, dynamodb)
        if path.endswith("/v1/game/stack/prizes"):
            return stack_prize_api.handle(
                event, method, dynamodb, lambda owner: _is_user_pro(_get_user(owner)),
                _read_verified_prize_image,
            )
        if path.endswith("/v1/kivly"):
            return kivly_settings.handle_account(event, method, dynamodb)
        if path.endswith("/v1/instagram") or path.endswith("/v1/instagram/connect"):
            return instagram.handle_account(event, method, dynamodb)
        if path.endswith("/v1/game/instagram/analytics"):
            if method != "GET":
                return _resp(405, {"error": f"Method {method} not allowed"})
            return instagram.handle_game_analytics(event, dynamodb)
        if path.endswith("/v1/game/kivly/rewards"):
            return kivly_settings.handle_game(event, method, dynamodb, games_table, catalog=True)
        if path.endswith("/v1/game/kivly"):
            return kivly_settings.handle_game(event, method, dynamodb, games_table)
        if path.endswith("/v1/game/players"):
            if method == "GET":
                return _handle_get_players(event)
            if method == "DELETE":
                return _handle_delete_player(event)
            return _resp(405, {"error": f"Method {method} not allowed"})

        if method == "GET":
            return _handle_get(event)

        if method == "POST":
            if _get_path(event).rstrip("/").endswith("/v1/game/prizes"):
                action = ((_get_query_params(event).get("action") or "").strip().lower())
                if action != "upload-url":
                    return _resp(400, {"error": "Unsupported prize action."})
                return _handle_prize_upload_url(event)
            return _handle_post(event)

        if method == "PUT":
            return _handle_put(event)

        if method == "DELETE":
            return _handle_delete(event)

        return _resp(405, {"error": f"Method {method} not allowed"})

    except Exception as e:
        log("UnhandledError", {"error": str(e)})
        return _resp(500, {"error": "UnhandledError", "detail": str(e)})
