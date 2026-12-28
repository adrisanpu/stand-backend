from stand_common.http_api import endpoint
import os
import re
import uuid
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError
from stand_common import custom_assets
from stand_common.utils import _get_claims, _get_http_method, _read_json_body, _resp, _iso_now, log

dynamodb = boto3.resource("dynamodb")
s3 = boto3.client("s3")

USERS_TABLE = os.environ.get("USERS_TABLE", "")
USER_MEDIA_BUCKET = os.environ.get("USER_MEDIA_BUCKET", "")
CUSTOM_ASSETS_TABLE = os.environ.get("CUSTOM_ASSETS_TABLE", "")
# Dark UI (oscuro) → white letters; light UI (claro) → black letters
DEFAULT_STAND_LOGO_DARK_KEY = os.environ.get(
    "DEFAULT_STAND_LOGO_DARK_KEY", "defaults/logo/logo_stand_letters_white.png"
)
DEFAULT_STAND_LOGO_LIGHT_KEY = os.environ.get(
    "DEFAULT_STAND_LOGO_LIGHT_KEY", "defaults/logo/logo_stand_letters_black.png"
)

MAX_FILES_PER_REQUEST = 10
MAX_LOGO_SIZE = 5 * 1024 * 1024
MAX_HOME_VIDEO_SIZE = 100 * 1024 * 1024
PRESIGNED_TTL = 3600

LOGO_ALLOWED_TYPES = {"image/png", "image/jpeg", "image/webp", "image/svg+xml"}
HOME_BACKGROUND_IMAGE_TYPES = LOGO_ALLOWED_TYPES
HOME_BACKGROUND_VIDEO_TYPES = {"video/mp4", "video/webm"}


def _empty_media() -> dict:
    return {
        "logo": {"items": [], "selectedId": None},
        "home-background": {"items": []},
    }


def _ensure_media_shape(item: dict | None) -> dict:
    media = dict((item or {}).get("media") or {})
    logo = dict(media.get("logo") or {})
    logo.setdefault("items", [])
    logo.setdefault("selectedId", None)
    media["logo"] = logo
    home_background = dict(media.get("home-background") or {})
    owner_id = (item or {}).get("userId") or ""
    items = home_background.get("items")
    if not isinstance(items, list):
        items = []
    home_background["items"] = [
        entry for entry in items
        if isinstance(entry, dict)
        and isinstance(entry.get("key"), str)
        and entry["key"].startswith(f"users/{owner_id}/home-backgrounds/")
        and ".." not in entry["key"]
    ]
    media["home-background"] = home_background
    return media


def _load_user_with_media(table, user_id: str) -> tuple[dict, dict]:
    item = table.get_item(Key={"userId": user_id}, ConsistentRead=True).get("Item")
    if not item:
        now = _iso_now()
        item = {
            "userId": user_id,
            "plan": "FREE",
            "createdAt": now,
            "updatedAt": now,
            "media": _empty_media(),
        }
        try:
            table.put_item(Item=item, ConditionExpression="attribute_not_exists(userId)")
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise
            item = table.get_item(Key={"userId": user_id}).get("Item")
            if not item:
                raise RuntimeError("User record disappeared after concurrent creation")
    media = _ensure_media_shape(item)
    return item, media


def _guess_extension(content_type: str) -> str:
    mapping = {
        "image/png": "png",
        "image/jpeg": "jpg",
        "image/webp": "webp",
        "image/svg+xml": "svg",
        "video/mp4": "mp4",
        "video/webm": "webm",
    }
    return mapping.get(content_type, "bin")


def _sanitize_file_name(file_name: str) -> str:
    cleaned = "".join(c for c in file_name.strip().lower() if c.isalnum() or c in ("-", "_", "."))
    return cleaned[:80] or "file"


def _presign_get_url(key: str) -> str | None:
    if not USER_MEDIA_BUCKET:
        return None
    try:
        return s3.generate_presigned_url(
            "get_object",
            Params={"Bucket": USER_MEDIA_BUCKET, "Key": key},
            ExpiresIn=PRESIGNED_TTL,
        )
    except ClientError as e:
        log("presign_get_failed", {"key": key, "error": str(e)})
        return None


def _upsert_media_item(items: list[dict], new_item: dict) -> list[dict]:
    filtered = [it for it in items if (it.get("id") or "") != new_item["id"]]
    filtered.insert(0, new_item)
    return filtered[:100]


def _handle_upload_url(event, user_id: str):
    if not USER_MEDIA_BUCKET:
        return _resp(500, {"error": "Missing USER_MEDIA_BUCKET env var"})

    body = _read_json_body(event) or {}
    files = body.get("files") or []
    if not isinstance(files, list) or not files:
        return _resp(400, {"error": "Missing required field 'files' (non-empty list)."})
    if len(files) > MAX_FILES_PER_REQUEST:
        return _resp(400, {"error": f"Too many files. Maximum {MAX_FILES_PER_REQUEST}."})

    upload_urls = []
    for file_info in files:
        if not isinstance(file_info, dict):
            return _resp(400, {"error": "Each file entry must be an object."})
        kind = (file_info.get("kind") or "").strip().lower()
        file_name = _sanitize_file_name(file_info.get("fileName") or "")
        content_type = (file_info.get("contentType") or "").strip().lower()
        size_bytes = file_info.get("sizeBytes")
        if type(size_bytes) is not int or size_bytes < 1:
            return _resp(400, {"error": "sizeBytes must be a positive integer."})
        display_name = _sanitize_file_name(file_info.get("name") or file_name.rsplit(".", 1)[0])

        if kind == "profile-photo":
            if content_type not in {"image/png", "image/jpeg", "image/webp"}:
                return _resp(400, {"error": "Unsupported profile photo content type."})
            if not 0 < size_bytes <= MAX_LOGO_SIZE:
                return _resp(400, {"error": "Profile photo must be between 1 byte and 5MB."})
            key = f"users/{user_id}/profile-photos/{uuid.uuid4()}.{_guess_extension(content_type)}"
            upload = s3.generate_presigned_post(
                Bucket=USER_MEDIA_BUCKET, Key=key,
                Fields={"Content-Type": content_type},
                Conditions=[{"Content-Type": content_type}, ["content-length-range", 1, MAX_LOGO_SIZE]],
                ExpiresIn=PRESIGNED_TTL,
            )
            upload_urls.append({"kind": kind, "key": key, "url": upload["url"],
                                "fields": upload["fields"], "expiresIn": PRESIGNED_TTL})
            continue
        if kind == "home-background":
            allowed_types = HOME_BACKGROUND_IMAGE_TYPES | HOME_BACKGROUND_VIDEO_TYPES
            if content_type not in allowed_types:
                return _resp(400, {
                    "error": "Unsupported home background content type.",
                    "allowedTypes": sorted(allowed_types),
                })
            max_size = MAX_HOME_VIDEO_SIZE if content_type in HOME_BACKGROUND_VIDEO_TYPES else MAX_LOGO_SIZE
            if not 0 < size_bytes <= max_size:
                limit = "100MB" if max_size == MAX_HOME_VIDEO_SIZE else "5MB"
                return _resp(400, {"error": f"Home background must be between 1 byte and {limit}."})
            key = f"users/{user_id}/home-backgrounds/{uuid.uuid4()}-{display_name}.{_guess_extension(content_type)}"
            media_id = str(uuid.uuid4())
            try:
                upload = s3.generate_presigned_post(
                    Bucket=USER_MEDIA_BUCKET, Key=key,
                    Fields={"Content-Type": content_type},
                    Conditions=[{"Content-Type": content_type}, ["content-length-range", 1, max_size]],
                    ExpiresIn=PRESIGNED_TTL,
                )
            except ClientError as e:
                log("presign_put_failed", {"key": key, "error": str(e)})
                return _resp(500, {"error": "PresignFailed", "detail": str(e)})
            upload_urls.append({
                "id": media_id,
                "kind": kind,
                "key": key,
                "url": upload["url"],
                "fields": upload["fields"],
                "expiresIn": PRESIGNED_TTL,
                "meta": {
                    "id": media_id,
                    "kind": kind,
                    "name": display_name,
                    "fileName": file_name,
                    "contentType": content_type,
                    "sizeBytes": size_bytes,
                    "key": key,
                },
            })
            continue
        if kind != "logo":
            return _resp(400, {"error": "kind must be 'logo'."})
        if not content_type:
            return _resp(400, {"error": "contentType is required."})

        if content_type not in LOGO_ALLOWED_TYPES:
            return _resp(400, {"error": "Unsupported logo content type.", "allowedTypes": sorted(LOGO_ALLOWED_TYPES)})
        if size_bytes > MAX_LOGO_SIZE:
            return _resp(400, {"error": "Logo file too large (max 5MB)."})
        max_size = MAX_LOGO_SIZE
        ext = _guess_extension(content_type)
        key = f"users/{user_id}/logos/{uuid.uuid4()}-{display_name}.{ext}"

        media_id = str(uuid.uuid4())
        try:
            upload = s3.generate_presigned_post(
                Bucket=USER_MEDIA_BUCKET,
                Key=key,
                Fields={"Content-Type": content_type},
                Conditions=[
                    {"Content-Type": content_type},
                    ["content-length-range", 1, max_size],
                ],
                ExpiresIn=PRESIGNED_TTL,
            )
        except ClientError as e:
            log("presign_put_failed", {"key": key, "error": str(e)})
            return _resp(500, {"error": "PresignFailed", "detail": str(e)})

        upload_urls.append(
            {
                "id": media_id,
                "kind": kind,
                "key": key,
                "url": upload["url"],
                "fields": upload["fields"],
                "expiresIn": PRESIGNED_TTL,
                "meta": {
                    "id": media_id,
                    "kind": kind,
                    "name": display_name,
                    "fileName": file_name,
                    "contentType": content_type,
                    "sizeBytes": size_bytes,
                    "key": key,
                },
            }
        )

    return _resp(200, {"ok": True, "uploadUrls": upload_urls})


def _handle_register(event, table, user_id: str):
    body = _read_json_body(event) or {}
    items = body.get("items") or []
    if not isinstance(items, list) or not items:
        return _resp(400, {"error": "Missing required field 'items' (non-empty list)."})

    db_user, media = _load_user_with_media(table, user_id)
    now = _iso_now()
    for item in items:
        kind = (item.get("kind") or "").strip().lower()
        if kind == "home-background":
            media_id = (item.get("id") or "").strip()
            key = (item.get("key") or "").strip()
            content_type = (item.get("contentType") or "").strip().lower()
            if not media_id or not key or not key.startswith(f"users/{user_id}/home-backgrounds/") or ".." in key:
                return _resp(400, {"error": "Invalid home background media key."})
            allowed_types = HOME_BACKGROUND_IMAGE_TYPES | HOME_BACKGROUND_VIDEO_TYPES
            if content_type not in allowed_types:
                return _resp(400, {"error": "Unsupported home background content type."})
            try:
                metadata = s3.head_object(Bucket=USER_MEDIA_BUCKET, Key=key)
            except Exception:
                return _resp(400, {"error": "HomeBackgroundObjectNotFound"})
            actual_type = (metadata.get("ContentType") or "").lower()
            actual_size = metadata.get("ContentLength")
            max_size = MAX_HOME_VIDEO_SIZE if actual_type in HOME_BACKGROUND_VIDEO_TYPES else MAX_LOGO_SIZE
            if (actual_type != content_type or type(actual_size) is not int
                    or not 0 < actual_size <= max_size):
                return _resp(400, {"error": "InvalidHomeBackgroundObject"})
            media_item = {
                "id": media_id,
                "kind": kind,
                "name": (item.get("name") or "file").strip(),
                "fileName": (item.get("fileName") or "").strip(),
                "contentType": actual_type,
                "sizeBytes": actual_size,
                "key": key,
                "createdAt": now,
            }
            media["home-background"]["items"] = _upsert_media_item(
                media["home-background"]["items"], media_item,
            )
            continue
        if kind != "logo":
            return _resp(400, {"error": "kind must be 'logo' or 'home-background'."})
        media_item = {
            "id": (item.get("id") or "").strip(),
            "kind": kind,
            "name": (item.get("name") or "file").strip(),
            "fileName": (item.get("fileName") or "").strip(),
            "contentType": (item.get("contentType") or "").strip(),
            "sizeBytes": int(item.get("sizeBytes") or 0),
            "key": (item.get("key") or "").strip(),
            "createdAt": now,
        }
        if not media_item["id"] or not media_item["key"]:
            return _resp(400, {"error": "Each item must include id and key."})
        if not media_item["key"].startswith(f"users/{user_id}/logos/") or ".." in media_item["key"]:
            return _resp(400, {"error": "Media key does not belong to this user."})
        media["logo"]["items"] = _upsert_media_item(media["logo"]["items"], media_item)

    table.update_item(
        Key={"userId": user_id},
        UpdateExpression="SET #media=:media, #updatedAt=:updatedAt",
        ExpressionAttributeNames={"#media": "media", "#updatedAt": "updatedAt"},
        ExpressionAttributeValues={":media": media, ":updatedAt": now},
    )
    return _resp(200, {"ok": True, "count": len(items), "userId": db_user["userId"]})


def _handle_select(event, table, user_id: str):
    body = _read_json_body(event) or {}
    kind = (body.get("kind") or "").strip().lower()
    if kind == "appearance":
        appearance = body.get("appearance")
        if not isinstance(appearance, dict) or appearance.get("themeMode") not in {"dark", "light"}:
            return _resp(400, {"error": "Invalid appearance themeMode."})
        colors = appearance.get("colors")
        if colors is not None and (
            not isinstance(colors, dict) or set(colors) != {"primary", "accent"}
            or any(not isinstance(value, str) or not re.fullmatch(r"#[0-9a-fA-F]{6}", value)
                   for value in colors.values())
        ):
            return _resp(400, {"error": "Appearance colors must be primary/accent hex colors."})
        _, media = _load_user_with_media(table, user_id)
        media["appearance"] = {"colors": colors, "themeMode": appearance["themeMode"]}
        table.update_item(
            Key={"userId": user_id},
            UpdateExpression="SET #media=:media, #updatedAt=:updatedAt",
            ExpressionAttributeNames={"#media": "media", "#updatedAt": "updatedAt"},
            ExpressionAttributeValues={":media": media, ":updatedAt": _iso_now()},
        )
        return _resp(200, {"ok": True})
    media_id = (body.get("mediaId") or "").strip()
    if kind != "logo":
        return _resp(400, {"error": "kind must be 'logo'."})
    if not media_id:
        return _resp(400, {"error": "mediaId is required."})

    _, media = _load_user_with_media(table, user_id)
    now = _iso_now()
    found = any((it.get("id") or "") == media_id for it in media["logo"]["items"])
    if not found:
        return _resp(404, {"error": "MediaNotFound"})
    media["logo"]["selectedId"] = media_id

    table.update_item(
        Key={"userId": user_id},
        UpdateExpression="SET #media=:media, #updatedAt=:updatedAt",
        ExpressionAttributeNames={"#media": "media", "#updatedAt": "updatedAt"},
        ExpressionAttributeValues={":media": media, ":updatedAt": now},
    )
    return _resp(200, {"ok": True})


def _handle_delete(event, table, user_id: str):
    body = _read_json_body(event) or {}
    kind = (body.get("kind") or "").strip().lower()
    media_id = (body.get("mediaId") or "").strip()
    if kind not in {"logo", "home-background"} or not media_id:
        return _resp(400, {"error": "kind must be 'logo' or 'home-background' and mediaId is required."})

    _, media = _load_user_with_media(table, user_id)
    now = _iso_now()
    if kind == "logo":
        media["logo"]["items"] = [it for it in media["logo"]["items"] if (it.get("id") or "") != media_id]
        if media["logo"]["selectedId"] == media_id:
            media["logo"]["selectedId"] = None
    else:
        media["home-background"]["items"] = [
            it for it in media["home-background"]["items"] if (it.get("id") or "") != media_id
        ]

    table.update_item(
        Key={"userId": user_id},
        UpdateExpression="SET #media=:media, #updatedAt=:updatedAt",
        ExpressionAttributeNames={"#media": "media", "#updatedAt": "updatedAt"},
        ExpressionAttributeValues={":media": media, ":updatedAt": now},
    )
    return _resp(200, {"ok": True})


def _handle_get(table, user_id: str):
    _, media = _load_user_with_media(table, user_id)
    logo_items = []
    for item in media["logo"]["items"]:
        logo_items.append({**item, "url": _presign_get_url(item.get("key") or "")})
    selected_logo = next((it for it in logo_items if it.get("id") == media["logo"]["selectedId"]), None)
    home_background_items = []
    home_prefix = f"users/{user_id}/home-backgrounds/"
    for item in media["home-background"]["items"]:
        key = item.get("key") or ""
        if isinstance(key, str) and key.startswith(home_prefix) and ".." not in key:
            home_background_items.append({**item, "url": _presign_get_url(key)})

    logo_defaults = {}
    if DEFAULT_STAND_LOGO_DARK_KEY:
        logo_defaults["dark"] = {
            "id": "default-stand-logo-dark",
            "kind": "logo",
            "name": "stand-letters-white",
            "fileName": "logo_stand_letters_white.png",
            "contentType": "image/png",
            "sizeBytes": 0,
            "key": DEFAULT_STAND_LOGO_DARK_KEY,
            "createdAt": None,
            "url": _presign_get_url(DEFAULT_STAND_LOGO_DARK_KEY),
        }
    if DEFAULT_STAND_LOGO_LIGHT_KEY:
        logo_defaults["light"] = {
            "id": "default-stand-logo-light",
            "kind": "logo",
            "name": "stand-letters-black",
            "fileName": "logo_stand_letters_black.png",
            "contentType": "image/png",
            "sizeBytes": 0,
            "key": DEFAULT_STAND_LOGO_LIGHT_KEY,
            "createdAt": None,
            "url": _presign_get_url(DEFAULT_STAND_LOGO_LIGHT_KEY),
        }

    return _resp(
        200,
        {
            "ok": True,
            "appearance": media.get("appearance"),
            "logo": {
                "items": logo_items,
                "selectedId": media["logo"]["selectedId"],
                "selected": selected_logo,
                "defaults": logo_defaults,
            },
            "home-background": {"items": home_background_items},
        },
    )


def _empareja2_styles(event, method, table, owner):
    user = table.get_item(Key={"userId": owner}, ConsistentRead=True,
                          ProjectionExpression="empareja2StylesEnabled").get("Item") or {}
    if user.get("empareja2StylesEnabled") is not True:
        return _resp(403, {"error": "CustomVisualsUnavailable"})
    if not CUSTOM_ASSETS_TABLE or not USER_MEDIA_BUCKET:
        return _resp(503, {"error": "AssetLibraryUnavailable"})
    assets = dynamodb.Table(CUSTOM_ASSETS_TABLE)
    if method == "GET":
        cursor = (event.get("queryStringParameters") or {}).get("cursor")
        page = custom_assets.list_packs(assets, s3, USER_MEDIA_BUCKET, owner, "EMPAREJA2", cursor)
        page["items"] = [pack for pack in page["items"] if pack.get("scenario")]
        return _resp(200, page)
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "InvalidBody"})
    if method == "POST":
        if set(body) == {"sizeBytes"}:
            return _resp(200, custom_assets.prepare_asset(s3, USER_MEDIA_BUCKET, owner, body))
        if set(body) == {"id", "name", "slot"} and body["slot"] in ("card", "scenario"):
            asset = custom_assets.register_asset(assets, s3, USER_MEDIA_BUCKET, owner, body)
            return _resp(200, {"id": asset["assetId"]})
        if set(body) == {"id", "name", "assets", "scenario"}:
            return _resp(200, custom_assets.register_pack(
                assets, s3, USER_MEDIA_BUCKET, owner, {**body, "gameType": "EMPAREJA2"},
            ))
    return _resp(400, {"error": "InvalidStyleRequest"})


@endpoint
def lambda_handler(event, context):
    if not USERS_TABLE:
        return _resp(500, {"error": "Missing USERS_TABLE env var"})

    method = _get_http_method(event)
    if method == "OPTIONS":
        return _resp(204, "")

    claims = _get_claims(event)
    user_id = (claims.get("sub") or "").strip()
    if not user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})

    table = dynamodb.Table(USERS_TABLE)
    action = ((event.get("queryStringParameters") or {}).get("action") or "").strip().lower()

    try:
        if action == "empareja2-styles":
            return _empareja2_styles(event, method, table, user_id)
        if action in {"asset-upload-url", "asset-register", "assets", "asset-pack-register", "asset-packs"}:
            if action in {"asset-upload-url", "asset-register", "asset-pack-register"}:
                return _resp(410, {"error": "CustomVisualsUnavailable"})
            if not USER_MEDIA_BUCKET or not CUSTOM_ASSETS_TABLE:
                return _resp(503, {"error": "AssetLibraryUnavailable"})
            if action == "assets" and method == "GET":
                cursor = (event.get("queryStringParameters") or {}).get("cursor")
                result = custom_assets.list_assets(
                    dynamodb.Table(CUSTOM_ASSETS_TABLE), s3, USER_MEDIA_BUCKET, user_id, cursor,
                )
                return _resp(200, result)
            if action == "asset-packs" and method == "GET":
                query = event.get("queryStringParameters") or {}
                return _resp(200, custom_assets.list_packs(
                    dynamodb.Table(CUSTOM_ASSETS_TABLE), s3, USER_MEDIA_BUCKET,
                    user_id, query.get("gameType"), query.get("cursor"),
                ))
            return _resp(405, {"error": "Method not allowed"})
        if method == "GET":
            return _handle_get(table, user_id)
        if method == "POST" and action == "upload-url":
            return _handle_upload_url(event, user_id)
        if method == "POST":
            return _handle_register(event, table, user_id)
        if method == "PUT":
            return _handle_select(event, table, user_id)
        if method == "DELETE":
            return _handle_delete(event, table, user_id)
        return _resp(405, {"error": f"Method {method} not allowed"})
    except custom_assets.AssetError as e:
        return _resp(e.status, {"error": e.code})
    except ValueError as e:
        return _resp(400, {"error": str(e)})
    except Exception as e:
        log("user_media_unhandled_error", {"error": str(e), "ts": datetime.now(timezone.utc).isoformat()})
        return _resp(500, {"error": "UnhandledError", "detail": str(e)})
