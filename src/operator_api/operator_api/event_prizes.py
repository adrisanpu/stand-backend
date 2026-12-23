import uuid

from botocore.exceptions import ClientError

from stand_common import prize_inventory, prize_visuals, shared_prizes, rewards as stack_prizes
from stand_common.game_access import ATTEMPT_GAMES
from stand_common.prizes import (
    MAX_PRIZE_IMAGE_BYTES, allowed_prize_slots, serialize_prize_catalog as serialize_catalog, validate_png,
)
from stand_common.utils import _get_claims, _read_json_body, _resp, is_valid_join_code, log

from operator_api import resources


def shared_catalog(event, method):
    claims = _get_claims(event)
    owner_id = (claims.get("sub") or "").strip()
    if not owner_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})
    try:
        if method == "POST":
            body = _read_json_body(event)
            if not isinstance(body, dict) or body.get("action") != "upload-url":
                return _resp(400, {"error": "Unsupported shared prize action."})
            if not resources.USER_MEDIA_BUCKET:
                return _resp(500, {"error": "Missing USER_MEDIA_BUCKET env var"})
            if body.get("contentType") != "image/png":
                return _resp(400, {"error": "contentType must be image/png."})
            size = body.get("sizeBytes")
            if type(size) is not int or size < 1 or size > MAX_PRIZE_IMAGE_BYTES:
                return _resp(400, {"error": "Prize image must be between 1 byte and 5 MB."})
            key = f"prizes/{owner_id}/{uuid.uuid4()}.png"
            url = resources.prize_s3.generate_presigned_url(
                "put_object",
                Params={"Bucket": resources.USER_MEDIA_BUCKET, "Key": key, "ContentType": "image/png"},
                ExpiresIn=3600,
            )
            return _resp(200, {"ok": True, "key": key, "uploadUrl": url})
        if method == "GET":
            catalog = shared_prizes.migrate(resources.users_table, resources.games_table, owner_id)
            shared_prizes.synchronize(resources.games_table, owner_id, catalog)
            user = resources.users_table.get_item(Key={"userId": owner_id}, ConsistentRead=True).get("Item") or {}
            output = []
            for prize in catalog:
                item = {**prize_visuals.without_visual(prize), **prize_visuals.present(
                    prize, owner_id, presign_get=resources.prize_s3.generate_presigned_url,
                    bucket=resources.USER_MEDIA_BUCKET,
                )}
                key = item.get("imageKey")
                if key:
                    if not resources.USER_MEDIA_BUCKET:
                        raise RuntimeError("Missing USER_MEDIA_BUCKET for configured prize image.")
                    item["imageUrl"] = resources.prize_s3.generate_presigned_url(
                        "get_object", Params={"Bucket": resources.USER_MEDIA_BUCKET, "Key": key}, ExpiresIn=3600,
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
        current = shared_prizes.migrate(resources.users_table, resources.games_table, owner_id)
        current_user = resources.users_table.get_item(Key={"userId": owner_id}, ConsistentRead=True).get("Item") or {}
        revision = int(current_user.get("sharedPrizeCatalogRevision", 1))
        if type(body["expectedRevision"]) is not int or body["expectedRevision"] != revision:
            return _resp(409, {"error": "SharedPrizeCatalogChanged"})
        assets = resources.dynamodb.Table(resources.CUSTOM_ASSETS_TABLE) if resources.CUSTOM_ASSETS_TABLE else None
        updated = shared_prizes.validate(body["catalog"], owner_id, assets)
        current_ids = {prize["id"] for prize in current}
        removed = current_ids - {prize["id"] for prize in updated}
        if removed:
            if prize_inventory.enabled():
                for pid in removed:
                    stock = prize_inventory.balance(resources.dynamodb, owner_id, pid)
                    if stock["initialized"] or stock["assigned"] or stock["historicalAssigned"]:
                        return _resp(409, {"error": "SharedPrizeInUse"})
            for game in shared_prizes._read_games(resources.games_table, owner_id):
                assignments = list((game.get("prizeCatalog") or {}).values())
                program = game.get("rewardProgram") or {}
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
                read_verified_prize_image(key)
        try:
            resources.users_table.update_item(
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
            shared_prizes.synchronize(resources.games_table, owner_id, updated)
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


def serialize_prize_catalog(item: dict) -> dict:
    owner_id = item.get("ownerUserId") or ""
    shared_catalog = (resources.get_user(owner_id) or {}).get("sharedPrizeCatalog") or []
    return serialize_catalog(
        item.get("prizeCatalog") or {}, owner_id, item.get("gameId") or "", resources.USER_MEDIA_BUCKET,
        resources.prize_s3.generate_presigned_url, shared_catalog=shared_catalog,
    )


def home_demo_prizes(item):
    """Read only the names that can be advertised, never an award or redemption code."""
    if (not item.get("isActive", True) or item.get("rewardState", "open") != "open"
            or item.get("lifecycleState", "active") != "active" or item.get("archivedAt")):
        return []
    owner = item["ownerUserId"]
    game_type = item["gameType"]
    if game_type == "RULETA":
        config = (item.get("type") or {}).get("RULETA") or {}
        reservations = config.get("prizeReservations") or {}
        if not reservations or not prize_inventory.enabled():
            return []
        shared = (resources.get_user(owner) or {}).get("sharedPrizeCatalog") or []
        result = []
        for prize in shared:
            pid = prize["id"]
            if not reservations.get(pid) or not prize.get("name"):
                continue
            usage = prize_inventory.event_usage(resources.dynamodb, owner, pid).get(item["gameId"], {})
            if reservations[pid] > usage.get("assigned", 0):
                result.append({"name": prize["name"], "sharedPrizeId": pid})
        return result

    if item.get("rewardProgram") and game_type in ATTEMPT_GAMES:
        program = stack_prizes.upgrade_program(item["rewardProgram"])
        active_ids = {a["prizeId"] for rule in program["rules"] for group in rule["groups"]
                      for a in group["allocations"]}
        stock = item.get("rewardStock") or {}
        catalog = [p for p in program["catalog"] if p["id"] in active_ids and p.get("limit") != 0
                   and stock.get(p["id"], {}).get("remaining", 0) > 0]
    else:
        catalog = [{**p, "id": slot} for slot, p in (item.get("prizeCatalog") or {}).items()
                   if p and p.get("name") and p.get("limit") != 0]
    if not catalog:
        return []
    capacity = prize_inventory.capacity(resources.dynamodb, owner, catalog, item)
    names = dict.fromkeys(p["name"] for p in catalog if p.get("name") and (
        capacity.get(p["id"], {}).get("remaining", 0) > 0 if capacity is not None
        else p.get("limit") is None or bool(item.get("rewardProgram"))))
    return [{"name": name} for name in names]


def stack_prize_settings(payload, item):
    if item.get("gameType") in ATTEMPT_GAMES and "rewardProgram" in item:
        payload["prizeCatalog"] = {}
        payload["rewardProgram"] = stack_prizes.program_view(
            stack_prizes.effective_program(resources.dynamodb, item), item)
        payload["rewardRules"] = stack_prizes.promotional_rules(item)
        payload["rewardState"] = item.get("rewardState", "open")
        payload["game"]["isActive"] = bool(item.get("isActive", True))


def read_verified_prize_image(key: str) -> bytes:
    try:
        head = resources.prize_s3.head_object(Bucket=resources.USER_MEDIA_BUCKET, Key=key)
        size = head.get("ContentLength")
        if type(size) is not int or size < 1 or size > MAX_PRIZE_IMAGE_BYTES:
            raise ValueError("Prize image must be between 1 byte and 5 MB.")
        response = resources.prize_s3.get_object(Bucket=resources.USER_MEDIA_BUCKET, Key=key)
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


def upload_url(event):
    if not resources.USER_MEDIA_BUCKET:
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

    item = resources.get_game(game_id)
    if not item or item.get("deletedAt"):
        return _resp(404, {"error": "GameNotFound", "gameId": game_id})
    if (item.get("ownerUserId") or "") != owner_user_id:
        return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})
    if item.get("archivedAt"):
        return _resp(409, {"error": "GameArchived"})
    raffle_enabled = resources.is_user_pro(resources.get_user(owner_user_id))
    if slot not in allowed_prize_slots(item.get("gameType") or "", raffle_enabled):
        return _resp(400, {"error": f"The {slot} prize is not supported for this game or plan."})

    key = f"games/staged/{owner_user_id}/{game_id}/{slot}/{uuid.uuid4()}.png"
    try:
        upload_url = resources.prize_s3.generate_presigned_url(
            "put_object",
            Params={
                "Bucket": resources.USER_MEDIA_BUCKET,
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
