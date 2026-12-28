"""Private, immutable assets uploaded by an event organizer."""
import hashlib
import re
import struct
import uuid

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from stand_common.asset_glb import MAX_GLB_BYTES, validate_glb
from stand_common.prizes import MAX_PRIZE_IMAGE_BYTES, validate_png
from stand_common.utils import _iso_now

_ASSET_ID = re.compile(r"^[0-9a-f]{32}$")
_MAX_DIMENSION = 1024
_TYPES = {
    "image/png": (MAX_PRIZE_IMAGE_BYTES, "png"),
    "model/gltf-binary": (MAX_GLB_BYTES, "glb"),
}
_GAME_SLOTS = {
    "BASKET": {"ball": "model", "hoop": "model", "backboard": "model", "support": "model",
               "net": "image", "court": "image", "stands": "image", "barrier": "image"},
    "CROSS": {
        **dict.fromkeys(("player", "car", "van", "taxi", "bus", "moped", "cyclist", "tree", "bench", "planter",
                         "hedge", "bollard", "kiosk", "bicing", "signal", "building", "palm"), "model"),
        **dict.fromkeys(("sidewalk", "road", "bikeLane", "sign"), "image"),
    },
    "DRIVE": {
        **dict.fromkeys(("player", "traffic", "roadworks", "barrier", "palm", "lamp", "building", "bench", "skyline"), "model"),
        **dict.fromkeys(("road", "sidewalk", "sea", "sun", "railing", "wheel"), "image"),
    },
    "EMPAREJA2": {"card": "image"},
    "IMPOSTOR": {"cover": "image", "lining": "image", "card": "image"},
    "LETRAS": {"cover": "image", "pages": "image", "sticker": "image", "back": "image"},
    "RULETA": {"face": "image", "rim": "image", "ball": "model", "hub": "model"},
    "STACK": {"piece": "model"},
    "T1MER": {"device": "model"},
}


class AssetError(Exception):
    def __init__(self, code, status=400):
        super().__init__(code)
        self.code = code
        self.status = status


def _asset_id(value):
    if not isinstance(value, str) or not _ASSET_ID.fullmatch(value):
        raise AssetError("InvalidAssetId")
    return value


def _asset_type(body):
    content_type = body.get("contentType", "image/png")
    if not isinstance(content_type, str) or content_type not in _TYPES:
        raise AssetError("InvalidAssetType")
    return content_type, *_TYPES[content_type]


def _valid_key(key, owner, asset_id, content_type):
    if (not owner or not isinstance(asset_id, str) or not _ASSET_ID.fullmatch(asset_id)
            or not isinstance(key, str) or not isinstance(content_type, str) or content_type not in _TYPES):
        return False
    prefix = f"custom-assets/committed/{owner}/{asset_id}/"
    extension = _TYPES[content_type][1]
    return key.startswith(prefix) and re.fullmatch(r"[0-9a-f]{64}\." + extension, key[len(prefix):])


def bind_asset(table, owner, asset_id, format="both"):
    _asset_id(asset_id)
    item = table.get_item(Key={"ownerId": owner, "assetId": asset_id}, ConsistentRead=True).get("Item")
    content_type = (item or {}).get("contentType")
    if not item or content_type not in _TYPES or format not in ("both", "image" if content_type == "image/png" else "model"):
        raise AssetError("AssetNotFound", 404)
    key = item.get("key")
    if not _valid_key(key, owner, asset_id, content_type):
        raise RuntimeError("Invalid asset key")
    return {"id": asset_id, "key": key, "contentType": content_type, "name": item.get("name", "")}


def present_asset(reference, owner, s3, bucket):
    if not isinstance(reference, dict) or not bucket:
        raise ValueError("InvalidAssetReference")
    asset_id, key, mime = reference.get("id"), reference.get("key"), reference.get("contentType")
    if not _valid_key(key, owner, asset_id, mime):
        raise ValueError("InvalidAssetReference")
    return {"id": asset_id, "name": reference.get("name", ""), "contentType": mime, "url": s3.generate_presigned_url(
        "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600,
    )}


def bind_image(table, owner, asset_id):
    asset = bind_asset(table, owner, asset_id, "image")
    return {"id": asset_id, "key": asset["key"]}


def present_image(reference, owner, s3, bucket):
    if reference is None:
        return None
    if not isinstance(reference, dict) or set(reference) != {"id", "key"}:
        raise ValueError("InvalidAssetReference")
    image = present_asset({**reference, "name": "", "contentType": "image/png"}, owner, s3, bucket)
    return {"id": image["id"], "url": image["url"]}


def _game_slots(game_type, assets):
    slots = _GAME_SLOTS.get(game_type)
    if not slots or not isinstance(assets, dict) or assets.keys() - slots.keys():
        raise ValueError("InvalidVisualAssets")
    return slots


def bind_game_assets(table, owner, game_type, assets):
    slots = _game_slots(game_type, assets)
    return {slot: bind_asset(table, owner, asset_id, slots[slot]) for slot, asset_id in assets.items()}


def empareja2_snapshot(table, owner, pack_id):
    pack = table.get_item(Key={"ownerId": owner, "assetId": _asset_id(pack_id)}, ConsistentRead=True).get("Item")
    if (not pack or pack.get("kind") != "game-pack" or pack.get("gameType") != "EMPAREJA2"
            or not pack.get("scenario") or set(pack.get("assets", {})) != {"card"}):
        raise AssetError("AssetPackNotFound", 404)
    scenario, card = pack["scenario"], pack["assets"]["card"]
    for ref in (scenario, card):
        if not _valid_key(ref.get("key"), owner, ref.get("id"), "image/png"):
            raise AssetError("InvalidAssetPack")
    if card.get("contentType") != "image/png":
        raise AssetError("InvalidAssetPack")
    return {"empareja2PackId": pack_id, "visualScenario": scenario, "visualAssets": {"card": card}}


def present_visuals(item, owner, s3, bucket, *, public=False):
    if item.get("gameType") != "EMPAREJA2":
        return {}
    scenario_ref = item.get("visualScenario")
    asset_refs = item.get("visualAssets")
    if asset_refs is None:
        asset_refs = {}
    if not isinstance(asset_refs, dict) or asset_refs.keys() - {"card"}:
        raise ValueError("InvalidAssetPack")
    result = {}
    if scenario_ref is not None:
        result["visualScenario"] = present_image(scenario_ref, owner, s3, bucket)
    if "card" in asset_refs:
        card = present_asset(asset_refs["card"], owner, s3, bucket)
        if card["contentType"] != "image/png":
            raise ValueError("InvalidAssetPack")
        result["visualAssets"] = {"card": card}
    if item.get("empareja2PackId") and ("visualScenario" not in result or "visualAssets" not in result):
        raise ValueError("InvalidAssetPack")
    if item.get("empareja2ScenarioPackId") and "visualScenario" not in result:
        raise ValueError("InvalidAssetPack")
    if item.get("empareja2ElementsPackId") and "visualAssets" not in result:
        raise ValueError("InvalidAssetPack")
    return result


def prepare_asset(s3, bucket, owner, body):
    content_type, maximum, extension = _asset_type(body)
    size = body.get("sizeBytes")
    if type(size) is not int or not 1 <= size <= maximum:
        raise AssetError("InvalidAssetSize")
    asset_id = uuid.uuid4().hex
    key = f"custom-assets/staged/{owner}/{asset_id}.{extension}"
    upload = s3.generate_presigned_post(
        Bucket=bucket, Key=key,
        Fields={"Content-Type": content_type},
        Conditions=[{"Content-Type": content_type}, ["content-length-range", 1, maximum]],
        ExpiresIn=3600,
    )
    return {"ok": True, "id": asset_id, "url": upload["url"], "fields": upload["fields"]}


def register_asset(table, s3, bucket, owner, body):
    asset_id = _asset_id(body.get("id"))
    content_type, maximum, extension = _asset_type(body)
    name = body.get("name")
    slot = body.get("slot")
    if slot is not None and (not isinstance(slot, str) or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,63}", slot)):
        raise AssetError("InvalidAssetSlot")
    if (not isinstance(name, str) or not 1 <= len(name.strip()) <= 120
            or any(ord(char) < 32 for char in name)):
        raise AssetError("InvalidAssetName")
    name = name.strip()
    existing = table.get_item(Key={"ownerId": owner, "assetId": asset_id}, ConsistentRead=True).get("Item")
    if existing:
        if existing.get("name") != name or existing.get("contentType") != content_type or existing.get("slot") != slot:
            raise AssetError("AssetIdConflict", 409)
        return existing
    key = f"custom-assets/staged/{owner}/{asset_id}.{extension}"
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
            raise AssetError("AssetUploadNotFound", 404) from exc
        raise
    length = head.get("ContentLength")
    if (head.get("ContentType") != content_type or type(length) is not int
            or not 1 <= length <= maximum):
        raise AssetError("InvalidAssetSize")
    try:
        response = s3.get_object(Bucket=bucket, Key=key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
            raise AssetError("AssetUploadNotFound", 404) from exc
        raise
    stream = response["Body"]
    try:
        data = stream.read(maximum + 1)
    finally:
        stream.close()
    if len(data) != length:
        raise AssetError("InvalidAssetSize")
    try:
        if content_type == "image/png":
            if len(data) < 24 or data[:8] != b"\x89PNG\r\n\x1a\n" or data[12:16] != b"IHDR":
                raise ValueError("Invalid PNG header")
            width, height = struct.unpack(">II", data[16:24])
            if width > _MAX_DIMENSION or height > _MAX_DIMENSION:
                raise ValueError("Image dimensions exceed limit")
            validate_png(data)
        else:
            validate_glb(data)
    except (ValueError, struct.error) as exc:
        raise AssetError("InvalidAssetImage" if content_type == "image/png" else "InvalidAssetModel") from exc
    digest = hashlib.sha256(data).hexdigest()
    destination = f"custom-assets/committed/{owner}/{asset_id}/{digest}.{extension}"
    s3.put_object(Bucket=bucket, Key=destination, Body=data, ContentType=content_type)
    item = {
        "ownerId": owner, "assetId": asset_id, "name": name, "key": destination,
        "contentType": content_type, "sizeBytes": len(data), "createdAt": _iso_now(),
        **({"slot": slot} if slot else {}),
    }
    try:
        table.put_item(Item=item, ConditionExpression="attribute_not_exists(ownerId)")
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
            raise
        existing = table.get_item(Key={"ownerId": owner, "assetId": asset_id}, ConsistentRead=True).get("Item")
        if not existing or existing.get("name") != name or existing.get("key") != destination or existing.get("slot") != slot:
            raise AssetError("AssetIdConflict", 409) from exc
        return existing
    return item


def list_assets(table, s3, bucket, owner, cursor=None):
    items = []
    kwargs = {"KeyConditionExpression": Key("ownerId").eq(owner), "ConsistentRead": True, "Limit": 50}
    if cursor:
        kwargs["ExclusiveStartKey"] = {"ownerId": owner, "assetId": _asset_id(cursor)}
    page = table.query(**kwargs)
    for item in page.get("Items") or []:
        if item.get("kind") == "game-pack":
            continue
        key = item.get("key")
        if not _valid_key(key, owner, item.get("assetId"), item.get("contentType")):
            raise RuntimeError("Invalid asset key")
        items.append({
            "id": item["assetId"], "name": item["name"], "contentType": item["contentType"],
            "sizeBytes": item["sizeBytes"], "createdAt": item["createdAt"],
            **({"slot": item["slot"]} if "slot" in item else {}),
            "url": s3.generate_presigned_url(
                "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600,
            ),
        })
    last_key = page.get("LastEvaluatedKey")
    return {"ok": True, "items": items, "nextCursor": last_key["assetId"] if last_key else None}


def register_pack(table, s3, bucket, owner, body):
    pack_id = _asset_id(body.get("id"))
    game_type, assets, name = body.get("gameType"), body.get("assets"), body.get("name")
    if (not isinstance(game_type, str) or game_type not in _GAME_SLOTS
            or not isinstance(assets, dict) or set(assets) != set(_GAME_SLOTS[game_type])):
        raise AssetError("InvalidAssetPack")
    if (not isinstance(name, str) or not 1 <= len(name.strip()) <= 120
            or any(ord(char) < 32 for char in name)):
        raise AssetError("InvalidAssetName")
    references = bind_game_assets(table, owner, game_type, assets)
    item = {
        "ownerId": owner, "assetId": pack_id, "kind": "game-pack", "gameType": game_type,
        "name": name.strip(), "assets": references, "createdAt": _iso_now(),
    }
    if game_type == "EMPAREJA2" and "scenario" in body:
        item["scenario"] = bind_image(table, owner, body.get("scenario"))
    try:
        table.put_item(Item=item, ConditionExpression="attribute_not_exists(ownerId)")
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
            raise
        existing = table.get_item(Key={"ownerId": owner, "assetId": pack_id}, ConsistentRead=True).get("Item")
        if (not existing or existing.get("kind") != "game-pack" or existing.get("name") != item["name"]
                or existing.get("gameType") != game_type or existing.get("assets") != references
                or existing.get("scenario") != item.get("scenario")):
            raise AssetError("AssetIdConflict", 409) from exc
        item = existing
    return _present_pack(item, owner, s3, bucket)


def _present_pack(item, owner, s3, bucket):
    game_type, references = item.get("gameType"), item.get("assets")
    if (not isinstance(game_type, str) or game_type not in _GAME_SLOTS
            or not isinstance(references, dict) or set(references) != set(_GAME_SLOTS[game_type])):
        raise ValueError("InvalidAssetPack")
    assets = {slot: present_asset(ref, owner, s3, bucket) for slot, ref in references.items()}
    if any((format == "image") != (assets[slot]["contentType"] == "image/png")
           for slot, format in _GAME_SLOTS[game_type].items()):
        raise ValueError("InvalidAssetPack")
    return {
        "id": item["assetId"], "name": item["name"], "gameType": game_type,
        "assets": assets, "createdAt": item["createdAt"],
        **({"scenario": present_image(item["scenario"], owner, s3, bucket)} if "scenario" in item else {}),
    }


def list_packs(table, s3, bucket, owner, game_type, cursor=None):
    if not isinstance(game_type, str) or game_type not in _GAME_SLOTS:
        raise AssetError("InvalidAssetPack")
    kwargs = {"KeyConditionExpression": Key("ownerId").eq(owner), "ConsistentRead": True, "Limit": 50}
    if cursor:
        kwargs["ExclusiveStartKey"] = {"ownerId": owner, "assetId": _asset_id(cursor)}
    page = table.query(**kwargs)
    items = [_present_pack(item, owner, s3, bucket) for item in page.get("Items") or []
             if item.get("kind") == "game-pack" and item.get("gameType") == game_type]
    last_key = page.get("LastEvaluatedKey")
    return {"ok": True, "items": items, "nextCursor": last_key["assetId"] if last_key else None}
