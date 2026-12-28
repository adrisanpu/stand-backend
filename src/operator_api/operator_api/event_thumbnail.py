"""Private, versioned mobile previews for the operator event library."""
import re
import struct
from uuid import uuid4

from botocore.exceptions import BotoCoreError, ClientError
from stand_common.http_api import RequestError
from stand_common.prizes import MAX_PRIZE_IMAGE_BYTES, validate_png
from stand_common.reward_conditions import revision
from stand_common.utils import _resp, log

from operator_api import resources


_SOURCES = ("configRevision", "formRevision", "formConfig", "prizeCatalog", "gameType", "gameName", "maxPlayers", "type",
            "gameStyle", "empareja2PackId", "empareja2ScenarioPackId", "empareja2ElementsPackId",
            "visualScenario", "visualAssets")
_STAGED = "<Tagging><TagSet><Tag><Key>staged</Key><Value>true</Value></Tag></TagSet></Tagging>"


def _revision(item: dict) -> str:
    return revision(["mobile-v2", *(item.get(field) for field in _SOURCES)])


def _key(item: dict, image_id: str) -> str:
    return f"games/{item['ownerUserId']}/{item['gameId']}/thumbnails/{image_id}.png"


def describe(item: dict) -> dict:
    current = _revision(item)
    result = {"revision": current}
    saved = item.get("mobileThumbnail")
    if saved and saved["revision"] == current:
        try:
            result["url"] = resources.prize_s3.generate_presigned_url(
                "get_object", Params={"Bucket": resources.USER_MEDIA_BUCKET, "Key": _key(item, saved["id"])},
                ExpiresIn=3600,
            )
        except (BotoCoreError, ClientError) as exc:
            log("ThumbnailSigningFailed", {"errorType": type(exc).__name__})
            result["unavailable"] = True
    return result


def _remove(key: str) -> None:
    try:
        resources.prize_s3.delete_object(Bucket=resources.USER_MEDIA_BUCKET, Key=key)
    except (BotoCoreError, ClientError) as exc:
        log("ThumbnailCleanupFailed", {"errorType": type(exc).__name__})


def _publish(item: dict, image: dict) -> None:
    # Check the same attributes used for the snapshot, including absent legacy fields.
    conditions = ["ownerUserId = :owner", "attribute_not_exists(deletionStartedAt)", "attribute_not_exists(deletedAt)"]
    values = {":owner": item["ownerUserId"], ":image": image}
    names = {}
    for field in (*_SOURCES, "archivedAt", "mobileThumbnail"):
        names["#" + field] = field
        if field in item:
            conditions.append(f"#{field} = :{field}")
            values[":" + field] = item[field]
        else:
            conditions.append(f"attribute_not_exists(#{field})")
    resources.games_table.update_item(
        Key={"gameId": item["gameId"]}, UpdateExpression="SET #mobileThumbnail = :image",
        ConditionExpression=" AND ".join(conditions), ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
    )


def handle(item: dict, method: str, body: dict) -> dict:
    if item.get("deletionStartedAt"):
        raise RequestError("GameArchived", 409)
    current = _revision(item)
    if body.get("revision") != current:
        raise RequestError("ThumbnailChanged", 409)
    bucket = resources.USER_MEDIA_BUCKET
    s3 = resources.prize_s3
    prefix = f"games/staged/{item['ownerUserId']}/{item['gameId']}/thumbnails/{current}/"
    if method == "POST":
        upload_id = uuid4().hex
        fields = {"Content-Type": "image/png", "tagging": _STAGED}
        upload = s3.generate_presigned_post(
            Bucket=bucket, Key=prefix + upload_id + ".png", Fields=fields,
            Conditions=[{k: v} for k, v in fields.items()] + [["content-length-range", 1, MAX_PRIZE_IMAGE_BYTES]],
            ExpiresIn=300,
        )
        return _resp(200, {"ok": True, "uploadId": upload_id, **upload})

    upload_id = body.get("uploadId")
    if not isinstance(upload_id, str) or not re.fullmatch("[0-9a-f]{32}", upload_id):
        raise RequestError("InvalidThumbnailUpload")
    previous = item.get("mobileThumbnail")
    if previous and previous["uploadId"] == upload_id:
        return _resp(200, {"ok": True, "thumbnail": describe(item)})
    staged = prefix + upload_id + ".png"
    try:
        obj = s3.get_object(Bucket=bucket, Key=staged)
    except ClientError as exc:
        if exc.response["Error"]["Code"] in ("NoSuchKey", "404"):
            raise RequestError("ThumbnailUploadMissing", 404) from exc
        raise
    try:
        with obj["Body"] as stream:
            data = stream.read(MAX_PRIZE_IMAGE_BYTES + 1)
        if (obj["ContentType"] != "image/png" or len(data) < 24
                or struct.unpack(">II", data[16:24]) != (390, 720)):
            raise RequestError("InvalidThumbnail")
        validate_png(data)
    except ValueError as exc:
        raise RequestError("InvalidThumbnail") from exc

    # Never serve the writable upload key. Publish precisely the bytes that passed validation.
    image = {"id": uuid4().hex, "revision": current, "uploadId": upload_id}
    key = _key(item, image["id"])
    s3.put_object(Bucket=bucket, Key=key, ContentType="image/png", Body=data)
    try:
        _publish(item, image)
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            _remove(key)
            raise RequestError("ThumbnailChanged", 409) from exc
        raise
    _remove(staged)
    if previous:
        _remove(_key(item, previous["id"]))
    return _resp(200, {"ok": True, "thumbnail": describe({**item, "mobileThumbnail": image})})
