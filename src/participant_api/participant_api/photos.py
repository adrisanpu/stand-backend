import os
import re
import uuid

import boto3
from botocore.exceptions import ClientError

from stand_common import kivly_registration
from stand_common.utils import _read_json_body, _resp, verify_player_token, web_participant_fields

from participant_api import participants

PARTICIPANT_PHOTO_MAX_SIZE = 5 * 1024 * 1024
PARTICIPANT_PHOTO_TYPES = {
    "image/jpeg": ("jpg", b"\xff\xd8\xff"),
    "image/png": ("png", b"\x89PNG\r\n\x1a\n"),
    "image/webp": ("webp", b"RIFF"),
}


def _participant_photo_type_is_valid(image_type: str, data: bytes) -> bool:
    if image_type == "image/webp":
        return len(data) >= 12 and data.startswith(b"RIFF") and data[8:12] == b"WEBP"
    signature = PARTICIPANT_PHOTO_TYPES.get(image_type)
    return bool(signature and data.startswith(signature[1]))


def handle(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})

    token = body.get("playerToken")
    claims = verify_player_token(token.strip(), participants.PLAYER_TOKEN_SECRET) if isinstance(token, str) else None
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})

    game_id = claims["gameId"]
    if body.get("gameId", game_id) != game_id:
        return _resp(403, {"error": "TokenGameMismatch"})
    player_id = claims["playerId"]
    player = participants.get_player(game_id, player_id)
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    meta = participants.get_game(game_id) or {}
    kivly_registration.require_player(participants.dynamo_r, meta, player)
    if not web_participant_fields(meta.get("gameType") or "", meta.get("participantFields"))["profilePhoto"]["enabled"]:
        return _resp(400, {"ok": False, "error": "ProfilePhotoDisabled"})
    action = body.get("action")
    existing_photo_key = player.get("participantPhotoKey")
    if existing_photo_key:
        if action == "complete" and body.get("photoKey") == existing_photo_key:
            return _resp(200, {
                "ok": True,
                "profilePicUrl": participants.player_profile_pic_url({"participantPhotoKey": existing_photo_key}),
            })
        return _resp(409, {"ok": False, "error": "PhotoAlreadyUploaded"})

    bucket = os.environ.get("USER_MEDIA_BUCKET")
    if not bucket:
        return _resp(503, {"ok": False, "error": "PhotoStorageUnavailable"})

    s3 = boto3.client("s3")
    if action == "upload-url":
        image_type = body.get("contentType")
        size_bytes = body.get("sizeBytes")
        if image_type not in PARTICIPANT_PHOTO_TYPES:
            return _resp(400, {"ok": False, "error": "UnsupportedPhotoType"})
        if (isinstance(size_bytes, bool) or not isinstance(size_bytes, int)
                or size_bytes <= 0 or size_bytes > PARTICIPANT_PHOTO_MAX_SIZE):
            return _resp(400, {"ok": False, "error": "InvalidPhotoSize"})

        extension = PARTICIPANT_PHOTO_TYPES[image_type][0]
        key = f"players/{game_id}/{int(player_id)}/profile-{uuid.uuid4()}.{extension}"
        upload = s3.generate_presigned_post(
            Bucket=bucket,
            Key=key,
            Fields={"Content-Type": image_type},
            Conditions=[
                {"Content-Type": image_type},
                ["content-length-range", 1, PARTICIPANT_PHOTO_MAX_SIZE],
            ],
            ExpiresIn=300,
        )
        return _resp(200, {
            "ok": True,
            "uploadUrl": upload["url"],
            "uploadFields": upload["fields"],
            "photoKey": key,
        })

    if action != "complete":
        return _resp(400, {"ok": False, "error": "InvalidPhotoAction"})

    photo_key = body.get("photoKey")
    prefix = f"players/{game_id}/{int(player_id)}/profile-"
    match = re.fullmatch(
        re.escape(prefix) + r"([0-9a-f-]{36})\.(jpg|png|webp)",
        photo_key if isinstance(photo_key, str) else "",
    )
    if not match:
        return _resp(400, {"ok": False, "error": "InvalidPhotoKey"})
    try:
        uuid.UUID(match.group(1))
    except ValueError:
        return _resp(400, {"ok": False, "error": "InvalidPhotoKey"})

    try:
        uploaded = s3.head_object(Bucket=bucket, Key=photo_key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
            return _resp(400, {"ok": False, "error": "PhotoNotUploaded"})
        raise

    image_type = (uploaded.get("ContentType") or "").strip().lower()
    expected_extension = PARTICIPANT_PHOTO_TYPES.get(image_type, (None, None))[0]
    size_bytes = uploaded.get("ContentLength")
    if (expected_extension is None or not photo_key.endswith(f".{expected_extension}")
            or isinstance(size_bytes, bool) or not isinstance(size_bytes, int)
            or size_bytes <= 0 or size_bytes > PARTICIPANT_PHOTO_MAX_SIZE):
        return _resp(400, {"ok": False, "error": "InvalidPhoto"})

    image = s3.get_object(Bucket=bucket, Key=photo_key, Range="bytes=0-11")
    body_stream = image["Body"]
    try:
        image_header = body_stream.read(12)
    finally:
        body_stream.close()
    if not _participant_photo_type_is_valid(image_type, image_header):
        return _resp(400, {"ok": False, "error": "InvalidPhoto"})

    participants.gp_table.update_item(
        Key={"gameId": game_id, "playerId": int(player_id)},
        UpdateExpression="SET participantPhotoKey = :key",
        ConditionExpression="attribute_exists(playerId) AND attribute_not_exists(participantPhotoKey)",
        ExpressionAttributeValues={":key": photo_key},
    )
    return _resp(200, {"ok": True, "profilePicUrl": participants.player_profile_pic_url({"participantPhotoKey": photo_key})})
