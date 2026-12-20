import os
from stand_common import event_runtime, game_forms

import boto3
from botocore.exceptions import ClientError
from stand_common.game_runtime.registry import GAMES
from stand_common.http_api import RequestError
from stand_common.utils import log, _resp, _iso_now
from stand_common import rewards as stack_prizes
from stand_common import game_lifecycle

# ===== ENV =====
GAMES_TABLE = os.environ.get("GAMES_TABLE", "")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "")
GAME_TABLE = os.environ.get("GAME_TABLE", "")

# S3 (private bucket + presigned urls)
CHAR_BUCKET = os.environ.get("CHAR_BUCKET", "")            # e.g. "empareja2-characters"
CHAR_URL_TTL = int(os.environ.get("CHAR_URL_TTL", "120"))  # seconds
USER_MEDIA_BUCKET = os.environ.get("USER_MEDIA_BUCKET", "")

dynamo_r = boto3.resource("dynamodb")
s3 = boto3.client("s3")

games_table = dynamo_r.Table(GAMES_TABLE)
gp_table = dynamo_r.Table(GAMEPLAYER_TABLE)

# ===== Parsing =====

def to_int_code(code_str: str):
    try:
        return int(str(code_str).strip())
    except Exception:
        return None

# ===== S3 presign =====

def presign_character_png(character_name: str, image_key: str | None = None) -> str | None:
    """
    Returns a temporary URL to a PRIVATE S3 object: <characterName>.png
    """
    if not CHAR_BUCKET or not character_name:
        return None

    key = image_key or f"{character_name}.png"
    try:
        return s3.generate_presigned_url(
            ClientMethod="get_object",
            Params={"Bucket": CHAR_BUCKET, "Key": key},
            ExpiresIn=CHAR_URL_TTL,
        )
    except Exception as e:
        log("presign_error", {"error": repr(e), "bucket": CHAR_BUCKET, "key": key})
        return None

def player_profile_pic_url(player: dict) -> str:
    photo_key = player.get("participantPhotoKey")
    if not USER_MEDIA_BUCKET or not photo_key:
        return ""
    try:
        return s3.generate_presigned_url(
            ClientMethod="get_object",
            Params={"Bucket": USER_MEDIA_BUCKET, "Key": photo_key},
            ExpiresIn=3600,
        )
    except Exception as e:
        log("participant_photo_presign_error", {"error": repr(e)})
        return ""

# ===== Dynamo helpers =====

def get_game_meta(game_id: str):
    resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
    return resp.get("Item")

def query_players_by_code(game_id: str, code_int: int):
    return event_runtime.players_by_code(dynamo_r, gp_table, game_id, code_int)

def set_validated(game_id: str, player_id: int) -> bool:
    now = _iso_now()
    try:
        meta = get_game_meta(game_id)
        if not meta or not meta.get("isActive", True):
            raise stack_prizes.PrizeError("GameInactive")
        stack_prizes.transact(dynamo_r, [
            stack_prizes.game_update(meta, "", {":active": True}, extra=" AND isActive = :active"),
            event_runtime.validate_action(game_id, 1, now),
            {"Update": {
                "TableName": GAMEPLAYER_TABLE, "Key": {"gameId": game_id, "playerId": int(player_id)},
                "UpdateExpression": "SET validated = :v, validatedAt = :t",
                "ExpressionAttributeValues": {":v": True, ":t": now, ":f": False},
                "ConditionExpression": "attribute_exists(playerId) AND (attribute_not_exists(validated) OR validated = :f)",
            }},
        ])
        return True
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return False
        raise

# ===== Feature gating via type.<game> =====

def is_quiz_required(player_item: dict, game_type_upper: str) -> bool:
    """
    Quiz is optional by plan.
    If not present => NOT required.
    Reads ONLY from type.<game>.quizRequired
    """
    t = player_item.get("type") or {}
    g = t.get(game_type_upper) or {}
    return bool(g.get("quizRequired", False))

def is_quiz_completed(player_item: dict, game_type_upper: str) -> bool:
    """
    Reads ONLY from type.<game>.quizCompleted
    Missing => False
    """
    t = player_item.get("type") or {}
    g = t.get(game_type_upper) or {}
    return bool(g.get("quizCompleted", False))



def operator(event, meta):
    return _resp(200, validate(meta, event["body"].get("codes")))


def validate(meta: dict, codes: list[str]) -> dict:
    plugin = GAMES.get(meta.get("gameType"))
    if not plugin or not plugin.validate:
        raise RequestError("UnsupportedGameType")
    if not isinstance(codes, list) or not codes or len(codes) > 2:
        raise RequestError("InvalidCodes")
    if not meta.get("isActive", True):
        raise RequestError("GameInactive", 403)
    game_id = meta["gameId"]
    game_type = plugin.name
    if game_forms.moment(meta) == "after_registration":
        for code in codes:
            number = to_int_code(str(code))
            if number is not None:
                for player in query_players_by_code(game_id, number):
                    if game_forms.pending(meta, player, "after_registration"):
                        raise RequestError("QuizRequired", 409)

    ctx = {
        "gameId": game_id,
        "codes": codes,
        "gameType": game_type,
        "gameMeta": meta,

        # helpers
        "log": log,
        "to_int_code": to_int_code,
        "query_players_by_code": query_players_by_code,
        "set_validated": set_validated,

        # s3
        "presign_character_png": presign_character_png,
        "player_profile_pic_url": player_profile_pic_url,

        # feature gating via type.<game>
        "is_quiz_required": (lambda player, gt: game_forms.pending(meta, player, "after_registration"))
            if "formConfig" in meta else is_quiz_required,
        "is_quiz_completed": is_quiz_completed,

    }

    result = plugin.validate(ctx)
    if result.get("valid") and (meta.get("prizeCatalog") or {}).get("validation", {}).get("name"):
        for validated in result.get("players") or []:
            player_id = validated.get("playerId")
            if player_id is None:
                continue
            try:
                player = gp_table.get_item(
                    Key={"gameId": game_id, "playerId": int(player_id)}, ConsistentRead=True,
                ).get("Item")
                if player:
                    current_meta = game_lifecycle.current(dynamo_r, game_id)
                    game_lifecycle.issue_native_award(
                        dynamo_r, current_meta, player, "validation",
                    )
            except (ClientError, stack_prizes.PrizeError) as exc:
                log("native_validation_prize_queue_error", {
                    "gameId": game_id, "playerId": int(player_id), "error": repr(exc),
                })

    log("validate_result", {
        "gameId": game_id,
        "gameType": game_type,
        "valid": result.get("valid"),
        "reason": result.get("reason"),
    })

    return result
