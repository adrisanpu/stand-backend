import os

import boto3

from stand_common import kivly_registration
from stand_common.game_access import resolve_game_access
from stand_common.prizes import serialize_prize_catalog
from stand_common.utils import _as_int as parse_int, mask_email

GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-events-v2")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-players-v2")
CATALOG_TABLE = os.environ.get("CATALOG_TABLE", "stand-prod-catalog-table")
PLAYER_TOKEN_SECRET = os.environ.get("PLAYER_TOKEN_SECRET", "stand-dev-player-token-v1")
dynamo_r = boto3.resource("dynamodb")
games_table = dynamo_r.Table(GAMES_TABLE)
gp_table = dynamo_r.Table(GAMEPLAYER_TABLE)
catalog_table = dynamo_r.Table(CATALOG_TABLE)


def _as_int(x) -> int:
    return parse_int(x) or 0


def player_display_label(player: dict) -> str:
    username = (player.get("username") or "").strip()
    if username:
        return username
    email = (player.get("email") or "").strip()
    if email:
        return mask_email(email)
    return f"Jugador {player.get('playerId', '')}"


def player_profile_pic_url(player: dict) -> str | None:
    photo_key = player.get("participantPhotoKey")
    if photo_key:
        bucket = os.environ.get("USER_MEDIA_BUCKET")
        if not bucket:
            raise RuntimeError("Missing USER_MEDIA_BUCKET for participant photo")
        return boto3.client("s3").generate_presigned_url(
            "get_object", Params={"Bucket": bucket, "Key": photo_key}, ExpiresIn=3600,
        )
    return None


def get_game(game_id: str) -> dict | None:
    resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
    item = resp.get("Item")
    if item and (item.get("deletedAt") or item.get("deletionStartedAt")):
        return None
    return kivly_registration.apply_account_settings(dynamo_r, item)


def public_prize_catalog(meta: dict):
    if "prizeCatalog" not in meta:
        return None
    catalog = meta["prizeCatalog"]
    shared_catalog = []
    if isinstance(catalog, dict) and meta.get("ownerUserId") and any(
        isinstance(prize, dict) and prize.get("sharedPrizeId")
        for prize in catalog.values()
    ):
        user = dynamo_r.Table(os.environ["USERS_TABLE"]).get_item(
            Key={"userId": meta["ownerUserId"]}, ProjectionExpression="sharedPrizeCatalog",
        ).get("Item") or {}
        shared_catalog = user.get("sharedPrizeCatalog") or []
    return serialize_prize_catalog(
        catalog,
        meta.get("ownerUserId") or "",
        meta.get("gameId") or "",
        os.environ.get("USER_MEDIA_BUCKET", ""),
        boto3.client("s3").generate_presigned_url,
        shared_catalog=shared_catalog,
    )


def is_mobile_play(meta: dict) -> bool:
    return resolve_game_access(meta)["playMode"] == "mobile"


def get_player(game_id: str, player_id: int) -> dict | None:
    resp = gp_table.get_item(Key={"gameId": game_id, "playerId": int(player_id)}, ConsistentRead=True)
    return resp.get("Item")
