import os
from datetime import datetime, timezone

import boto3

from stand_common.game_runtime.registry import GAMES
from stand_common.utils import _parse_iso

GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-events")
USERS_TABLE = os.environ.get("USERS_TABLE", "stand-prod-user-table")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-players")
EMAIL_VERIFICATION_TABLE = os.environ.get("EMAIL_VERIFICATION_TABLE", "")
PLAYER_TOKEN_SECRET = os.environ.get("PLAYER_TOKEN_SECRET", "stand-dev-player-token-v1")
CATALOG_TABLE = os.environ.get("CATALOG_TABLE", "stand-prod-catalog-table")
USER_MEDIA_BUCKET = os.environ.get("USER_MEDIA_BUCKET", "")
CUSTOM_ASSETS_TABLE = os.environ.get("CUSTOM_ASSETS_TABLE", "")
GSI_OWNER = os.environ.get("GSI_OWNER", "gsi-ownerUserId")
GSI_GAMENAME = os.environ.get("GSI_GAMENAME", "gsi-gameName")  # optional; only if you created it
dynamodb = boto3.resource("dynamodb")
games_table = dynamodb.Table(GAMES_TABLE)
users_table = dynamodb.Table(USERS_TABLE)
gp_table = dynamodb.Table(GAMEPLAYER_TABLE)
catalog_table = dynamodb.Table(CATALOG_TABLE)
prize_s3 = boto3.client("s3")
SUPPORTED_GAME_TYPES = GAMES.keys()


def get_query_params(event):
    return event.get("queryStringParameters") or {}


def is_user_pro(user_item: dict) -> bool:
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


def get_user(user_id: str):
    resp = users_table.get_item(Key={"userId": user_id}, ConsistentRead=True)
    return resp.get("Item")


def get_game(game_id: str):
    return games_table.get_item(Key={"gameId": game_id}).get("Item")
