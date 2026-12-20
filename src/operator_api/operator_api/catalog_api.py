import os

from boto3.dynamodb.conditions import Key

from stand_common.games.empareja2 import catalog as empareja2_catalog
from stand_common import empareja2_contributions, game_lifecycle
from stand_common.utils import _get_claims, _read_json_body, _resp, is_valid_join_code

from operator_api import resources

EMPAREJA2_CATALOG_ID = "EMPAREJA2#CHARACTERS#v1"


def empareja2_catalog_pair_count() -> int:
    """Count distinct pair groups in the current empareja2 character catalog."""
    return len(empareja2_catalog.group_items(_empareja2_catalog_items()))


def _empareja2_catalog_items():
    items = []
    kwargs = {"KeyConditionExpression": Key("catalogId").eq(EMPAREJA2_CATALOG_ID), "ConsistentRead": True}
    while True:
        resp = resources.catalog_table.query(**kwargs)
        items.extend(resp.get("Items") or [])
        lek = resp.get("LastEvaluatedKey")
        if not lek:
            break
        kwargs["ExclusiveStartKey"] = lek
    return items


def list_pairs(event):
    owner = (_get_claims(event).get("sub") or "").strip()
    if not owner:
        return _resp(401, {"error": "Unauthorized"})
    game_id = (resources.get_query_params(event).get("gameId") or "").strip()
    if not is_valid_join_code(game_id):
        return _resp(400, {"error": "InvalidGameId"})
    game = resources.games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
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
                "imageUrl": resources.prize_s3.generate_presigned_url(
                    "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600,
                ),
            })
        pairs.append({"id": group, "characters": characters})
    return _resp(200, {"ok": True, "pairs": pairs})


def contribute(event, method):
    owner = (_get_claims(event).get("sub") or "").strip()
    if not owner:
        return _resp(401, {"error": "Unauthorized"})
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "InvalidBody"})
    game_id = body.get("gameId")
    if not isinstance(game_id, str) or not is_valid_join_code(game_id):
        return _resp(400, {"error": "InvalidGameId"})
    game = resources.games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
    if not game or game.get("ownerUserId") != owner:
        return _resp(404, {"error": "GameNotFound"})
    if game.get("gameType") != "EMPAREJA2":
        return _resp(400, {"error": "InvalidGameType"})
    if game_lifecycle.state(game) != "active" or game.get("archivedAt") or game.get("deletedAt") or game.get("deletionStartedAt"):
        return _resp(409, {"error": "GameInactive"})
    char_bucket = os.environ.get("CHAR_BUCKET")
    if not resources.USER_MEDIA_BUCKET or not char_bucket:
        return _resp(503, {"error": "CatalogImagesUnavailable"})
    try:
        if method == "POST":
            result = empareja2_contributions.upload_url(resources.prize_s3, resources.USER_MEDIA_BUCKET, owner, game_id, body)
        elif method == "PUT":
            result = empareja2_contributions.publish(
                resources.dynamodb, resources.games_table, resources.catalog_table, resources.prize_s3, resources.USER_MEDIA_BUCKET, char_bucket,
                owner, game, body, _empareja2_catalog_items(),
            )
        else:
            return _resp(405, {"error": "Method not allowed"})
        return _resp(200, result)
    except empareja2_contributions.CatalogError as exc:
        return _resp(exc.status, {"error": exc.code})
