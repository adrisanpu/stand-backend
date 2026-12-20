"""Stage prize images before settings writes, commit the catalog last."""
import uuid
from typing import NamedTuple

from botocore.exceptions import ClientError

from stand_common import game_lifecycle
from stand_common.prizes import staged_prize_image_key, validate_prize_catalog
from stand_common.utils import _iso_now, _resp, log

from operator_api import event_prizes, resources


class PreparedCatalog(NamedTuple):
    catalog: dict
    response: dict
    staged_keys: list[str]


def prepare(item, game_id, owner_user_id, raw_prize_catalog, master_catalog):
    staged_upload_keys = []
    existing_catalog = item.get("prizeCatalog")
    raffle_enabled = (
        resources.is_user_pro(resources.get_user(owner_user_id))
        if (
            isinstance(raw_prize_catalog, dict) and "raffle" in raw_prize_catalog
            or isinstance(existing_catalog, dict) and "raffle" in existing_catalog
        )
        else False
    )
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
        image_data = event_prizes.read_verified_prize_image(image_key)
        if prize.get("sharedPrizeId"):
            continue
        if staged_prize_image_key(owner_user_id, game_id, slot, image_key):
            committed_key = f"games/{owner_user_id}/{game_id}/{slot}/{uuid.uuid4()}.png"
            resources.prize_s3.put_object(
                Bucket=resources.USER_MEDIA_BUCKET,
                Key=committed_key,
                Body=image_data,
                ContentLength=len(image_data),
                ContentType="image/png",
            )
            staged_upload_keys.append(image_key)
            prize["imageKey"] = committed_key
    prepared_prize_response = event_prizes.serialize_prize_catalog({
        **item, "prizeCatalog": prepared_prize_catalog,
    })
    return PreparedCatalog(prepared_prize_catalog, prepared_prize_response, staged_upload_keys)


def commit(write, prepared, preserve_conditions):
    game_id, owner_user_id = write.game_id, write.owner
    prepared_prize_catalog, prepared_prize_response = prepared.catalog, prepared.response
    try:
        latest_item = resources.get_game(game_id)
    except ClientError as e:
        log("GetItem failed before prize catalog update", {"error": str(e), "gameId": game_id})
        return _resp(500, {"error": "PrizeCatalogReadFailed"})
    if not latest_item:
        return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
    if (latest_item.get("ownerUserId") or "") != owner_user_id:
        return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})
    if game_lifecycle.state(latest_item) != "active" or latest_item.get("archivedAt"):
        return _resp(409, {"error": "GameInactive"})
    if (preserve_conditions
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

    condition = write.condition + " AND gameType = :gameType"
    expression_values.update(write.values)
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
        resources.games_table.update_item(**update_kwargs)
    except ClientError as e:
        code = (e.response.get("Error") or {}).get("Code")
        if code == "ConditionalCheckFailedException":
            return _resp(409, {"error": "PrizeCatalogChanged", "gameId": game_id})
        log("Prize catalog update failed", {"error": str(e), "gameId": game_id})
        return _resp(500, {"error": "PrizeCatalogUpdateFailed"})


def cleanup(game_id, staged_upload_keys):
    prize_image_cleanup_pending = False
    for key in staged_upload_keys:
        for attempt in range(2):
            try:
                resources.prize_s3.delete_object_tagging(Bucket=resources.USER_MEDIA_BUCKET, Key=key)
                break
            except Exception as e:
                if attempt == 1:
                    prize_image_cleanup_pending = True
                    log("Committed prize image staging tag cleanup failed", {
                        "gameId": game_id, "key": key, "error": str(e),
                    })
    return prize_image_cleanup_pending
