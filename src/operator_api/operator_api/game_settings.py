"""Validate the entire patch before a single compare-and-set."""
from typing import NamedTuple

from botocore.exceptions import ClientError

from stand_common import custom_assets, game_styles, instagram
from stand_common import rewards as stack_prizes
from stand_common.game_access import access_for_update
from stand_common.game_runtime.registry import GAMES
from stand_common.utils import _resp

from operator_api import resources


class ConfigWrite(NamedTuple):
    game_id: str
    owner: str
    now: str
    condition: str
    values: dict


def config_write(game_id, owner, now, item):
    condition = ("attribute_exists(gameId) AND ownerUserId = :owner "
                 "AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)")
    values = {":owner": owner}
    if "isActive" in item:
        condition += " AND isActive = :configActive"
        values[":configActive"] = True
    else:
        condition += " AND attribute_not_exists(isActive)"
    return ConfigWrite(game_id, owner, now, condition, values)


def configure(plugin, settings, owner, item=None):
    if not isinstance(settings, dict):
        raise ValueError("settings must be an object.")
    name = plugin.name.lower()
    if settings.keys() - {name}:
        raise ValueError(f"Only settings.{name} is supported for {plugin.name}.")
    if name in settings and (not plugin.configure or not isinstance(settings[name], dict)):
        raise ValueError(f"settings.{name} must be an object.")
    if item is None and not settings and name in ("empareja2", "letras", "impostor"):
        if name == "letras":
            from stand_common.games.letras.word import DEFAULT_LETRAS_WORD
            settings = {name: {"objectiveWord": DEFAULT_LETRAS_WORD}}
        elif name == "impostor":
            from stand_common.games.impostor.commands import DEFAULT_WORDS
            settings = {name: {"maxPlayers": 8, "words": list(DEFAULT_WORDS)}}
        else:
            settings = {name: {}}
    if not settings and (item is not None or not (plugin.evidence or "spin" in plugin.participant)):
        return None
    def catalog():
        user = resources.users_table.get_item(Key={"userId": owner}, ConsistentRead=True).get("Item")
        if not user or not isinstance(user.get("sharedPrizeCatalog"), list):
            raise ValueError("SharedPrizeCatalogRequired")
        return user["sharedPrizeCatalog"]

    return plugin.configure(settings.get(name), item or {}, catalog)


def save(write, item, settings, body):
    plugin = GAMES.get(item.get("gameType"))
    if not plugin:
        return _resp(400, {"error": "UnsupportedGameType"})
    if {"visualScenario", "visualAssets"} & body.keys():
        return _resp(400, {"error": "UnsupportedCustomVisuals"})
    snapshot = None
    change_pack = "empareja2PackId" in body
    split_pack_fields = {"empareja2ScenarioPackId", "empareja2ElementsPackId"}
    change_split_packs = bool(split_pack_fields & body.keys())
    split_snapshots = {}
    if change_pack and change_split_packs:
        return _resp(400, {"error": "InvalidCustomVisuals"})
    if change_pack:
        if plugin.name != "EMPAREJA2":
            return _resp(400, {"error": "UnsupportedCustomVisuals"})
        pack_id = body["empareja2PackId"]
        if pack_id is not None:
            user = resources.get_user(write.owner)
            if not user or user.get("empareja2StylesEnabled") is not True:
                return _resp(403, {"error": "CustomVisualsUnavailable"})
            if not resources.CUSTOM_ASSETS_TABLE or not resources.USER_MEDIA_BUCKET:
                return _resp(503, {"error": "AssetLibraryUnavailable"})
            try:
                snapshot = custom_assets.empareja2_snapshot(
                    resources.dynamodb.Table(resources.CUSTOM_ASSETS_TABLE), write.owner, pack_id,
                )
            except custom_assets.AssetError as exc:
                return _resp(exc.status, {"error": exc.code})
    if change_split_packs:
        if plugin.name != "EMPAREJA2" or not split_pack_fields.issubset(body):
            return _resp(400, {"error": "InvalidCustomVisuals"})
        pack_ids = (body["empareja2ScenarioPackId"], body["empareja2ElementsPackId"])
        if any(pack_id is not None and not isinstance(pack_id, str) for pack_id in pack_ids):
            return _resp(400, {"error": "InvalidCustomVisuals"})
        if any(pack_id is not None for pack_id in pack_ids):
            user = resources.get_user(write.owner)
            if not user or user.get("empareja2StylesEnabled") is not True:
                return _resp(403, {"error": "CustomVisualsUnavailable"})
            if not resources.CUSTOM_ASSETS_TABLE or not resources.USER_MEDIA_BUCKET:
                return _resp(503, {"error": "AssetLibraryUnavailable"})
            table = resources.dynamodb.Table(resources.CUSTOM_ASSETS_TABLE)
            for pack_id in pack_ids:
                if pack_id is not None and pack_id not in split_snapshots:
                    try:
                        split_snapshots[pack_id] = custom_assets.empareja2_snapshot(
                            table, write.owner, pack_id,
                        )
                    except custom_assets.AssetError as exc:
                        return _resp(exc.status, {"error": exc.code})
    try:
        access = (access_for_update(item, body.get("playMode"), body.get("joinChannel"))
                  if {"playMode", "joinChannel"} & body.keys() else {})
        style = game_styles.resolve(plugin.name, body if "gameStyle" in body else item)
        config = configure(plugin, settings, write.owner, item)
    except ValueError as exc:
        return _resp(400, {"error": str(exc)})
    revision = int(item.get("configRevision", 0))
    condition = write.condition + " AND gameType = :gt"
    values = {**write.values, ":gt": plugin.name, ":next": revision + 1, ":u": write.now}
    if "configRevision" in item:
        condition += " AND configRevision = :expected"
        values[":expected"] = revision
    else:
        condition += " AND attribute_not_exists(configRevision)"
    assignments = ["configRevision = :next", "updatedAt = :u"]
    fields = {**body, **access, **style}
    names = {}
    removals = []
    if change_split_packs:
        scenario_pack_id, elements_pack_id = pack_ids
        removals.append("empareja2PackId")
        for field, pack_id, snapshot_field in (
            ("empareja2ScenarioPackId", scenario_pack_id, "visualScenario"),
            ("empareja2ElementsPackId", elements_pack_id, "visualAssets"),
        ):
            if pack_id is None:
                removals.extend((field, snapshot_field))
            else:
                assignments.extend((f"{field} = :{field}", f"{snapshot_field} = :{snapshot_field}"))
                values[":" + field] = pack_id
                values[":" + snapshot_field] = split_snapshots[pack_id][snapshot_field]
    if change_pack:
        for field in ("empareja2PackId", "visualScenario", "visualAssets"):
            if snapshot is None:
                removals.append(field)
            else:
                assignments.append(f"{field} = :{field}")
                values[":" + field] = snapshot[field]
        removals.extend(("empareja2ScenarioPackId", "empareja2ElementsPackId"))
    if (fields.get("prizeNotification") or {}).get("instagram") is True:
        proposed = {**item, "prizeNotification": fields["prizeNotification"]}
        if not instagram.dm_enabled(proposed):
            return _resp(409, {"error": "InstagramDmUnavailable"})
        try:
            connection = instagram.get_connection(resources.dynamodb, write.owner)
            if not connection or connection.get("status") != "connected":
                return _resp(400, {"error": "InstagramNotConnected"})
            if not connection.get("webhookSubscribed"):
                return _resp(400, {"error": "InstagramWebhookNotSubscribed"})
            existing_id = (item.get("instagram") or {}).get("igAccountId")
            if existing_id and existing_id != connection.get("igAccountId"):
                if "rewardRevision" in item:
                    condition += " AND rewardRevision = :rewardRevision"
                    values[":rewardRevision"] = item["rewardRevision"]
                else:
                    condition += " AND attribute_not_exists(rewardRevision)"
                awards = stack_prizes.award_records(resources.dynamodb, write.game_id)
                if any(row.get("id", "").startswith("award_") and
                       (row.get("state") == "instagram_required" or row.get("instagramDmState") == "pending")
                       for row in awards):
                    return _resp(409, {"error": "InstagramPendingAwards"})
            active_instagram = {**instagram.prepare_event_activation(resources.dynamodb, item, connection=connection),
                                "dmDeliveryEnabled": True}
        except instagram.InstagramError as exc:
            return _resp(exc.status, {"error": exc.code})
        names["#ig"] = "instagram"
        assignments.append("#ig = :instagram")
        values[":instagram"] = active_instagram
        if "instagram" in item:
            condition += " AND #ig = :previousInstagram"
            values[":previousInstagram"] = item["instagram"]
        else:
            condition += " AND attribute_not_exists(#ig)"
    if "prizeNotification" in fields and "legacyPrizeNotification" not in item:
        assignments.append("legacyPrizeNotification = :legacyNotification")
        values[":legacyNotification"] = stack_prizes.legacy_notification_channels(item)
        condition += " AND attribute_not_exists(legacyPrizeNotification)"
    if "participantFields" in fields:
        if "formRevision" in item:
            condition += " AND formRevision = :formRevision"
            values[":formRevision"] = item["formRevision"]
        else:
            condition += " AND attribute_not_exists(formRevision)"
    for name, param in (("participantFields", ":pf"), ("showRaffleOnHome", ":show"), ("gameStyle", ":style"),
                        ("prizeNotification", ":notification"), ("playMode", ":pm"), ("joinChannel", ":jc")):
        if name in fields:
            assignments.append(f"{name} = {param}")
            values[param] = fields[name]
    if config is not None:
        names["#type"] = "type"
        if "type" in item:
            names["#game"] = plugin.name
            assignments.append("#type.#game = :config")
            values[":config"] = config
            if plugin.name in item["type"]:
                condition += " AND #type.#game = :previous"
                values[":previous"] = item["type"][plugin.name]
            else:
                condition += " AND attribute_not_exists(#type.#game)"
        else:
            assignments.append("#type = :config")
            condition += " AND attribute_not_exists(#type)"
            values[":config"] = {plugin.name: config}
        if "maxPlayers" in config:
            assignments.append("maxPlayers = :maximum")
            values[":maximum"] = config["maxPlayers"]
    try:
        resources.games_table.update_item(
            Key={"gameId": write.game_id}, UpdateExpression="SET " + ", ".join(assignments)
            + (" REMOVE " + ", ".join(removals) if removals else ""),
            ConditionExpression=condition, ExpressionAttributeValues=values,
            **({"ExpressionAttributeNames": names} if names else {}),
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return _resp(412, {"error": "ConfigurationChanged"})
        raise
