"""Validate the entire patch before a single compare-and-set."""
from typing import NamedTuple

from botocore.exceptions import ClientError

from stand_common import game_styles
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
    names = {}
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
            Key={"gameId": write.game_id}, UpdateExpression="SET " + ", ".join(assignments),
            ConditionExpression=condition, ExpressionAttributeValues=values,
            **({"ExpressionAttributeNames": names} if names else {}),
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return _resp(412, {"error": "ConfigurationChanged"})
        raise
