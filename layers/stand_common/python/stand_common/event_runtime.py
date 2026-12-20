"""Event counters and unique validation-code ownership, separate from configuration."""
import os
import secrets

from stand_common.utils import batch_get


RUNTIME_FIELDS = frozenset({
    "playersCount", "validatedCount", "lastPlayerId", "lastJoinAt", "lastValidatedAt",
    "validationCodes", "validationCodesInitialized", "validationCodeOffset", "validationCodeCounter",
})


def _runtime_key(game_id):
    return {"gameId": game_id, "key": "RUNTIME"}


def _code_key(game_id, code):
    return {"gameId": game_id, "key": f"CODE#{int(code):04d}"}


def migration_rows(game, players):
    """Rebuild derived counts/ownership from the roster, retaining deleted IDs' high-water mark."""
    game_id = game["gameId"]
    runtime = {
        **_runtime_key(game_id), "playersCount": 0, "validatedCount": 0,
        "lastPlayerId": int(game.get("lastPlayerId", 0)),
        **{key: game[key] for key in ("lastJoinAt", "lastValidatedAt") if key in game},
    }
    mappings = {}
    ids = set()
    for player in players:
        pid = int(player["playerId"])
        if player["gameId"] != game_id or pid in ids or pid != player["playerId"]:
            raise ValueError(f"Invalid or duplicate participant in {game_id}")
        ids.add(pid)
        runtime["playersCount"] += 1
        runtime["validatedCount"] += int(bool(player.get("validated")))
        runtime["lastPlayerId"] = max(runtime["lastPlayerId"], pid)
        if player.get("validationCode") is None:
            continue
        raw_code = player["validationCode"]
        code = int(raw_code)
        if (not 0 <= code <= 9999 or (not isinstance(raw_code, str) and raw_code != code)):
            raise ValueError(f"Invalid or duplicate validation code in {game_id}")
        if code in mappings:
            if game.get("isActive") is not False:
                raise ValueError(f"Invalid or duplicate validation code in {game_id}")
            mapping = mappings[code]
            if "playerId" in mapping:
                mapping["playerIds"] = [mapping.pop("playerId")]
            mapping["playerIds"] = sorted([*mapping["playerIds"], pid])
        else:
            mappings[code] = {**_code_key(game_id, code), "playerId": pid}
    return [runtime, *mappings.values()]


def read(dynamo, game_id):
    """The first successful enrollment creates the counter row for a new event."""
    return dynamo.Table(os.environ["EVENT_RUNTIME_TABLE"]).get_item(
        Key=_runtime_key(game_id), ConsistentRead=True,
    ).get("Item", {"playersCount": 0, "validatedCount": 0, "lastPlayerId": 0})


def counts(dynamo, game_id):
    runtime = read(dynamo, game_id)
    return {"playerCount": int(runtime["playersCount"]), "validatedCount": int(runtime["validatedCount"])}


def player_counts(dynamo, games):
    """The operator page is limited to DynamoDB's 100-key batch size."""
    name = os.environ["EVENT_RUNTIME_TABLE"]
    counts = {item["gameId"]: 0 for item in games}
    keys = [_runtime_key(gid) for gid in counts]
    for row in batch_get(dynamo, name, keys, RuntimeError("EventCountsUnavailable")):
        counts[row["gameId"]] = int(row["playersCount"])
    return counts


def players_by_code(dynamo, players, game_id, code):
    code = int(code)
    if not 0 <= code <= 9999:
        return []
    mapping = dynamo.Table(os.environ["EVENT_RUNTIME_TABLE"]).get_item(
        Key=_code_key(game_id, code), ConsistentRead=True,
    ).get("Item")
    if not mapping:
        return []
    if "playerIds" in mapping:
        from stand_common.http_api import RequestError
        raise RequestError("AmbiguousValidationCode", 409)
    player = players.get_item(
        Key={"gameId": game_id, "playerId": mapping["playerId"]}, ConsistentRead=True,
    ).get("Item")
    if not player or player.get("validationCode") is None or int(player["validationCode"]) != code:
        return []
    return [player]


def available_code(dynamo, game_id):
    """After a collision, find a gap in ordered mappings; the transaction still claims it."""
    table = dynamo.Table(os.environ["EVENT_RUNTIME_TABLE"])
    start = 1000 + secrets.randbelow(9000)
    for candidate, end in ((start, 9999), (1000, start - 1)):
        while candidate <= end:
            page = table.query(
                KeyConditionExpression="gameId = :game AND #key BETWEEN :first AND :last",
                ExpressionAttributeNames={"#key": "key"},
                ExpressionAttributeValues={
                    ":game": game_id, ":first": f"CODE#{candidate}", ":last": f"CODE#{end}",
                },
                ProjectionExpression="#key", Limit=100, ConsistentRead=True,
            )
            for row in page["Items"]:
                if row["key"] != f"CODE#{candidate}":
                    return candidate
                candidate += 1
            if not page.get("LastEvaluatedKey"):
                if candidate <= end:
                    return candidate
                break
    return None


def join_actions(player, max_players, now):
    game_id, pid = player["gameId"], player["playerId"]
    table = os.environ["EVENT_RUNTIME_TABLE"]
    previous = "lastPlayerId = :previous"
    if pid == 1:
        previous = f"(attribute_not_exists(lastPlayerId) OR {previous})"
    return [
        {"Update": {
            "TableName": table, "Key": _runtime_key(game_id),
            "UpdateExpression": (
                "SET lastPlayerId = :pid, lastJoinAt = :now, validatedCount = if_not_exists(validatedCount, :zero) "
                "ADD playersCount :one"
            ),
            "ConditionExpression": f"{previous} AND (attribute_not_exists(playersCount) OR playersCount < :max)",
            "ExpressionAttributeValues": {
                ":pid": pid, ":previous": pid - 1, ":max": max_players, ":one": 1, ":zero": 0, ":now": now,
            },
        }},
        {"Put": {
            "TableName": table,
            "Item": {**_code_key(game_id, player["validationCode"]), "playerId": pid},
            "ConditionExpression": "attribute_not_exists(gameId)",
        }},
    ]


def validate_action(game_id, count, now):
    return {"Update": {
        "TableName": os.environ["EVENT_RUNTIME_TABLE"], "Key": _runtime_key(game_id),
        "UpdateExpression": "SET lastValidatedAt = :now ADD validatedCount :count",
        "ConditionExpression": "attribute_exists(gameId)",
        "ExpressionAttributeValues": {":now": now, ":count": count},
    }}


def removal_actions(dynamo, player):
    game_id = player["gameId"]
    runtime = read(dynamo, game_id)
    count, validated = int(runtime["playersCount"]), int(runtime["validatedCount"])
    remaining = validated - int(bool(player.get("validated")))
    if not 0 <= remaining < count:
        raise ValueError("Inconsistent event counters")
    table = os.environ["EVENT_RUNTIME_TABLE"]
    actions = [{"Update": {
        "TableName": table, "Key": _runtime_key(game_id),
        "UpdateExpression": "SET playersCount = :playersCount, validatedCount = :validatedCount",
        "ConditionExpression": "playersCount = :previousCount AND validatedCount = :previousValidated",
        "ExpressionAttributeValues": {
            ":previousCount": count, ":previousValidated": validated,
            ":playersCount": count - 1, ":validatedCount": remaining,
        },
    }}]
    if player.get("validationCode") is not None:
        mapping = dynamo.Table(table).get_item(
            Key=_code_key(game_id, player["validationCode"]), ConsistentRead=True,
        ).get("Item") or {}
        if "playerIds" in mapping:
            from stand_common.http_api import RequestError
            raise RequestError("AmbiguousValidationCode", 409)
        actions.append({"Delete": {
            "TableName": table, "Key": _code_key(game_id, player["validationCode"]),
            "ConditionExpression": "playerId = :removedPlayerId",
            "ExpressionAttributeValues": {":removedPlayerId": player["playerId"]},
        }})
    return actions
