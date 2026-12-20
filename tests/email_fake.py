"""Small stateful DynamoDB resource fake for email-verification tests."""
from copy import deepcopy
from threading import RLock

from botocore.exceptions import ClientError


class FakeDynamoError(ClientError):
    def __init__(self, code, reasons=None):
        super().__init__({"Error": {"Code": code, "Message": code}}, "Test")
        if reasons is not None:
            self.response["CancellationReasons"] = reasons


class FakeDynamo:
    def __init__(self):
        self.tables = {}
        self.lock = RLock()
        self.meta = type("Meta", (), {})()
        self.meta.client = type("Client", (), {})()
        self.meta.client.transact_write_items = self._transact_write_items

    def _transact_write_items(self, TransactItems):
        return FakeTable(self, "__transactions__")._transact_write_items(TransactItems)

    def Table(self, name):
        return self.tables.setdefault(name, FakeTable(self, name))

    def batch_get_item(self, RequestItems):
        return {"Responses": {
            name: [row for key in request["Keys"] if (row := self.Table(name).get_item(Key=key).get("Item"))]
            for name, request in RequestItems.items()
        }}

    def seed(self, table_name, item):
        table = self.Table(table_name)
        with self.lock:
            table.items[self._key(table_name, item)] = deepcopy(item)

    def rows(self, table_name):
        with self.lock:
            return deepcopy(list(self.Table(table_name).items.values()))

    @staticmethod
    def _key(table_name, item):
        if "clientId" in item and "recordKey" in item:
            return item["clientId"], item["recordKey"]
        if "gameId" in item and "key" in item:
            return item["gameId"], item["key"]
        if "id" in item:
            return (item["id"],)
        if "gameId" in item and "playerId" in item:
            return item["gameId"], int(item["playerId"])
        if "gameId" in item:
            return (item["gameId"],)
        raise ValueError(f"Cannot determine key for {table_name}: {item!r}")


class FakeTable:
    def __init__(self, dynamo, name):
        self.dynamo = dynamo
        self.name = name
        self.items = {}
        self.meta = type("Meta", (), {})()
        self.meta.client = type("Client", (), {})()
        self.meta.client.transact_write_items = self._transact_write_items

    def _key(self, key):
        return self.dynamo._key(self.name, key)

    def get_item(self, Key, **kwargs):
        with self.dynamo.lock:
            item = self.items.get(self._key(Key))
            return {"Item": deepcopy(item)} if item is not None else {}

    def query(self, **kwargs):
        key_condition = kwargs.get("KeyConditionExpression")
        if isinstance(key_condition, str) and "#key BETWEEN" in key_condition:
            values = kwargs["ExpressionAttributeValues"]
            with self.dynamo.lock:
                keys = sorted(key for game, key in self.items
                              if game == values[":game"] and values[":first"] <= key <= values[":last"])
            rows = [{"key": key} for key in keys[:kwargs["Limit"]]]
            page = {"Items": rows}
            if len(rows) < len(keys):
                page["LastEvaluatedKey"] = {"gameId": values[":game"], **rows[-1]}
            return page
        game_id = getattr(getattr(key_condition, "values", None), "gameId", None)
        if game_id is None and getattr(key_condition, "field", None) == "gameId":
            game_id = getattr(key_condition, "value", None)
        if game_id is None:
            # boto3's condition stub is a MagicMock in this test environment.
            game_id = kwargs.get("game_id")
        with self.dynamo.lock:
            items = [deepcopy(item) for item in self.items.values()
                     if game_id is None or item.get("gameId") == game_id]
        items.sort(key=lambda item: int(item.get("playerId", 0)))
        if kwargs.get("ScanIndexForward") is False:
            items.reverse()
        if "Limit" in kwargs:
            items = items[:kwargs["Limit"]]
        return {"Items": items}

    def put_item(self, Item, ConditionExpression=None, **kwargs):
        with self.dynamo.lock:
            key = self._key(Item)
            if ConditionExpression and key in self.items:
                raise FakeDynamoError("ConditionalCheckFailedException")
            self.items[key] = deepcopy(Item)
        return {}

    def update_item(
        self, Key, UpdateExpression, ConditionExpression=None,
        ExpressionAttributeNames=None, ExpressionAttributeValues=None,
        ReturnValues=None, **kwargs
    ):
        values = ExpressionAttributeValues or {}
        names = ExpressionAttributeNames or {}
        with self.dynamo.lock:
            key = self._key(Key)
            item = self.items.setdefault(key, deepcopy(Key))
            if not self._condition(self.name, item, ConditionExpression, values, names):
                raise FakeDynamoError("ConditionalCheckFailedException")
            self._apply_update(item, UpdateExpression, values, names)
            result = {"Attributes": deepcopy(item)} if ReturnValues in ("ALL_NEW", "UPDATED_NEW") else {}
            return result

    def _transact_write_items(self, TransactItems):
        with self.dynamo.lock:
            staged = {name: deepcopy(table.items) for name, table in self.dynamo.tables.items()}
            reasons = []
            failed = False
            for action in TransactItems:
                kind, data = next(iter(action.items()))
                table_name = data["TableName"]
                table_items = staged.setdefault(table_name, {})
                table = self.dynamo.Table(table_name)
                key_data = data.get("Key") or data.get("Item")
                key = self.dynamo._key(table_name, key_data)
                item = table_items.get(key)
                values = data.get("ExpressionAttributeValues") or {}
                names = data.get("ExpressionAttributeNames") or {}
                condition = data.get("ConditionExpression")
                ok = self._condition(table_name, item, condition, values, names, kind, data)
                if not ok:
                    failed = True
                    reasons.append({"Code": "ConditionalCheckFailed"})
                    continue
                reasons.append({"Code": "None"})
                if kind == "Put":
                    table_items[key] = deepcopy(data["Item"])
                elif kind == "Update":
                    if item is None:
                        item = deepcopy(data["Key"])
                        table_items[key] = item
                    self._apply_update(item, data["UpdateExpression"], values, names)
                elif kind == "Delete":
                    table_items.pop(key, None)
            if failed:
                raise FakeDynamoError("TransactionCanceledException", reasons)
            for name, items in staged.items():
                self.dynamo.Table(name).items = items
        return {}

    @staticmethod
    def _condition(table_name, item, condition, values, names, kind=None, data=None):
        if not condition:
            return True
        exists = item is not None
        item = item or {}
        if condition == "attribute_not_exists(gameId)":
            return not exists
        if "lastPlayerId = :previous" in condition:
            return (item.get("lastPlayerId", 0) == values[":previous"]
                    and item.get("playersCount", 0) < values[":max"])
        if "maxPlayers = :max" in condition:
            return (exists and item.get("isActive", True) and item.get("lifecycleState", "active") == "active"
                    and not any(field in item for field in ("archivedAt", "deletionStartedAt", "deletedAt"))
                    and item.get("maxPlayers", 9999) == values[":max"])
        if condition == "playerId = :removedPlayerId":
            return item.get("playerId") == values[":removedPlayerId"]
        if "playersCount = :previousCount" in condition:
            return (item.get("playersCount") == values[":previousCount"]
                    and item.get("validatedCount") == values[":previousValidated"])
        if "attribute_exists(gameId) AND attribute_exists(playerId)" in condition:
            return exists and all(item.get(field) == values.get(f":{field}")
                                  for field in ("validated", "validationCode"))
        if "attribute_not_exists(validated) OR validated =" in condition:
            return exists and not item.get("validated", False)
        if condition == "attribute_exists(gameId) AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)":
            return exists and "archivedAt" not in item and "deletedAt" not in item
        if condition == "attribute_exists(gameId)":
            return exists
        if "lastSentAt" in condition:
            return "lastSentAt" not in item or item["lastSentAt"] <= values[":before"]
        if "#count" in condition:
            return "count" not in item or item["count"] < values[":limit"]
        if "attribute_not_exists(id)" in condition:
            return not exists
        if "attribute_not_exists(clientId)" in condition:
            return not exists
        if "attribute_exists(clientId)" in condition:
            return exists
        if "attribute_not_exists(ownerUserId) OR ownerUserId = :owner" in condition:
            return not exists or item.get("ownerUserId") == values[":owner"]
        if "ownerUserId = :owner AND participationCount = :one" in condition:
            return exists and item.get("ownerUserId") == values[":owner"] and item.get("participationCount") == values[":one"]
        if "ownerUserId = :owner AND participationCount = :expected" in condition:
            return exists and item.get("ownerUserId") == values[":owner"] and item.get("participationCount") == values[":expected"]
        if "challengeId = :cid" in condition:
            return item is not None and item.get("challengeId") == values[":cid"]
        if "attempts < :max AND expiresAt > :now AND #state IN" in condition:
            return (
                item.get("attempts", 0) < values[":max"]
                and item.get("expiresAt", 0) > values[":now"]
                and item.get("state") in (values[":pending"], values[":completed"])
            )
        if "attempts < :max AND expiresAt > :now" in condition:
            return item.get("attempts", 0) < values[":max"] and item.get("expiresAt", 0) > values[":now"]
        if "attribute_exists(verifiedAt) AND expiresAt > :now" in condition:
            return "verifiedAt" in item and item.get("expiresAt", 0) > values[":now"] and item.get("attempts", 0) < values[":max"]
        if "attribute_exists(verifiedAt) AND (attribute_not_exists(playerId)" in condition:
            return (
                exists
                and "verifiedAt" in item
                and ("playerId" not in item or item.get("playerId") == values[":pid"])
            )
        if "attribute_not_exists(playerId)" in condition:
            return not exists
        if "attribute_exists(playerId) AND #kivly = :previous" in condition:
            return exists and item.get("kivly") == values[":previous"]
        if "attribute_exists(playerId) AND attribute_not_exists(" in condition:
            attribute = condition.split("attribute_not_exists(", 1)[1].split(")", 1)[0]
            return exists and "playerId" in item and names.get(attribute, attribute) not in item
        if "attribute_exists(playerId) AND #" in condition and " = :old" in condition:
            attribute = condition.split(" AND ", 1)[1].split(" = ", 1)[0]
            attribute = names.get(attribute, attribute)
            return exists and "playerId" in item and item.get(attribute) == values[":old"]
        if "attribute_exists(playerId)" in condition:
            return exists and "playerId" in item
        if "attribute_exists(gameId)" in condition:
            return (
                exists
                and ("playersCount" not in item or item["playersCount"] < values[":max"])
                and ("isActive" not in item or item["isActive"] is values[":active"])
            )
        if "attribute_not_exists(playersCount) OR playersCount < :max" in condition:
            return "playersCount" not in item or item["playersCount"] < values[":max"]
        if "attempts < :max" in condition:
            return item.get("attempts", 0) < values[":max"]
        return True

    @staticmethod
    def _apply_update(item, expression, values, names):
        if expression.startswith("SET playersCount = :playersCount"):
            item.update(playersCount=values[":playersCount"], validatedCount=values[":validatedCount"])
            return
        if "ADD validatedCount :count" in expression:
            item["validatedCount"] += values[":count"]
            item["lastValidatedAt"] = values[":now"]
            return
        if "validatedAt = " in expression:
            item.update(validated=True, validatedAt=values.get(":t", values.get(":now")))
            if ":state" in values:
                item["mobilePlay"] = values[":state"]
            return
        if "ADD participationCount :one" in expression:
            item["ownerUserId"] = values[":owner"]
            item.setdefault("email", values[":email"])
            if ":name" in values:
                item.setdefault(names["#name"], values[":name"])
            if ":phone" in values:
                item.setdefault("phone", values[":phone"])
            item["participationCount"] = int(item.get("participationCount", 0)) + int(values[":one"])
            return
        if "ADD participationCount :minus" in expression:
            item["participationCount"] = int(item.get("participationCount", 0)) + int(values[":minus"])
            return
        if expression == "SET #kivly = :kivly":
            item["kivly"] = deepcopy(values[":kivly"])
            return
        if "ADD attempts :one" in expression:
            item["attempts"] = int(item.get("attempts", 0)) + int(values[":one"])
            return
        if "ADD #count :one" in expression:
            item["count"] = int(item.get("count", 0)) + int(values[":one"])
            item["expiresAt"] = values[":ttl"]
            return
        if "ADD playersCount :one" in expression:
            item["playersCount"] = int(item.get("playersCount", 0)) + int(values[":one"])
            item["lastJoinAt"] = values[":now"]
            item["lastPlayerId"] = values[":pid"]
            item.setdefault("validatedCount", values[":zero"])
            return
        if "lastSentAt = :now" in expression:
            item.update(lastSentAt=values[":now"], challengeId=values[":cid"], expiresAt=values[":ttl"])
            return
        if "if_not_exists(verifiedAt, :now)" in expression:
            item.setdefault("verifiedAt", values[":now"])
            return
        if expression.startswith("SET #") and expression.endswith(" = :new"):
            field_token = expression.split(" ", 2)[1]
            item[names[field_token]] = values[":new"]
            return
        if "verifiedAt = if_not_exists" in expression:
            item.setdefault("verifiedAt", values[":at"])
            item["verificationMethod"] = values[":method"]
            return
        if "SET" in expression:
            attr = names.get("#state", "state")
            if ":failed" in values:
                item[attr] = values[":failed"]
            elif ":pending" in values and ":sending" in values:
                item[attr] = values[":pending"]
            elif ":completed" in values:
                item[attr] = values[":completed"]
                item["playerId"] = int(values[":pid"])
            elif "lastSentAt" in expression:
                item.update(lastSentAt=values[":now"], challengeId=values[":cid"], expiresAt=values[":ttl"])
            return
