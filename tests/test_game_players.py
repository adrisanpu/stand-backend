"""Owner-only player roster and removal API tests."""
import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from operator_api import resources, roster
from stand_common import event_runtime

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "layers" / "stand_common" / "python"))
from tests.email_fake import FakeDynamo, FakeDynamoError


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


with patch("boto3.resource"), patch("boto3.client"):
    game = load("game_players_lambda", ROOT / "src" / "operator_api" / "lambda_function.py")


def event(method, path, body=None, query=None, owner="owner"):
    return {
        "rawPath": path,
        "requestContext": {
            "http": {"method": method},
            "authorizer": {"jwt": {"claims": {"sub": owner}}},
        },
        "queryStringParameters": query or {},
        "body": json.dumps(body) if body is not None else None,
    }


def response_body(response):
    return json.loads(response["body"])


def test_stage_prefixed_roster_route_does_not_fall_through_to_game_list():
    request = event("GET", "/prod/v2/events/ABC123/participants/")
    with patch.object(resources, "games_table") as table:
        table.get_item.return_value = {}
        response = game.lambda_handler(request, None)
    assert response["statusCode"] == 404
    assert response_body(response)["error"] == "GameNotFound"


def test_get_players_returns_minimal_identity_fields_and_all_pages():
    game_table = MagicMock()
    game_table.get_item.return_value = {"Item": {"gameId": "ABC123", "ownerUserId": "owner"}}
    player_table = MagicMock()
    player_table.query.side_effect = [
        {
            "Items": [{"playerId": 1, "username": " Ana ", "email": "ana@example.com"}],
            "LastEvaluatedKey": {"gameId": "ABC123", "playerId": 1},
        },
        {"Items": [{"playerId": 2, "instagramUsername": "@luis", "phone": "123"}]},
    ]

    with patch.object(resources, "games_table", game_table), patch.object(resources, "gp_table", player_table):
        result = game.lambda_handler(
            event("GET", "/v2/events/ABC123/participants", query={"gameId": "ABC123"}), None
        )

        assert result["statusCode"] == 200
        first = response_body(result)
        assert first["items"] == [{"playerId": 1, "username": "Ana"}]
        assert first["nextCursor"] and player_table.query.call_count == 1
        second = game.lambda_handler(event("GET", "/v2/events/ABC123/participants",
                                           query={"cursor": first["nextCursor"]}), None)
        assert response_body(second) == {"ok": True, "items": [{"playerId": 2, "username": "@luis"}],
                                         "nextCursor": None}
    assert "ProjectionExpression" in player_table.query.call_args_list[0].kwargs


@pytest.mark.parametrize(
    ("owner", "game_item", "expected_status"),
    [
        ("owner", None, 404),
        ("other", {"gameId": "ABC123", "ownerUserId": "owner"}, 403),
    ],
)
def test_get_players_requires_an_existing_owned_game(owner, game_item, expected_status):
    game_table = MagicMock()
    game_table.get_item.return_value = {"Item": game_item}
    player_table = MagicMock()

    with patch.object(resources, "games_table", game_table), patch.object(resources, "gp_table", player_table):
        result = game.lambda_handler(
            event("GET", "/v2/events/ABC123/participants", query={"gameId": "ABC123"}, owner=owner), None
        )

    assert result["statusCode"] == expected_status
    player_table.query.assert_not_called()


def test_delete_player_transaction_removes_raffle_result_and_updates_counts():
    game_item = {
        "gameId": "ABC123",
        "ownerUserId": "owner",
        "raffleWinners": [{"playerId": 7, "username": "Ana"}, {"playerId": 8, "username": "Luis"}],
    }
    game_table = MagicMock()
    game_table.get_item.return_value = {"Item": game_item}
    player_table = MagicMock()
    player_table.get_item.return_value = {
        "Item": {"gameId": "ABC123", "playerId": 7, "validated": True, "validationCode": 1234,
                 "type": {"T1MER": {"score": 5}}},
    }
    transaction_client = MagicMock()
    dynamodb = MagicMock()
    dynamodb.meta.client = transaction_client
    dynamodb.Table.return_value.get_item.return_value = {"Item": {"playersCount": 2, "validatedCount": 1}}

    with (
        patch.object(resources, "games_table", game_table),
        patch.object(resources, "gp_table", player_table),
        patch.object(resources, "dynamodb", dynamodb),
    ):
        result = game.lambda_handler(
            event("DELETE", "/v2/events/ABC123/participants", {"playerId": 7}), None
        )

    assert result["statusCode"] == 200
    transaction_client.transact_write_items.assert_called_once()
    actions = transaction_client.transact_write_items.call_args.kwargs["TransactItems"]
    update = actions[0]["Update"]
    assert "playersCount" not in update["UpdateExpression"]
    runtime = actions[2]["Update"]
    assert runtime["Key"] == {"gameId": "ABC123", "key": "RUNTIME"}
    assert runtime["ExpressionAttributeValues"][":playersCount"] == 1
    assert runtime["ExpressionAttributeValues"][":validatedCount"] == 0
    assert "lastPlayerId" not in runtime["UpdateExpression"]
    assert actions[3]["Delete"]["Key"] == {"gameId": "ABC123", "key": "CODE#1234"}
    assert actions[3]["Delete"]["ExpressionAttributeValues"][":removedPlayerId"] == 7
    assert "validated = :validated" in actions[1]["Delete"]["ConditionExpression"]
    assert update["ExpressionAttributeValues"][":winners"] == [{"playerId": 8, "username": "Luis"}]
    assert actions[1]["Delete"]["Key"] == {"gameId": "ABC123", "playerId": 7}
    wire = _sdk_transaction_payload(actions)
    assert wire[0]["Update"]["Key"] == {"gameId": {"S": "ABC123"}}
    assert wire[2]["Update"]["ExpressionAttributeValues"][":playersCount"] == {"N": "1"}
    assert wire[0]["Update"]["ExpressionAttributeValues"][":winners"] == {
        "L": [{"M": {"playerId": {"N": "8"}, "username": {"S": "Luis"}}}],
    }
    assert wire[1]["Delete"]["Key"] == {"gameId": {"S": "ABC123"}, "playerId": {"N": "7"}}


def _sdk_transaction_payload(actions):
    # A separate process bypasses conftest's SDK stubs; stop before any network call.
    script = """
import json
import sys
import boto3

class Captured(Exception):
    pass

def capture(model, params, **kwargs):
    print(json.dumps(json.loads(params["body"])["TransactItems"]))
    raise Captured()

resource = boto3.resource(
    "dynamodb", region_name="us-east-1",
    aws_access_key_id="test", aws_secret_access_key="test",
)
resource.meta.client.meta.events.register("before-call.dynamodb.TransactWriteItems", capture)
try:
    resource.meta.client.transact_write_items(TransactItems=json.load(sys.stdin))
except Captured:
    pass
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        input=json.dumps(actions), capture_output=True, text=True, check=True,
    )
    return json.loads(result.stdout)


def test_delete_player_also_removes_its_verified_email_mapping():
    game_table = MagicMock()
    game_table.get_item.return_value = {
        "Item": {"gameId": "ABC123", "ownerUserId": "owner", "raffleWinners": []}
    }
    player_table = MagicMock()
    player_table.get_item.return_value = {
        "Item": {"gameId": "ABC123", "playerId": 7, "email": "ana@example.com"},
    }
    identity_table = MagicMock()
    identity_table.get_item.return_value = {"Item": {"id": "identity-key", "playerId": 7}}
    dynamodb = MagicMock()
    runtime = MagicMock()
    runtime.get_item.return_value = {"Item": {"playersCount": 1, "validatedCount": 0}}
    dynamodb.Table.side_effect = {"verification": identity_table, "runtime": runtime}.__getitem__
    dynamodb.meta.client = MagicMock()

    with (
        patch.object(resources, "games_table", game_table),
        patch.object(resources, "gp_table", player_table),
        patch.object(resources, "dynamodb", dynamodb),
        patch.object(resources, "EMAIL_VERIFICATION_TABLE", "verification"),
        patch.object(roster.client_index, "delete_actions", return_value=[]),
        patch.object(roster, "identity_id", return_value="identity-key"),
    ):
        result = game.lambda_handler(
            event("DELETE", "/v2/events/ABC123/participants", {"playerId": 7}), None
        )

    assert result["statusCode"] == 200
    actions = dynamodb.meta.client.transact_write_items.call_args.kwargs["TransactItems"]
    assert actions[2]["Delete"]["TableName"] == "verification"
    assert actions[2]["Delete"]["Key"] == {"id": "identity-key"}
    assert actions[2]["Delete"]["ConditionExpression"] == "playerId = :removedPlayerId"
    wire = _sdk_transaction_payload(actions)
    assert wire[2]["Delete"]["Key"] == {"id": {"S": "identity-key"}}
    assert wire[2]["Delete"]["ExpressionAttributeValues"] == {":removedPlayerId": {"N": "7"}}


@pytest.mark.parametrize("player_id", [None, True, 0, -1, "1.5", "01"])
def test_delete_player_rejects_invalid_ids_without_writes(player_id):
    result = game.lambda_handler(
        event("DELETE", "/v2/events/ABC123/participants", {"playerId": player_id}), None
    )
    assert result["statusCode"] == 400


def test_delete_player_returns_not_found_without_transaction():
    game_table = MagicMock()
    game_table.get_item.return_value = {"Item": {"gameId": "ABC123", "ownerUserId": "owner"}}
    player_table = MagicMock()
    player_table.get_item.return_value = {}
    dynamodb = MagicMock()

    with (
        patch.object(resources, "games_table", game_table),
        patch.object(resources, "gp_table", player_table),
        patch.object(resources, "dynamodb", dynamodb),
    ):
        result = game.lambda_handler(
            event("DELETE", "/v2/events/ABC123/participants", {"playerId": 7}), None
        )

    assert result["statusCode"] == 404
    dynamodb.meta.client.transact_write_items.assert_not_called()


def test_delete_player_returns_conflict_when_transaction_conditions_change():
    game_table = MagicMock()
    game_table.get_item.return_value = {
        "Item": {"gameId": "ABC123", "ownerUserId": "owner", "raffleWinners": []}
    }
    player_table = MagicMock()
    player_table.get_item.return_value = {"Item": {"gameId": "ABC123", "playerId": 7}}
    dynamodb = MagicMock()
    dynamodb.Table.return_value.get_item.return_value = {"Item": {"playersCount": 1, "validatedCount": 0}}
    dynamodb.meta.client.transact_write_items.side_effect = FakeDynamoError(
        "TransactionCanceledException",
        reasons=[{"Code": "ConditionalCheckFailed"}, {"Code": "None"}],
    )

    with (
        patch.object(resources, "games_table", game_table),
        patch.object(resources, "gp_table", player_table),
        patch.object(resources, "dynamodb", dynamodb),
    ):
        result = game.lambda_handler(
            event("DELETE", "/v2/events/ABC123/participants", {"playerId": 7}), None
        )

    assert result["statusCode"] == 409


def test_last_player_id_does_not_reuse_deleted_high_water_mark():
    runtime, = event_runtime.migration_rows(
        {"gameId": "ABC123", "lastPlayerId": 11}, [{"gameId": "ABC123", "playerId": 4}],
    )
    assert runtime["lastPlayerId"] == 11


def test_migrated_counts_and_codes_use_the_current_roster_not_stale_reservations(monkeypatch):
    db = FakeDynamo()
    original = {"gameId": "ABC123", "playersCount": 7, "validatedCount": 3, "lastPlayerId": 2,
                "validationCodes": {"1111": True}, "lastValidatedAt": "then"}
    player = {"gameId": "ABC123", "playerId": 9, "validationCode": "0042", "validated": True}
    db.seed("players", player)
    for row in event_runtime.migration_rows(original, iter([player, {"gameId": "ABC123", "playerId": 3}])):
        db.seed("runtime", row)
    assert event_runtime.counts(db, "ABC123") == {"playerCount": 2, "validatedCount": 1}
    assert event_runtime.read(db, "ABC123")["lastPlayerId"] == 9
    assert event_runtime.read(db, "ABC123")["lastValidatedAt"] == "then"
    assert original["playersCount"] == 7
    players = db.Table("players")
    monkeypatch.setattr(players, "query", MagicMock(side_effect=AssertionError("partition query")))
    assert event_runtime.players_by_code(db, players, "ABC123", 42) == [player]
    assert event_runtime.players_by_code(db, players, "ABC123", 1111) == []
    assert event_runtime.players_by_code(db, players, "DEF456", 42) == []
    db.seed("players", {**player, "validationCode": 8888})
    assert event_runtime.players_by_code(db, players, "ABC123", 42) == []


def test_migration_rejects_duplicate_code_ownership():
    with pytest.raises(ValueError, match="duplicate validation code"):
        event_runtime.migration_rows({"gameId": "ABC123"}, [
            {"gameId": "ABC123", "playerId": 1, "validationCode": 1000},
            {"gameId": "ABC123", "playerId": 2, "validationCode": "1000"},
        ])
