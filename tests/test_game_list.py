"""The administrative list includes every page of the owner's events."""
from unittest.mock import MagicMock, patch
from decimal import Decimal

from tests.email_fake import FakeDynamo, FakeDynamoError
from tests.test_game_players import event, game, response_body

from operator_api import event_read, resources


def test_list_owned_games_reads_all_pages_and_sorts_them():
    table = MagicMock()
    table.query.side_effect = [
        {
            "Items": [{"gameId": "OLD", "gameName": "OLD", "gameType": "STACK",
                       "createdAt": "2026-01-01", "ownerUserId": "owner"}],
            "LastEvaluatedKey": {"gameId": "OLD", "ownerUserId": "owner"},
        },
        {"Items": [{"gameId": "NEW", "gameName": "NEW", "gameType": "T1MER",
                    "createdAt": "2026-02-01", "ownerUserId": "owner", "isActive": False}]},
    ]
    dynamo = FakeDynamo()
    dynamo.seed("runtime", {"gameId": "NEW", "key": "RUNTIME", "playersCount": Decimal(17), "validatedCount": 0})
    with patch.object(resources, "games_table", table), patch.object(resources, "dynamodb", dynamo):
        response = game.lambda_handler(event("GET", "/v2/events"), None)
        first = response_body(response)
        assert first["count"] == 1 and table.query.call_count == 1
        response = game.lambda_handler(event("GET", "/v2/events", query={"cursor": first["nextCursor"]}), None)
        second = response_body(response)
    assert second["nextCursor"] is None
    assert first["items"][0]["gameId"] == "OLD" and first["items"][0]["rewardState"] == "open"
    assert second["items"][0]["gameId"] == "NEW" and second["items"][0]["playerCount"] == 17
    assert second["items"][0]["isActive"] is False
    assert table.query.call_args_list[0].kwargs["IndexName"] == resources.GSI_OWNER
    assert "ExclusiveStartKey" not in table.query.call_args_list[0].kwargs
    assert table.query.call_args_list[1].kwargs["ExclusiveStartKey"] == {
        "gameId": "OLD", "ownerUserId": "owner",
    }


def test_type_filter_applies_to_later_pages_too():
    table = MagicMock()
    table.query.side_effect = [
        {"Items": [{"gameId": "A", "gameType": "STACK"}], "LastEvaluatedKey": {"gameId": "A"}},
        {"Items": [{"gameId": "B", "gameType": "T1MER"}]},
    ]
    with patch.object(resources, "games_table", table):
        response = game.lambda_handler(event("GET", "/v2/events", query={"gameType": "T1MER"}), None)
        first = response_body(response)
        assert first["items"] == [] and first["nextCursor"]
        response = game.lambda_handler(event("GET", "/v2/events", query={
            "gameType": "T1MER", "cursor": first["nextCursor"],
        }), None)
    assert response["statusCode"] == 200
    assert [row["gameId"] for row in response_body(response)["items"]] == ["B"]


def test_later_page_failure_is_an_error_not_a_partial_list():
    table = MagicMock()
    table.query.side_effect = [
        {"Items": [{"gameId": "A"}], "LastEvaluatedKey": {"gameId": "A"}},
        FakeDynamoError({"Error": {"Code": "InternalServerError"}}, "Query"),
    ]
    with patch.object(resources, "games_table", table), patch.object(event_read, "ClientError", FakeDynamoError):
        response = game.lambda_handler(event("GET", "/v2/events"), None)
        cursor = response_body(response)["nextCursor"]
        response = game.lambda_handler(event("GET", "/v2/events", query={"cursor": cursor}), None)
    assert response["statusCode"] == 500
    assert "items" not in response_body(response)


def test_list_requires_authenticated_owner():
    table = MagicMock()
    with patch.object(resources, "games_table", table):
        response = game.lambda_handler(event("GET", "/v2/events", owner=""), None)
    assert response["statusCode"] == 401
    table.query.assert_not_called()
