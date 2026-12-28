import json
from concurrent.futures import ThreadPoolExecutor
from threading import Event, Lock
from unittest.mock import MagicMock

import pytest

from operator_api import game_settings, resources
from participant_api import participants
from stand_common import http_api
from stand_common.game_runtime.contracts import Game
from stand_common.game_runtime.registry import GAMES
from stand_common.games.stack.rules import DEFAULT_CONFIG
from stand_common.utils import _resp, issue_player_token, issue_prize_token
from tests.email_fake import FakeDynamoError
from tests.test_game_players import event, game, response_body
from tests.test_public_web import public_mod


def test_registered_game_dispatch_and_owner_boundary(monkeypatch):
    item = {"gameId": "ABC123", "gameType": "EXTRA", "ownerUserId": "owner"}
    moderate = MagicMock(return_value=_resp(200, {"ok": True}))
    table = MagicMock()
    table.get_item.return_value = {"Item": item}
    monkeypatch.setattr(resources, "games_table", table)
    request = event("POST", "/v2/events/ABC123/play/next")
    assert game.lambda_handler(request, None)["statusCode"] == 400
    monkeypatch.setitem(GAMES, "EXTRA", Game("EXTRA", operator=("next",), moderate=moderate))
    assert game.lambda_handler(event("POST", request["rawPath"], owner="other"), None)["statusCode"] == 403
    assert game.lambda_handler(request, None)["statusCode"] == 200
    moderate.assert_called_once_with(item, "next", {"gameId": "ABC123"})


def test_configuration_competing_edits_commit_one_complete_patch(monkeypatch):
    table = MagicMock()
    table.get_item.return_value = {"Item": {
        "gameId": "ABC123", "ownerUserId": "owner", "gameType": "STACK", "isActive": True,
        "configRevision": 4, "type": {"STACK": DEFAULT_CONFIG},
    }}
    monkeypatch.setattr(resources, "games_table", table)
    monkeypatch.setattr(game_settings, "ClientError", FakeDynamoError)
    request = event("PATCH", "/v2/events/ABC123/configuration", {
        "showRaffleOnHome": True, "playMode": "mobile", "settings": {"stack": {"initialSpeed": 3}},
    })
    assert game.lambda_handler(request, None)["statusCode"] == 428
    request["headers"] = {"If-Match": "3"}
    assert game.lambda_handler(request, None)["statusCode"] == 412
    table.update_item.assert_not_called()
    request["headers"] = {"If-Match": "4"}
    table.update_item.side_effect = [{}, FakeDynamoError("ConditionalCheckFailedException")]
    assert response_body(game.lambda_handler(request, None))["configRevision"] == 5
    assert game.lambda_handler(request, None)["statusCode"] == 412
    write = table.update_item.call_args.kwargs
    assert "configRevision = :expected" in write["ConditionExpression"]
    assert all(field in write["UpdateExpression"] for field in ("#type", "playMode", "showRaffleOnHome"))


def test_scenario_configuration_route_checks_revision_then_rejects_direct_assets(monkeypatch):
    games, dynamo = MagicMock(), MagicMock()
    games.get_item.return_value = {"Item": {
        "gameId": "ABC123", "ownerUserId": "owner", "gameType": "T1MER", "isActive": True,
        "configRevision": 4,
    }}
    asset_id = "a" * 32
    monkeypatch.setattr(resources, "games_table", games)
    monkeypatch.setattr(resources, "dynamodb", dynamo)
    monkeypatch.setattr(resources, "CUSTOM_ASSETS_TABLE", "assets")
    request = event("PATCH", "/v2/events/ABC123/configuration", {"visualScenario": asset_id})
    assert game.lambda_handler(request, None)["statusCode"] == 428
    request["headers"] = {"If-Match": "4"}
    result = game.lambda_handler(request, None)
    assert result["statusCode"] == 400
    assert response_body(result)["error"] == "UnsupportedCustomVisuals"
    dynamo.Table.return_value.get_item.assert_not_called()
    games.update_item.assert_not_called()
    request = event("PATCH", "/v2/events/ABC123/configuration", {
        "empareja2ScenarioPackId": asset_id, "empareja2ElementsPackId": None,
    })
    request["headers"] = {"If-Match": "4"}
    result = game.lambda_handler(request, None)
    assert result["statusCode"] == 400
    assert response_body(result)["error"] == "InvalidCustomVisuals"
    games.update_item.assert_not_called()


def test_cursor_cannot_cross_owner_filter_or_resource():
    table = MagicMock()
    table.query.return_value = {"Items": [], "LastEvaluatedKey": {"gameId": "ABC123"}}
    scope = ["owner", "events", "active"]
    _, cursor = http_api.page(table, {}, {}, scope, "test")
    for other in (["other", *scope[1:]], ["owner", "players", "active"], [*scope[:2], "archived"]):
        with pytest.raises(http_api.RequestError, match="InvalidCursor"):
            http_api.page(table, {}, {"cursor": cursor}, other, "test")
    table.query.assert_called_once()


def test_duplicate_draw_during_execution_and_replay(monkeypatch):
    monkeypatch.setattr(http_api, "ClientError", FakeDynamoError)
    dynamo, row = MagicMock(), {}
    table = dynamo.Table.return_value
    started, release, lock = Event(), Event(), Lock()

    def insert(Item, **_):
        with lock:
            if row:
                raise FakeDynamoError("ConditionalCheckFailedException")
            row.update(Item)

    def draw():
        started.set()
        assert release.wait(5)
        return _resp(200, {"winners": [1]})

    table.put_item.side_effect = insert
    table.get_item.return_value = {"Item": row}
    table.update_item.side_effect = lambda **kw: row.update(response=kw["ExpressionAttributeValues"][":response"])
    request = event("POST", "/v2/events/ABC123/raffle", {"numberOfWinners": 1})
    request["headers"] = {"Idempotency-Key": "draw-1"}
    _, request = http_api.resource(request)
    with ThreadPoolExecutor(max_workers=1) as pool:
        result = pool.submit(http_api.once, dynamo, request, "draw", draw)
        try:
            assert started.wait(5)
            with pytest.raises(http_api.RequestError, match="OperationPending"):
                http_api.once(dynamo, request, "draw", draw)
        finally:
            release.set()
    assert http_api.once(dynamo, request, "draw", lambda: pytest.fail("repeated")) == result.result()
    request["body"]["numberOfWinners"] = 2
    with pytest.raises(http_api.RequestError, match="IdempotencyConflict"):
        http_api.once(dynamo, request, "draw", draw)


def test_award_requires_matching_session_event_and_capability(monkeypatch):
    secret = participants.PLAYER_TOKEN_SECRET
    aid = "award_" + "a" * 64
    token = issue_prize_token("ABC123", 1, "a", secret, award_id=aid)
    request = event("POST", f"/v2/public/events/ABC123/me/awards/{aid}/redeem", {"prizeToken": token})
    redeem = MagicMock(return_value=_resp(200, {"ok": True}))
    monkeypatch.setattr(public_mod.reward_api, "redeem", redeem)
    for gid, pid in (("ABC123", 2), ("XYZ123", 1), ("ABC123", 1)):
        request["headers"] = {"Authorization": "Bearer " + issue_player_token(gid, pid, secret)}
        expected = 200 if (gid, pid) == ("ABC123", 1) else 403
        assert public_mod.lambda_handler(request, None)["statusCode"] == expected
    request["body"] = json.dumps({"prizeToken": token, "playerToken": "wrong-channel"})
    assert public_mod.lambda_handler(request, None)["statusCode"] == 400
    redeem.assert_called_once()
