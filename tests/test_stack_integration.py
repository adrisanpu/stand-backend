from stand_common.games.stack import scoring as stack_scoring
from stand_common.game_runtime import enrollment, scoring, validation
"""STACK CRUD, web join and public-to-dispatcher contracts, entirely offline."""
import importlib.util
import io
import json
import sys
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from stand_common.games.stack.rules import DEFAULT_CONFIG, game_config, validate_config
from stand_common.utils import _json_sanitize, default_participant_fields, issue_player_token
from tests.test_public_web import assign_mod, public_mod, SECRET, _score_event
from tests.test_stack_score import AttemptTable, ConditionalFailure, HISTORY, ranked_player

from operator_api import event_read, event_update, events, resources
from participant_api import gameplay, overview, participants, player_api, registration_api

ROOT = Path(__file__).parent.parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


game = load("stack_crud", ROOT / "src" / "operator_api" / "lambda_function.py")
from stand_common.game_runtime import scoring as dispatcher
META = {
    "gameId": "ABCDEF", "gameType": "STACK", "gameName": "Stack event",
    "ownerUserId": "owner", "isActive": True, "type": {"STACK": deepcopy(DEFAULT_CONFIG)},
}


def operator_event(body, **query):
    return {
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
        "body": json.dumps(body),
        "queryStringParameters": query,
    }


@pytest.mark.parametrize("config", [
    {"initialSpeed": float("nan")}, {"initialSpeed": float("inf")},
    {"initialSpeed": True}, {"initialSpeed": "2"}, {"initialSpeed": None},
    {"initialSpeed": 0}, {"initialSpeed": 6}, {"speedIncrement": -0.01},
    {"maxSpeed": 11}, {"perfectTolerance": 0.26}, {"initialWidth": 0},
    {"initialDepth": 0}, {"layerHeight": 0}, {"movementRange": 3},
    {"version": 1}, {"version": "2"}, {"unknown": 1}, [],
    {"configVersion": "1"}, {"initialWidth": 3}, {"initialDepth": 2},
    {"layerHeight": 0.24}, {"movementRange": 4}, {"skin": "donut"}, {"skin": None}, {"skin": 1},
    {"scenario": "barcelona"}, {"scenario": None}, {"scenario": []},
])
def test_config_rejects_invalid_fields(config):
    with pytest.raises(ValueError):
        validate_config(config)


def test_config_skin_is_editable_and_legacy_configs_default_to_blocks():
    assert validate_config({"skin": "baklava"})["skin"] == "baklava"
    legacy = {key: value for key, value in DEFAULT_CONFIG.items() if key not in {"skin", "scenario"}}
    assert game_config({"type": {"STACK": legacy}})["skin"] == "blocks"
    assert validate_config({"initialSpeed": 3}, base=legacy)["skin"] == "blocks"


def test_legacy_background_follows_original_piece_until_explicitly_changed():
    legacy = {**DEFAULT_CONFIG, "skin": "pizza"}
    del legacy["scenario"]
    assert game_config({"type": {"STACK": legacy}})["scenario"] == "pizza"
    changed = validate_config({"skin": "baklava"}, base=legacy)
    assert changed["skin"] == "baklava" and changed["scenario"] == "pizza"
    assert validate_config({"scenario": "blocks"}, base=changed) == {**changed, "scenario": "blocks"}


def test_config_defaults_and_partial_merge_are_dynamodb_safe():
    assert validate_config() == DEFAULT_CONFIG
    config = validate_config({"initialSpeed": 3}, base=validate_config({"maxSpeed": 6}))
    assert config["initialSpeed"] == Decimal("3")
    assert config["maxSpeed"] == Decimal("6")
    assert config["perfectTolerance"] == Decimal("0.06")


def test_crud_create_stack_web_and_get_settings():
    table = MagicMock()
    with patch.object(resources, "games_table", table), \
         patch.object(resources, "get_user", return_value={}), \
         patch.object(resources, "is_user_pro", return_value=True), \
         patch.object(events, "_new_join_code", return_value="ABCDEF"), \
         patch.object(events, "_load_default_quiz_from_catalog", return_value=(None, None)):
        response = events.create(operator_event({"gameType": "STACK"}))
        assert response["statusCode"] == 201
        item = table.put_item.call_args.kwargs["Item"]
        assert item["type"]["STACK"] == DEFAULT_CONFIG
        assert item["joinChannel"] == "web"
        assert item["playMode"] == "mobile"
        assert item["participantFields"] == default_participant_fields("STACK")
        assert item["requiresValidation"] is False
        table.get_item.return_value = {"Item": item}
        for query in ({"gameId": "ABCDEF"}, {"gameName": "Stack event"}):
            table.query.return_value = {"Items": [item]}
            result = event_read.get(operator_event({}, **query))
            assert result["statusCode"] == 200
            assert json.loads(result["body"])["game"]["type"]["STACK"] == _json_sanitize(DEFAULT_CONFIG)
            assert "settings" not in json.loads(result["body"])


def test_create_custom_config_and_reject_invalid_without_writes():
    table = MagicMock()
    with patch.object(resources, "games_table", table), \
         patch.object(resources, "get_user", return_value={}), \
         patch.object(resources, "is_user_pro", return_value=True), \
         patch.object(events, "_new_join_code", return_value="ABCDEF"), \
         patch.object(events, "_load_default_quiz_from_catalog", return_value=(None, None)):
        result = events.create(operator_event({
            "gameType": "STACK", "settings": {"stack": {"initialSpeed": 3, "skin": "pizza", "scenario": "baklava"}},
        }))
        assert result["statusCode"] == 201
        stored = table.put_item.call_args.kwargs["Item"]["type"]["STACK"]
        assert stored["initialSpeed"] == 3
        assert (stored["skin"], stored["scenario"]) == ("pizza", "baklava")
        table.reset_mock()
        for invalid in ({"settings": {"stack": {"initialSpeed": 8}}}, {"playMode": "master"},
                        {"joinChannel": "email"}):
            result = events.create(operator_event({"gameType": "STACK", **invalid}))
            assert result["statusCode"] == 400
        table.put_item.assert_not_called()


def test_put_merges_valid_settings_using_existing_blob_helper():
    table = MagicMock()
    table.get_item.return_value = {"Item": META}
    with patch.object(resources, "games_table", table):
        result = event_update.update(operator_event({
            "gameId": "ABCDEF", "settings": {"stack": {"initialSpeed": 3}},
        }))
    assert result["statusCode"] == 200
    table.update_item.assert_called_once()
    write = table.update_item.call_args.kwargs
    assert write["ExpressionAttributeValues"][":config"] == {**DEFAULT_CONFIG, "initialSpeed": Decimal("3")}
    for guard in ("ownerUserId = :owner", "attribute_not_exists(archivedAt)", "attribute_not_exists(deletedAt)",
                  "isActive = :configActive", "attribute_not_exists(configRevision)", "#type.#game = :previous"):
        assert guard in write["ConditionExpression"]
    assert write["ExpressionAttributeValues"][":owner"] == "owner"
    assert write["ExpressionAttributeValues"][":configActive"] is True


@pytest.mark.parametrize("meta,updates,status", [
    (META, {"settings": {"stack": {"initialSpeed": float("nan")}}, "isActive": False}, 400),
    (META, {"settings": {"stack": []}}, 400),
    (META, {"playMode": "master"}, 400),
    (META, {"joinChannel": "instagram", "playMode": "master"}, 400),
    ({**META, "ownerUserId": "other"}, {"settings": {"stack": {"initialSpeed": 3}}}, 403),
    ({**META, "gameType": "T1MER"}, {"settings": {"stack": {"initialSpeed": 3}}}, 400),
])
def test_put_rejects_before_any_write(meta, updates, status):
    table = MagicMock()
    table.get_item.return_value = {"Item": meta}
    with patch.object(resources, "games_table", table):
        assert event_update.update(operator_event({"gameId": "ABCDEF", **updates}))["statusCode"] == status
    table.update_item.assert_not_called()


def test_web_join_creates_identity_but_no_attempt_and_dedup_recovers(verified_web_assignment):
    captured = {}

    def put(_table, _record, player, _max, _now):
        captured.update(deepcopy(player))
        return "created"

    with patch.object(assign_mod, "_get_game_meta", return_value=META), \
         patch.object(assign_mod, "_find_verified_player", return_value=None), \
         patch.object(assign_mod, "_put_verified_player", side_effect=put), \
         patch.object(assign_mod, "PLAYER_TOKEN_SECRET", SECRET):
        result = assign_mod._handle_web_assign({
            "game_id": "ABCDEF", "email": "ana@example.com", "source": "web",
            "username": "Ana", "phone": "+34 612345678",
        })
    assert result["ok"] is True
    assert result["assignment"] == {
        "gameType": "STACK", "playerId": 1, "displayName": "Ana", "attempt": None,
    }
    assert captured["type"]["STACK"]
    assert "attempt" not in captured["type"]["STACK"]
    assert "score" not in captured["type"]["STACK"]
    assert captured["type"]["STACK"]["raffleEligible"] is False
    captured["type"]["STACK"]["attempt"] = {
        "attemptId": "old-start", "status": "started", "startedAt": "2026-10-16T00:00:00Z",
        "configVersion": "1", "configSnapshot": deepcopy(DEFAULT_CONFIG),
    }
    with patch.object(assign_mod, "_get_game_meta", return_value=META), \
         patch.object(assign_mod, "_find_verified_player", return_value=captured), \
         patch.object(assign_mod, "_put_verified_player") as put_mock:
        recovered = assign_mod._handle_web_assign({
            "game_id": "ABCDEF", "email": "ana@example.com", "username": "Different registration name",
            "phone": "+34 612345678",
        })
    assert recovered["already_joined"] is True
    assert recovered["assignment"]["attempt"]["attemptId"] == "old-start"
    assert recovered["assignment"]["displayName"] == "Ana"
    put_mock.assert_not_called()


def test_public_join_forwards_stack_assignment():
    result = {"ok": True, "gameType": "STACK", "playerToken": "signed",
              "assignment": {"playerId": 7, "attempt": None}}
    with patch.object(participants, "get_game", return_value=META), \
         patch.object(registration_api, "verification_table"), \
         patch.object(registration_api, "confirm_code", return_value=({
             "registration": {"email": "ana@example.com", "username": "Ana"},
         }, "receipt")), \
         patch.object(enrollment, "assign_web", return_value=result):
        response = registration_api.join({"body": json.dumps({
            "gameId": "ABCDEF", "email": "ana@example.com", "consent": True,
        })})
    assert response["statusCode"] == 200
    assert json.loads(response["body"])["assignment"] == result["assignment"]


@patch.object(overview, "_client_appearance", return_value={})
def test_public_game_preview_returns_stack_config_without_writing(_branding):
    table = MagicMock()
    table.get_item.return_value = {"Item": META}
    gp = MagicMock()
    gp.query.return_value = {"Items": []}
    with patch.object(participants, "games_table", table), patch.object(participants, "gp_table", gp):
        response = overview.get_game_info({"queryStringParameters": {"gameId": "ABCDEF"}})
    result = json.loads(response["body"])
    assert result["stackConfig"] == _json_sanitize(DEFAULT_CONFIG)
    assert result["ranking"] == []
    assert result["stackStartSnapshot"] is True
    assert result["stackFinishSupported"] is True
    assert result["joinUrl"] == "/play/ABCDEF"
    table.update_item.assert_not_called()


@pytest.mark.parametrize("field", [field for field in DEFAULT_CONFIG if field not in {"skin", "scenario"}])
def test_missing_persisted_config_is_rejected_without_silent_defaults(field):
    incomplete = deepcopy(DEFAULT_CONFIG)
    incomplete.pop(field)
    meta = {**META, "type": {"STACK": incomplete}}
    with pytest.raises(ValueError):
        game_config(meta)
    with patch.object(participants, "get_game", return_value=meta):
        response = overview.get_game_info({"queryStringParameters": {"gameId": "ABCDEF"}})
    assert response["statusCode"] == 400
    assert json.loads(response["body"])["error"] == "InvalidStackConfig"


def test_public_score_dispatcher_and_recover_end_to_end_offline(monkeypatch, verified_web_assignment):
    table = AttemptTable()
    table.player.update(email="ana@example.com", username="Ana", phone="+34 612345678")
    monkeypatch.setattr(stack_scoring, "ClientError", ConditionalFailure)
    token = issue_player_token("ABCDEF", 7, SECRET)
    mock_games = MagicMock()
    mock_games.get_item.return_value = {"Item": META}

    with patch.object(participants, "games_table", mock_games), \
         patch.object(participants, "gp_table", table), \
         patch.object(dispatcher, "games_table", mock_games), \
         patch.object(dispatcher, "gp_table", table):
        body = {"gameId": "ABCDEF", "playerToken": token, "action": "start", "attemptId": "request-1"}
        response = public_mod.lambda_handler({
            "rawPath": "/v2/public/events/ABCDEF/me/attempts", "httpMethod": "POST",
            "headers": {"authorization": "Bearer " + token},
            "body": json.dumps({k: v for k, v in body.items() if k != "playerToken"}),
        }, None)
        assert response["statusCode"] == 200
        assert json.loads(response["body"]) == {
            "ok": True, "gameId": "ABCDEF", "playerId": 7, "attemptId": "request-1",
            "status": "started", "configVersion": "1",
            "startedAt": table.player["type"]["STACK"]["attempt"]["startedAt"],
            "configSnapshot": _json_sanitize(DEFAULT_CONFIG),
        }
        assert gameplay.score(_score_event(body)) == response
        assert gameplay.score(_score_event({**body, "attemptId": "request-2"}))["statusCode"] == 409
        assert gameplay.score(_score_event({**body, "action": "finish", "placements": []}))["statusCode"] == 400
        before = deepcopy(table.player)
        recovered = player_api.get_player_state({
            "queryStringParameters": {"gameId": "ABCDEF", "playerToken": token},
        })
        assert json.loads(recovered["body"])["assignment"]["attempt"]["status"] == "started"
        assert table.player == before
        assert table.writes == 1
        assert "score" not in table.player["type"]["STACK"]
        table.player["type"]["STACK"]["attempt"]["startedAt"] = "2026-01-01T00:00:00Z"
        finish_body = {**body, "action": "finish", "placements": HISTORY}
        completed = gameplay.score(_score_event(finish_body))
        assert completed["statusCode"] == 200
        result = json.loads(completed["body"])
        assert result["score"] == 1 and result["rank"] == 1 and result["status"] == "finished"
        assert gameplay.score(_score_event(finish_body)) == completed
        assert gameplay.score(_score_event(body)) == completed
        recovered = json.loads(player_api.get_player_state({
            "queryStringParameters": {"gameId": "ABCDEF", "playerToken": token},
        })["body"])["assignment"]
        assert recovered["score"] == 1 and recovered["rank"] == 1
        assert recovered["attempt"]["status"] == "finished"
        assert recovered["attempt"]["finishedAt"] == result["finishedAt"]
        with patch.object(assign_mod, "_get_game_meta", return_value=META), \
             patch.object(assign_mod, "_find_verified_player", return_value=table.player), \
             patch.object(assign_mod, "gp_table", table), \
             patch.object(assign_mod, "_put_verified_player") as put:
            rejoin = assign_mod._handle_web_assign({
                "game_id": "ABCDEF", "email": "ana@example.com", "username": "Ana", "phone": "+34 612345678",
            })
        assert rejoin["assignment"] == recovered
        put.assert_not_called()
        assert table.writes == 2


@pytest.mark.parametrize("change,meta,player,error,status", [
    ({"playerToken": "bad"}, META, {"playerId": 7}, "InvalidPlayerToken", 403),
    ({"playerToken": issue_player_token("OTHERX", 7, SECRET)}, META, {"playerId": 7}, "InvalidPlayerToken", 403),
    ({}, {**META, "isActive": False}, {"playerId": 7}, "GameInactive", 403),
    ({}, None, {"playerId": 7}, "GameNotFound", 404),
    ({}, META, None, "PlayerNotFound", 404),
    ({"score": 100}, META, {"playerId": 7}, "InvalidStackFields", 400),
    ({"playerId": 8}, META, {"playerId": 7}, "InvalidStackFields", 400),
])
def test_public_start_rejects_invalid_context_without_invoking(change, meta, player, error, status):
    token = issue_player_token("ABCDEF", 7, SECRET)
    with patch.object(participants, "get_game", return_value=meta), \
         patch.object(participants, "get_player", return_value=player), \
         patch.object(scoring, "submit") as invoke:
        result = gameplay.score(_score_event({
            "gameId": "ABCDEF", "playerToken": token, "action": "start", "attemptId": "request-1", **change,
        }))
    assert result["statusCode"] == status
    assert json.loads(result["body"])["error"] == error
    invoke.assert_not_called()


def test_t1mer_dispatcher_keeps_score_and_ranking_handlers():
    table = MagicMock()
    table.get_item.return_value = {"Item": {**META, "gameType": "T1MER"}}
    gp = MagicMock()
    payload = {"gameId": "ABCDEF", "playerId": 7, "timer": "10.050", "score": 50}
    with patch.object(dispatcher, "games_table", table), \
         patch.object(dispatcher, "gp_table", gp), \
         patch.object(dispatcher.t1mer, "store_score", return_value={"ok": True, "rank": 1}) as store, \
         patch.object(dispatcher.t1mer, "get_ranking", return_value={"ok": True, "results": []}) as ranking, \
         patch.object(stack_scoring, "store_score") as stack_store:
        result = dispatcher.operator(operator_event(payload))
        assert result["statusCode"] == 200
        assert store.call_args.kwargs["payload"] == payload
        result = dispatcher.ranking(operator_event({}, gameId="ABCDEF"))
        assert result["statusCode"] == 200
        assert ranking.call_args.kwargs["game_type_upper"] == "T1MER"
        stack_store.assert_not_called()


def test_stack_empty_ranking_queries_without_inventing_scores():
    table = MagicMock()
    table.get_item.return_value = {"Item": META}
    gp = MagicMock()
    gp.query.return_value = {"Items": []}
    with patch.object(dispatcher, "games_table", table), \
         patch.object(dispatcher, "gp_table", gp), \
         patch.object(dispatcher.t1mer, "get_ranking") as timer_ranking:
        event = operator_event({}, gameId="ABCDEF")
        event["requestContext"]["http"] = {"method": "GET"}
        response = dispatcher.ranking(event)
    assert response["statusCode"] == 200
    assert json.loads(response["body"]) == {"ok": True, "results": [], "provisional": True}
    gp.query.assert_called_once()
    gp.update_item.assert_not_called()
    timer_ranking.assert_not_called()


@patch.object(overview, "_client_appearance", return_value={})
def test_public_and_operator_ranking_share_order_and_schema(_branding):
    games = MagicMock()
    games.get_item.return_value = {"Item": META}
    gp = MagicMock()
    gp.query.return_value = {"Items": [
        ranked_player(2, 4), ranked_player(1, 9, username="winner"),
    ]}
    with patch.object(participants, "games_table", games), patch.object(participants, "gp_table", gp), \
         patch.object(dispatcher, "games_table", games), patch.object(dispatcher, "gp_table", gp):
        public = json.loads(overview.get_game_info({
            "queryStringParameters": {"gameId": "ABCDEF"},
        })["body"])
        operator = json.loads(dispatcher.ranking(operator_event({}, gameId="ABCDEF"))["body"])
    assert public["ranking"] == operator["results"]
    assert [entry["playerId"] for entry in operator["results"]] == [1, 2]


@pytest.mark.parametrize("extra", [{"score": 100}, {"playerId": 9}, {"timer": 1}, {"configSnapshot": {}}])
def test_public_finish_strict_envelope_does_not_invoke(extra):
    token = issue_player_token("ABCDEF", 7, SECRET)
    with patch.object(participants, "get_game", return_value=META), \
         patch.object(participants, "get_player", return_value={"playerId": 7}), \
         patch.object(scoring, "submit") as invoke:
        result = gameplay.score(_score_event({
            "gameId": "ABCDEF", "playerToken": token, "action": "finish",
            "attemptId": "request-1", "placements": HISTORY, **extra,
        }))
    assert result["statusCode"] == 400
    invoke.assert_not_called()
