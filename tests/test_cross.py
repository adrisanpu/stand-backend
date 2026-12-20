from stand_common.game_runtime import distance
"""CROSS API and transactional prize lifecycle, offline."""
import io
import json
from unittest.mock import MagicMock

import pytest

from stand_common.games.cross import rules as cross
from stand_common import game_forms, game_lifecycle, rewards as stack_prizes
from stand_common.utils import issue_player_token
from tests.test_public_web import SECRET, _score_event, assign_mod
from tests.test_stack_integration import ROOT, dispatcher, game, load, operator_event
from tests.test_stack_prize_rules import meta, player, process_grants, rig

from operator_api import event_update, events, resources
from participant_api import gameplay, outcomes, overview, participants, player_api

raffle = load("cross_raffle", ROOT / "src" / "draws_api" / "lambda_function.py")
CUSTOM = {"configVersion": "1", "character": "blue-cube", "scenario": "salamandra"}


def body(response, status=200):
    assert response["statusCode"] == status, response["body"]
    return json.loads(response["body"])


def test_create_update_and_read_configuration(monkeypatch):
    table = MagicMock()
    monkeypatch.setattr(resources, "games_table", table)
    monkeypatch.setattr(resources, "get_user", lambda _: {})
    monkeypatch.setattr(resources, "is_user_pro", lambda _: True)
    monkeypatch.setattr(events, "_new_join_code", lambda: "ABC123")
    monkeypatch.setattr(events, "_load_default_quiz_from_catalog", lambda *_: (None, None))
    body(events.create(operator_event({"gameType": "CROSS"})), 201)
    item = table.put_item.call_args.kwargs["Item"]
    assert item["type"]["CROSS"] == {"configVersion": "1", "character": "sudorin", "scenario": "barcelona"}
    assert not item["requiresValidation"]
    table.get_item.return_value = {"Item": item}

    def update(**write):
        if ":config" in write["ExpressionAttributeValues"]:
            assert write["ExpressionAttributeNames"]["#game"] == "CROSS"
            item["type"]["CROSS"] = write["ExpressionAttributeValues"][":config"]

    table.update_item.side_effect = update
    for patch in ({"character": "blue-cube"}, {"scenario": "salamandra"}):
        updated = body(event_update.update(operator_event({"gameId": "ABC123", "settings": {"cross": patch}})))
        assert updated["configuration"] == item["type"]["CROSS"]
    event = {**operator_event({}, gameId="ABC123"), "httpMethod": "GET", "rawPath": "/v2/events/ABC123/configuration"}
    saved = body(game.lambda_handler(event, None))
    assert saved["configuration"] == saved["game"]["type"]["CROSS"] == CUSTOM
    table.update_item.reset_mock()
    for invalid in (None, [], {"character": "car"}, {"scenario": []}, {"configVersion": 1}, {"speed": 2}):
        body(event_update.update(operator_event({"gameId": "ABC123", "settings": {"cross": invalid}})), 400)
    table.update_item.assert_not_called()


@pytest.mark.parametrize("character", cross.CHARACTERS)
@pytest.mark.parametrize("scenario", cross.SCENARIOS)
def test_independent_variants(character, scenario):
    config = {"configVersion": "1", "character": character, "scenario": scenario}
    assert cross.validate_config(config) == config


@pytest.fixture
def play(rig, monkeypatch):
    current = meta(rig)
    program = current["rewardProgram"]
    # Distinct prizes per rule: Stand does not grant the same prize twice.
    program["rules"].append({"id": "meters", "condition": "score", "scoreOperator": ">=", "scoreValue": 4})
    for rule in program["rules"][1:]:
        program["catalog"].append({**program["catalog"][0], "id": rule["id"], "name": rule["id"]})
        rule["groups"] = [{"allocations": [{"prizeId": rule["id"], "quantity": 1}]}]
    rig.Table("games").put_item(Item={**current, "gameType": "CROSS", "type": {"CROSS": CUSTOM}})
    rig.Table("players").put_item(Item={**player(rig), "type": {"CROSS": {}}, "validationCode": 4321})
    monkeypatch.setattr(distance.boto3, "resource", lambda _: rig)
    for module in (dispatcher, participants, raffle):
        monkeypatch.setattr(module, "games_table", rig.Table("games"))
        monkeypatch.setattr(module, "gp_table", rig.Table("players"))
        monkeypatch.setattr(module, "dynamo_r", rig)
    monkeypatch.setattr(overview, "_client_appearance", lambda _: {})

    token = issue_player_token("ABC123", 1, SECRET)

    def request(action="start", status=200, **fields):
        data = {"gameId": "ABC123", "playerToken": token}
        if action == "read":
            return body(player_api.get_player_state(_score_event(data)), status)
        return body(gameplay.score(_score_event({
            **data, "action": action, "attemptId": "jump", **fields,
        })), status)

    return request


def test_public_snapshot_single_attempt_rank_and_grants(play, rig, monkeypatch):
    query = operator_event({}, gameId="ABC123")
    preview = body(overview.get_game_info(query))
    assert preview["crossConfig"] == preview["type"]["CROSS"] == CUSTOM
    assert preview["crossStartSnapshot"] and preview["crossFinishSupported"]
    assert assign_mod._web_assignment("CROSS", player(rig))["validationCode"] == 4321
    assert play(status=400, character="sudorin")["error"] == "InvalidCrossFields"
    start = play()
    assert start["configSnapshot"] == CUSTOM
    rig.Table("games").put_item(Item={**meta(rig), "type": {"CROSS": cross.DEFAULT_CONFIG}})
    assert play() == start
    assert play(status=409, attemptId="new")["error"] == "AttemptAlreadyStarted"
    assignment = play("read")["assignment"]
    assert assignment["attempt"]["configSnapshot"] == CUSTOM and assignment["validationCode"] == 4321
    assert "prizeProgram" not in assignment["attempt"]
    for distance in (-1, True, 1.2, "4", 1_000_001):
        assert play("finish", 400, distance=distance, reason="collision")["error"] == "InvalidDistance"
    assert play("finish", 400, distance=4, reason="offroad")["error"] == "InvalidCrossFields"
    end = play("finish", distance=4, reason="lag")
    assert end["rank"] == 1 and end["score"] == 4
    assert play("finish", distance=4, reason="interrupted") == end
    assert play("finish", 409, distance=5, reason="lag")["error"] == "AttemptConflict"
    assert body(dispatcher.ranking(query))["results"] == body(overview.get_game_info(query))["ranking"]
    assert game_forms.finished(meta(rig), player(rig))
    assert len(stack_prizes.records(rig, "ABC123")) == 1
    assert play("read")["prizeOutcome"] == "pending"
    process_grants(rig, monkeypatch)
    result = play("read")
    assert result["assignment"]["attempt"]["finishReason"] == "lag"
    assert result["prizeOutcome"] == "won"
    assert {a["condition"] for a in result["rewardSummary"]["awards"]} == {"completed", "top_finish", "score"}


def test_racing_operations_recover_committed_result(play, rig, monkeypatch):
    # Interleave a competing write between the consistent read and the transaction.
    original = rig.transact_write_items

    def race(TransactItems):
        original(TransactItems)
        original(TransactItems)

    monkeypatch.setattr(rig, "transact_write_items", race)
    assert play()["status"] == "started"
    assert play("finish", distance=0, reason="collision")["score"] == 0
    assert len(stack_prizes.records(rig, "ABC123")) == 1


def test_different_start_id_loses_race(play, rig, monkeypatch):
    original = rig.transact_write_items

    def race(TransactItems):
        monkeypatch.setattr(rig, "transact_write_items", original)
        assert play(attemptId="winner")["status"] == "started"
        original(TransactItems)

    monkeypatch.setattr(rig, "transact_write_items", race)
    assert play(status=409)["error"] == "AttemptAlreadyStarted"
    assert play("read")["assignment"]["attempt"]["attemptId"] == "winner"


def test_closure_allows_reconciliation_but_not_restart(play, rig, monkeypatch):
    play()
    game_lifecycle.change_active(rig, meta(rig), False)
    task = next(r for r in stack_prizes.records(rig, "ABC123") if r["kind"] == "lifecycle")
    game_lifecycle.finish(rig, task)
    assert meta(rig)["rewardState"] == "closing"
    assert play(status=403)["error"] == "GameInactive"
    assert play("finish", distance=12, reason="interrupted")["score"] == 12
    game_lifecycle.finish(rig, task)
    process_grants(rig, monkeypatch)
    game_lifecycle.finish(rig, task)
    assert meta(rig)["rewardState"] == "closed"
    assert play("finish", 403, distance=12, reason="interrupted")["error"] == "GameInactive"
    assert any(a["condition"] == "top_final" for a in play("read")["rewardSummary"]["awards"])


def test_raffle_uses_cross_attempt_and_common_rule(play, rig, monkeypatch):
    event = {**operator_event({"gameId": "ABC123", "applicableOnlyValidated": True,
                               "numberOfWinners": 1}), "httpMethod": "POST"}
    play()
    assert not body(raffle.draw(event))["winners"]
    play("finish", distance=1, reason="collision")
    assert body(raffle.draw(event))["winners"] == ["Player"]
    process_grants(rig, monkeypatch)
    assert any(a["condition"] == "raffle" for a in play("read")["rewardSummary"]["awards"])


def test_only_confirmed_awards_win_and_unresolved_draw_stays_pending():
    game_meta = {"gameType": "CROSS", "rewardState": "closed",
                 "rewardProgram": {"rules": [{"condition": "raffle"}]}}

    def outcome(*awards):
        return outcomes.drive_prize_outcome(game_meta, {"awards": awards}, [], lambda: False)

    assert outcome() == "pending"
    game_meta["raffleWinners"] = [{"playerId": 2}]
    assert outcome() == "lost"
    for state in ("queued", "sending", "connection_required", "failed"):
        assert outcome({"id": "award_a", "source": "kivly", "state": state}) == "pending"
    assert outcome({"id": "award_a", "source": "kivly", "state": "confirmed"}) == "won"
    assert outcomes.drive_prize_outcome(game_meta, None, [
        {"id": "award_b", "source": "stand", "state": "delivered"},
    ], lambda: False) == "won"
