import importlib.util
import json
import sys
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path
from threading import Lock
from unittest.mock import MagicMock, patch

import pytest

from stand_common.games.ruleta import commands as roulette
from stand_common.utils import issue_player_token
from tests.test_public_web import assign_mod, public_mod, SECRET

from participant_api import overview, participants, player_api, reward_api

ROOT = Path(__file__).parent.parent
from stand_common.game_runtime import scoring as score

CONFIG = {"panels": [
    {"id": "a", "label": "A", "color": "#112233", "count": 2},
    {"id": "b", "label": "B", "color": "#445566", "count": 1},
]}
META = {
    "gameId": "ABC123", "gameType": "RULETA", "isActive": True,
    "ownerUserId": "owner", "type": {"RULETA": CONFIG},
    "participantFields": {"email": {"required": True}},
}
PLAYER = {
    "gameId": "ABC123", "playerId": 1, "username": "Player",
    "type": {"RULETA": {"raffleEligible": False}},
}


class ConditionalFailure(Exception):
    response = {"Error": {"Code": "ConditionalCheckFailedException"}}


class ResultTable:
    name = "stand-prod-players"

    def __init__(self, player=None):
        self.player = deepcopy(player or PLAYER)
        self.lock = Lock()
        self.writes = 0

    def update_item(self, **kwargs):
        assert "attribute_not_exists(#type.#game.#result)" in kwargs["ConditionExpression"]
        with self.lock:
            blob = self.player["type"]["RULETA"]
            if "result" in blob:
                raise ConditionalFailure()
            blob["result"] = deepcopy(kwargs["ExpressionAttributeValues"][":result"])
            self.writes += 1

    def get_item(self, **kwargs):
        assert kwargs["ConsistentRead"] is True
        with self.lock:
            return {"Item": deepcopy(self.player)}


class FakePrizeDynamo:
    """In-memory multi-table fixture for atomic RULETA prize-awarding tests."""

    def __init__(self, meta, players, shared_catalog, inventory_available=None):
        self.meta = deepcopy(meta)
        self.players = {p["playerId"]: deepcopy(p) for p in players}
        self.awards = {}
        self.users = {meta["ownerUserId"]: {"userId": meta["ownerUserId"], "sharedPrizeCatalog": deepcopy(shared_catalog)}}
        self.inventory_available = dict(inventory_available or {})
        self.inventory_assigned = {}
        self.tx_count = 0

    def Table(self, name):
        if "gameplayer" in name:
            return _FakePlayerTable(self)
        if "users" in name:
            return _FakeUsersTable(self)
        return _FakeGamesTable(self)


class _FakeGamesTable:
    def __init__(self, db):
        self.db = db

    def get_item(self, **kwargs):
        return {"Item": deepcopy(self.db.meta)}


class _FakeUsersTable:
    def __init__(self, db):
        self.db = db

    def get_item(self, **kwargs):
        return {"Item": deepcopy(self.db.users.get(kwargs["Key"]["userId"], {}))}


class _FakePlayerTable:
    name = "stand-prod-players"

    def __init__(self, db):
        self.db = db

    def get_item(self, **kwargs):
        pid = kwargs["Key"]["playerId"]
        item = self.db.players.get(pid)
        return {"Item": deepcopy(item)} if item else {}

    def update_item(self, **kwargs):
        pid = kwargs["Key"]["playerId"]
        player = self.db.players[pid]
        blob = player.setdefault("type", {}).setdefault("RULETA", {})
        if "result" in blob:
            raise ConditionalFailure()
        blob["result"] = deepcopy(kwargs["ExpressionAttributeValues"][":result"])


@pytest.mark.parametrize("index,label", [(0, "A"), (1, "A"), (2, "B")])
def test_server_selects_panel_by_weight_and_persists_snapshot(index, label, monkeypatch):
    table = ResultTable()
    def choose(limit):
        assert limit == 3
        return index
    monkeypatch.setattr(roulette.secrets, "randbelow", choose)
    result = roulette.spin(META, PLAYER, table)
    assert result["index"] == index
    assert result["panel"]["label"] == label
    assert result["configSnapshot"] == CONFIG
    assert result["spunAt"]
    assert table.player["type"]["RULETA"]["result"] == result
    assert table.player["type"]["RULETA"]["raffleEligible"] is False


def test_concurrent_spins_and_lost_response_retries_return_one_result(monkeypatch):
    table = ResultTable()
    monkeypatch.setattr(roulette, "ClientError", ConditionalFailure)
    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda _: roulette.spin(META, PLAYER, table), range(32)))
    assert table.writes == 1
    assert all(result == results[0] for result in results)
    invalid_meta = {**META, "type": {"RULETA": {"panels": []}}}
    assert roulette.spin(invalid_meta, table.player, table) == results[0]


def test_storage_errors_are_not_reported_as_a_successful_spin(monkeypatch):
    table = MagicMock()
    table.update_item.side_effect = ConditionalFailure()
    table.get_item.return_value = {}
    monkeypatch.setattr(roulette, "ClientError", ConditionalFailure)
    with pytest.raises(ConditionalFailure):
        roulette.spin(META, PLAYER, table)


def test_nonconditional_storage_error_is_propagated(monkeypatch):
    class StorageFailure(ConditionalFailure):
        response = {"Error": {"Code": "ProvisionedThroughputExceededException"}}
    table = MagicMock()
    table.update_item.side_effect = StorageFailure()
    monkeypatch.setattr(roulette, "ClientError", ConditionalFailure)
    with pytest.raises(StorageFailure):
        roulette.spin(META, PLAYER, table)
    table.get_item.assert_not_called()


def _install_prize_mocks(monkeypatch, db, *, fail_once_with=None):
    monkeypatch.setenv("GAMES_TABLE", "stand-prod-events")
    monkeypatch.setenv("USERS_TABLE", "stand-prod-users-table")
    monkeypatch.setenv("GAMEPLAYER_TABLE", "stand-prod-players")
    monkeypatch.setenv("AWARDS_TABLE", "stand-prod-stack-prizes-table")
    monkeypatch.setattr(roulette.prize_inventory, "enabled", lambda: False)
    monkeypatch.setattr(roulette.stack_prizes, "award_records", lambda _d, _gid: list(db.awards.values()))
    monkeypatch.setattr(roulette.stack_prizes, "enqueue", lambda *_args, **_kwargs: None)
    failed = {"done": False}

    def fake_transact(_dynamo, operations):
        if fail_once_with and not failed["done"]:
            failed["done"] = True
            raise roulette.stack_prizes.PrizeError(fail_once_with)
        db.tx_count += 1
        for op in operations:
            if "Put" in op:
                item = deepcopy(op["Put"]["Item"])
                db.awards[item["id"]] = item
            elif "Update" in op:
                upd = op["Update"]
                if "playerId" in upd["Key"]:
                    pid = upd["Key"]["playerId"]
                    player = db.players[pid]
                    blob = player.setdefault("type", {}).setdefault("RULETA", {})
                    if "result" in blob:
                        raise roulette.stack_prizes.PrizeError("StackPrizeConflict")
                    blob["result"] = deepcopy(upd["ExpressionAttributeValues"][":result"])
                elif "gameId" in upd["Key"]:
                    db.meta["rewardRevision"] = int(db.meta.get("rewardRevision", 0)) + 1

    monkeypatch.setattr(roulette.stack_prizes, "transact", fake_transact)


@pytest.mark.parametrize("channel", ["play", "email", "instagram"])
def test_prize_linked_spin_creates_award_atomically_and_excludes_exhausted_panels(monkeypatch, channel):
    notification = {"play": channel == "play", "email": channel == "email"}
    if channel == "instagram":
        notification["instagram"] = True
    prize_meta = {
        **META,
        "prizeNotification": notification,
        "type": {
            "RULETA": {
                "panels": [
                    {"id": "p1", "label": "Camiseta A", "color": "#DC2626", "count": 2, "sharedPrizeId": "prize-1"},
                    {"id": "p2", "label": "Camiseta B", "color": "#2563EB", "count": 2, "sharedPrizeId": "prize-1"},
                    {"id": "p3", "label": "Gracias", "color": "#111827", "count": 1},
                ],
                "prizeReservations": {"prize-1": 1},
            }
        },
    }
    p1 = deepcopy(PLAYER)
    p2 = {**deepcopy(PLAYER), "playerId": 2, "username": "Second"}
    db = FakePrizeDynamo(prize_meta, [p1, p2], [{"id": "prize-1", "name": "Camiseta"}])
    _install_prize_mocks(monkeypatch, db)
    player_table = _FakePlayerTable(db)

    # First player picks slot 0 -> panel p1 (linked to prize-1, reservation 1)
    monkeypatch.setattr(roulette.secrets, "randbelow", lambda limit: 0)
    res1 = roulette.spin(prize_meta, p1, player_table, dynamo=db)
    assert res1["panel"]["id"] == "p1"
    assert res1["index"] == 0
    assert "sharedPrizeId" not in res1["panel"]
    assert "prizeReservations" not in res1["configSnapshot"]
    assert len(db.awards) == 1
    award = next(iter(db.awards.values()))
    assert award["id"].startswith("award_")
    assert award["playerId"] == 1
    assert award["prize"]["sharedPrizeId"] == "prize-1"
    assert award["condition"] == "ruleta"
    assert award["deliveryChannels"] == notification
    assert award["state"] == ("instagram_required" if channel == "instagram" else "available")
    if channel == "email":
        assert award["emailState"] == "pending"

    # Second player spins: BOTH p1 and p2 share prize-1 (now exhausted -> 0 remaining),
    # so only text panel p3 (original visual index 4) is eligible!
    seen_limits = []
    def choose_second(limit):
        seen_limits.append(limit)
        return 0
    monkeypatch.setattr(roulette.secrets, "randbelow", choose_second)
    res2 = roulette.spin(prize_meta, p2, player_table, dynamo=db)
    assert seen_limits == [1]
    assert res2["panel"]["id"] == "p3"
    assert res2["index"] == 4  # p1(2) + p2(2) -> p3 starts at segment index 4
    assert "awardId" not in res2
    assert len(db.awards) == 1


def test_all_prizes_exhausted_returns_no_prizes_available_without_consuming_attempt(monkeypatch):
    all_prize_meta = {
        **META,
        "type": {
            "RULETA": {
                "panels": [
                    {"id": "p1", "label": "Camiseta", "color": "#DC2626", "count": 1, "sharedPrizeId": "prize-1"},
                ],
                "prizeReservations": {"prize-1": 0},
            }
        },
    }
    db = FakePrizeDynamo(all_prize_meta, [PLAYER], [{"id": "prize-1", "name": "Camiseta"}])
    _install_prize_mocks(monkeypatch, db)
    player_table = _FakePlayerTable(db)

    with pytest.raises(roulette.RuletaSpinError) as exc:
        roulette.spin(all_prize_meta, PLAYER, player_table, dynamo=db)
    assert exc.value.code == "NoPrizesAvailable"
    assert exc.value.status == 409
    assert "result" not in db.players[1]["type"]["RULETA"]
    assert len(db.awards) == 0


def test_contention_conflict_retries_and_succeeds(monkeypatch):
    prize_meta = {
        **META,
        "type": {
            "RULETA": {
                "panels": [
                    {"id": "p1", "label": "Camiseta", "color": "#DC2626", "count": 1, "sharedPrizeId": "prize-1"},
                ],
                "prizeReservations": {"prize-1": 2},
            }
        },
    }
    db = FakePrizeDynamo(prize_meta, [PLAYER], [{"id": "prize-1", "name": "Camiseta"}])
    _install_prize_mocks(monkeypatch, db, fail_once_with="StackPrizeConflict")
    player_table = _FakePlayerTable(db)
    monkeypatch.setattr(roulette.secrets, "randbelow", lambda _: 0)

    res = roulette.spin(prize_meta, PLAYER, player_table, dynamo=db)
    assert res["panel"]["id"] == "p1"
    assert db.tx_count == 1
    assert len(db.awards) == 1


def event(body):
    payload = deepcopy(body)
    token = payload.pop("playerToken", "") if isinstance(payload, dict) else ""
    game_id = payload["gameId"] if isinstance(payload, dict) else "ABC123"
    return {"rawPath": f"/v2/public/events/{game_id}/me/play/spin", "httpMethod": "POST",
            "headers": {"authorization": "Bearer " + token}, "body": json.dumps(payload)}


def spin_body(**extra):
    return {
        "gameId": "ABC123", "playerToken": issue_player_token("ABC123", 1, SECRET), **extra,
    }


def test_public_spin_and_recovery_expose_the_same_result_and_prize_outcome(monkeypatch):
    table = ResultTable()
    monkeypatch.setattr(participants, "get_game", lambda _: META)
    monkeypatch.setattr(participants, "get_player", lambda *_: deepcopy(table.player))
    monkeypatch.setattr(participants, "gp_table", table)
    response = public_mod.lambda_handler(event(spin_body()), None)
    assert response["statusCode"] == 200
    result = json.loads(response["body"])["result"]
    response = player_api._player_response(META, table.player, "ABC123", 1, "token")
    payload = json.loads(response["body"])
    assignment = payload["assignment"]
    assert assignment["gameType"] == "RULETA"
    assert assignment["result"] == result
    assert payload["prizeOutcome"] == "not_applicable"
    assert "email" not in assignment
    assert "phone" not in assignment


def test_public_player_prize_outcome_states(monkeypatch):
    prize_meta = {
        **META,
        "type": {
            "RULETA": {
                "panels": [
                    {"id": "p1", "label": "Camiseta", "color": "#DC2626", "count": 1, "sharedPrizeId": "prize-1"},
                    {"id": "p2", "label": "Nada", "color": "#111827", "count": 1},
                ],
                "prizeReservations": {"prize-1": 2},
            }
        },
    }
    monkeypatch.setattr(reward_api.stack_prizes, "player_records", lambda *_: [])
    # Before spin -> pending
    resp_pending = player_api._player_response(prize_meta, PLAYER, "ABC123", 1, "token")
    assert json.loads(resp_pending["body"])["prizeOutcome"] == "pending"

    # After spin without award -> lost
    spun_player = deepcopy(PLAYER)
    spun_player["type"]["RULETA"]["result"] = {"index": 1, "panel": {"id": "p2", "label": "Nada", "color": "#111827", "count": 1}, "spunAt": "2026-01-01T00:00:00Z", "configSnapshot": CONFIG}
    resp_lost = player_api._player_response(prize_meta, spun_player, "ABC123", 1, "token")
    assert json.loads(resp_lost["body"])["prizeOutcome"] == "lost"

    # After spin with verified award -> won + nativePrizes
    award_id = "award_" + "a" * 64
    award = {
        "gameId": "ABC123", "id": award_id, "playerId": 1, "condition": "ruleta",
        "state": "available", "prize": {"name": "Camiseta", "source": "stand", "sharedPrizeId": "prize-1"},
    }
    monkeypatch.setattr(reward_api.stack_prizes, "player_records", lambda *_: [award])
    resp_won = player_api._player_response(prize_meta, spun_player, "ABC123", 1, "token")
    won_body = json.loads(resp_won["body"])
    assert won_body["prizeOutcome"] == "won"
    assert len(won_body["nativePrizes"]) == 1
    assert won_body["nativePrizes"][0]["name"] == "Camiseta"
    assert won_body["nativePrizes"][0]["token"]


@pytest.mark.parametrize("body,meta,player,status,error", [
    ([], META, PLAYER, 400, "InvalidJson"),
    (spin_body(index=0), META, PLAYER, 400, "InvalidRuletaFields"),
    (spin_body(prize="A"), META, PLAYER, 400, "InvalidRuletaFields"),
    (spin_body(gameId="bad"), META, PLAYER, 400, "InvalidGameId"),
    (spin_body(playerToken="invalid"), META, PLAYER, 403, "InvalidPlayerToken"),
    (spin_body(playerToken=issue_player_token("XYZ123", 1, SECRET)), META, PLAYER, 403, "InvalidPlayerToken"),
    (spin_body(), None, PLAYER, 404, "GameNotFound"),
    (spin_body(), {**META, "isActive": False}, PLAYER, 403, "GameInactive"),
    (spin_body(), {**META, "gameType": "T1MER"}, PLAYER, 400, "UnsupportedAction"),
    (spin_body(), META, None, 404, "PlayerNotFound"),
    (spin_body(), {**META, "type": {"RULETA": {"panels": []}}}, PLAYER, 400, "InvalidRuletaConfig"),
])
def test_public_spin_rejects_invalid_requests_without_writes(body, meta, player, status, error, monkeypatch):
    table = MagicMock()
    monkeypatch.setattr(participants, "get_game", lambda _: meta)
    monkeypatch.setattr(participants, "get_player", lambda *_: player)
    monkeypatch.setattr(participants, "gp_table", table)
    response = public_mod.lambda_handler(event(body), None)
    assert response["statusCode"] == status
    assert json.loads(response["body"])["error"] == error
    table.update_item.assert_not_called()


def test_public_metadata_exposes_sanitized_ruleta_config_not_private_fields(monkeypatch):
    linked_meta = {
        **META,
        "ownerUserId": None,
        "type": {
            "RULETA": {
                "panels": [{"id": "a", "label": "A", "color": "#112233", "count": 2, "sharedPrizeId": "prize-1"}],
                "prizeReservations": {"prize-1": 5},
            }
        },
    }
    monkeypatch.setattr(participants, "get_game", lambda _: linked_meta)
    response = overview.get_game_info({"queryStringParameters": {"gameId": "ABC123"}})
    payload = json.loads(response["body"])
    assert payload["ruletaConfig"] == {"panels": [{"id": "a", "label": "A", "color": "#112233", "count": 2}]}
    assert "ownerUserId" not in payload
    assert "prizeReservations" not in payload["ruletaConfig"]


@pytest.mark.parametrize("owner,status", [("owner", 200), ("someone-else", 403), (None, 403)])
def test_operator_uses_same_result_and_requires_ownership(owner, status, monkeypatch):
    table = ResultTable()
    monkeypatch.setattr(score, "_get_game_meta", lambda _: META)
    monkeypatch.setattr(score, "gp_table", table)
    operator_event = {
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": owner}}}},
        "body": json.dumps({"gameId": "ABC123", "playerId": "1"}),
    }
    response = score.operator(operator_event)
    assert response["statusCode"] == status
    assert table.writes == (1 if status == 200 else 0)
    if status == 200:
        monkeypatch.setattr(participants, "get_game", lambda _: META)
        monkeypatch.setattr(participants, "get_player", lambda *_: deepcopy(table.player))
        monkeypatch.setattr(participants, "gp_table", table)
        replay = public_mod.lambda_handler(event(spin_body()), None)
        assert json.loads(replay["body"])["result"] == json.loads(response["body"])["result"]
        assert table.writes == 1


@pytest.mark.parametrize("extra,error", [
    ({"playerId": True}, "InvalidPlayerId"),
    ({"playerId": 1.5}, "InvalidPlayerId"),
    ({"playerId": -1}, "InvalidPlayerId"),
    ({"playerId": None}, "InvalidPlayerId"),
    ({"playerId": "not-a-number"}, "InvalidPlayerId"),
    ({"playerId": "1" * 5000}, "InvalidPlayerId"),
    ({"index": 0}, "InvalidRuletaFields"),
    ({"prize": "A"}, "InvalidRuletaFields"),
])
def test_operator_rejects_client_selected_results_and_invalid_ids(extra, error, monkeypatch):
    monkeypatch.setattr(score, "_get_game_meta", lambda _: META)
    table = MagicMock()
    monkeypatch.setattr(score, "gp_table", table)
    operator_event = {
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
        "body": json.dumps({"gameId": "ABC123", "playerId": 1, **extra}),
    }
    response = score.operator(operator_event)
    assert response["statusCode"] == 400
    assert json.loads(response["body"])["error"] == error
    table.get_item.assert_not_called()
    table.update_item.assert_not_called()


def test_web_assign_creates_ruleta_participant_with_verified_email(verified_web_assignment):
    meta = META
    with patch.object(assign_mod, "_get_game_meta", return_value=meta), \
         patch.object(assign_mod, "_find_verified_player", return_value=None), \
         patch.object(assign_mod, "_put_verified_player", return_value="created") as put:
        response = assign_mod._handle_web_assign({
            "source": "web", "game_id": "ABC123", "username": "Player", "email": "player@club.test",
            "phone": "+34612345678",
        })
    assert response["ok"] is True
    assert response["assignment"]["gameType"] == "RULETA"
    assert response["assignment"]["result"] is None
    assert put.call_args.args[2]["type"]["RULETA"]["raffleEligible"] is False


def test_ruleta_registration_requires_email_even_with_legacy_disabled_setting():
    meta = {**META, "participantFields": {"email": {"required": False}}}
    with patch.object(assign_mod, "_get_game_meta", return_value=meta), \
         patch.object(assign_mod, "_put_verified_player") as put:
        response = assign_mod._handle_web_assign({"game_id": "ABC123", "username": "Player"})
    assert response["reason"] == "missing_email"
    put.assert_not_called()


@pytest.mark.parametrize("meta,reason", [
    ({**META, "isActive": False}, "game_inactive"),
    (META, "player_limit_reached"),
])
def test_ruleta_registration_respects_game_and_capacity(meta, reason, verified_web_assignment):
    with patch.object(assign_mod, "_get_game_meta", return_value=meta), \
         patch.object(assign_mod, "_find_verified_player", return_value=None), \
         patch.object(assign_mod, "_put_verified_player", return_value="full"), \
         patch.object(assign_mod, "complete_registration") as put:
        response = assign_mod._handle_web_assign({
            "game_id": "ABC123", "username": "Player", "email": "player@club.test",
            "phone": "+34612345678",
        })
    assert response["reason"] == reason
    put.assert_not_called()
