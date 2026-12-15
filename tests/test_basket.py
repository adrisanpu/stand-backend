"""Offline BASKET v1 physics, request validation, and attempt lifecycle tests."""
import importlib.util
import sys
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import pytest

from stand_common import basket
from stand_common import game_lifecycle, stack_prizes
from tests.email_fake import FakeDynamoError
from tests.stack_prize_fake import Condition, PrizeDynamo

ROOT = Path(__file__).parent.parent
SCORE_DIR = ROOT / "src" / "stand_prod_game_score"
if str(SCORE_DIR) not in sys.path:
    sys.path.insert(0, str(SCORE_DIR))
spec = importlib.util.spec_from_file_location("basket_score", SCORE_DIR / "games" / "basket.py")
score_api = importlib.util.module_from_spec(spec)
spec.loader.exec_module(score_api)


def test_v1_known_reachable_shot_scores():
    assert basket.simulate_shot({"atMs": 0, "vx": 1600, "vy": 7800, "vz": -7700}) is True
    assert basket.replay(
        [{"atMs": 0, "vx": 1600, "vy": 7800, "vz": -7700}], basket.BASKET_CONFIG,
    )[0] == 1


def test_v1_config_is_immutable_and_requires_exact_stored_blob():
    assert basket.game_config({"type": {"BASKET": basket.BASKET_CONFIG}}) == basket.BASKET_CONFIG
    with pytest.raises(ValueError):
        basket.game_config({"type": {"BASKET": {**basket.BASKET_CONFIG, "durationMs": 31000}}})
    with pytest.raises(ValueError):
        basket.replay([], {**basket.BASKET_CONFIG, "flightMs": 2100})
    with pytest.raises(ValueError, match="InvalidBasketConfig"):
        basket.replay([], None)


@pytest.mark.parametrize("shot", [
    {"atMs": True, "vx": 0, "vy": 7800, "vz": -7700},
    {"atMs": 30000, "vx": 0, "vy": 7800, "vz": -7700},
    {"atMs": 0, "vx": 5001, "vy": 7800, "vz": -7700},
    {"atMs": 0, "vx": 0, "vy": 5999, "vz": -7700},
    {"atMs": 0, "vx": 0, "vy": 7800, "vz": -4999},
    {"atMs": 0, "vx": 0, "vy": float("nan"), "vz": -7700},
])
def test_invalid_shots_rejected(shot):
    with pytest.raises(ValueError):
        basket.replay([shot], basket.BASKET_CONFIG)


def test_shot_count_and_cadence_are_bounded():
    shot = {"atMs": 0, "vx": 0, "vy": 7800, "vz": -7700}
    with pytest.raises(ValueError, match="Cadence"):
        basket.validate_shots([shot, {**shot, "atMs": 2199}])
    assert basket.validate_shots([shot, {**shot, "atMs": 2200}]) == 30000
    assert basket.validate_shots([{"atMs": 29999, "vx": 0, "vy": 7800, "vz": -7700}]) == 31999
    with pytest.raises(ValueError):
        basket.validate_shots([shot] * 15)


class PlayerTable:
    def __init__(self):
        self.item = {"gameId": "ABC123", "playerId": 5, "username": "Ana", "type": {"BASKET": {}}}
        self.writes = 0

    def get_item(self, *, Key, ConsistentRead):
        assert ConsistentRead
        if Key["playerId"] != self.item["playerId"]:
            return {}
        return {"Item": deepcopy(self.item)}

    def update_item(self, **kwargs):
        self.writes += 1
        names = kwargs["ExpressionAttributeNames"]
        values = kwargs["ExpressionAttributeValues"]
        blob = self.item["type"]["BASKET"]
        if ":attempt" in values and ":score" not in values:
            blob["attempt"] = deepcopy(values[":attempt"])
        else:
            blob.update(attempt=deepcopy(values[":attempt"]), score=values[":score"],
                        scoreUpdatedAt=values[":now"])

    def query(self, **kwargs):
        return {"Items": [deepcopy(self.item)]}


def test_start_finish_and_retry_are_idempotent_after_submission_window():
    table = PlayerTable()
    start = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
    meta = {
        "gameId": "ABC123", "gameType": "BASKET", "isActive": True,
        "type": {"BASKET": basket.BASKET_CONFIG.copy()},
    }
    with patch.object(score_api, "_now", return_value=start):
        started = score_api.store_score("ABC123", table, {
            "gameId": "ABC123", "playerId": 5, "action": "start", "attemptId": "attempt_1",
        }, meta)
    assert started["status"] == "started"
    assert started["configSnapshot"] == basket.BASKET_CONFIG
    assert started["expiresAt"] == "2026-11-25T12:00:30Z"
    assert table.item["type"]["BASKET"]["attempt"]["status"] == "started"
    payload = {
        "gameId": "ABC123", "playerId": 5, "action": "finish",
        "attemptId": "attempt_1", "shots": [],
    }
    with patch.object(score_api, "_now", return_value=start + timedelta(seconds=29)):
        early = score_api.store_score("ABC123", table, payload, meta)
    assert early == {"ok": False, "error": "AttemptTooEarly"}
    with patch.object(score_api, "_now", return_value=start + timedelta(seconds=30)):
        result = score_api.store_score("ABC123", table, payload, meta)
    assert result["status"] == "finished"
    assert result["score"] == 0
    saved_writes = table.writes
    with patch.object(score_api, "_now", return_value=start + timedelta(seconds=200)):
        retried = score_api.store_score("ABC123", table, payload, meta)
    assert retried == result
    assert table.writes == saved_writes


def test_score_start_validates_game_config_and_finish_rejects_missing_snapshot():
    table = PlayerTable()
    start = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
    invalid_meta = {
        "gameId": "ABC123", "gameType": "BASKET",
        "type": {"BASKET": {**basket.BASKET_CONFIG, "durationMs": 31000}},
    }
    with patch.object(score_api, "_now", return_value=start):
        result = score_api.store_score("ABC123", table, {
            "gameId": "ABC123", "playerId": 5, "action": "start", "attemptId": "a1",
        }, invalid_meta)
    assert result == {"ok": False, "error": "InvalidBasketConfig"}
    assert "attempt" not in table.item["type"]["BASKET"]

    table.item["type"]["BASKET"] = {"attempt": {
        "attemptId": "a1", "status": "started", "startedAt": "2026-11-25T12:00:00Z",
        "configSnapshot": None,
    }}
    valid_meta = {"gameId": "ABC123", "gameType": "BASKET"}
    with patch.object(score_api, "_now", return_value=start + timedelta(seconds=30)):
        result = score_api.store_score("ABC123", table, {
            "gameId": "ABC123", "playerId": 5, "action": "finish",
            "attemptId": "a1", "shots": [],
        }, valid_meta)
    assert result == {"ok": False, "error": "InvalidBasketConfig"}


def _shared_prize_program(*, stock=3):
    prizes = [
        {"id": prize_id, "source": "stand", "name": f"{prize_id} prize",
         "imageKey": None, "limit": None, "stockTotal": stock}
        for prize_id in ("score-prize", "finish-prize", "final-prize")
    ]
    return {
        "version": 3, "deliveryChannel": "wallet", "storefrontUrl": "",
        "catalog": prizes,
        "rules": [
            {"id": "score-zero", "condition": "score", "scoreOperator": "=", "scoreValue": 0,
             "groups": [{"allocations": [{"prizeId": "score-prize", "quantity": 1}]}]},
            {"id": "finish-top", "condition": "top_finish", "topX": 1,
             "groups": [{"allocations": [{"prizeId": "finish-prize", "quantity": 1}]}]},
            {"id": "final-top", "condition": "top_final", "topX": 1,
             "groups": [{"allocations": [{"prizeId": "final-prize", "quantity": 1}]}]},
        ],
    }


def _shared_prize_rig(monkeypatch, *, stock=3):
    for key, value in {
        "GAMES_TABLE": "games", "GAMEPLAYER_TABLE": "players",
        "STACK_PRIZES_TABLE": "prizes",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("PRIZE_INVENTORY_TABLE", raising=False)
    rig = PrizeDynamo()
    program = _shared_prize_program(stock=stock)
    game = {
        "gameId": "ABC123", "ownerUserId": "owner", "gameType": "BASKET",
        "isActive": True, "stackPrizeState": "open",
        "stackPrizeProgram": program,
        "stackPrizeStock": stack_prizes.initial_stock(program),
        "type": {"BASKET": basket.BASKET_CONFIG.copy()},
    }
    player = {
        "gameId": "ABC123", "playerId": 1, "username": "Ana",
        "type": {"BASKET": {}},
    }
    rig.Table("games").put_item(Item=game)
    rig.Table("players").put_item(Item=player)
    monkeypatch.setattr(stack_prizes, "ClientError", FakeDynamoError)
    monkeypatch.setattr(stack_prizes, "BotoCoreError", FakeDynamoError)
    monkeypatch.setattr(stack_prizes, "Key", Condition)
    monkeypatch.setattr(score_api.boto3, "resource", lambda *_args, **_kwargs: rig)
    monkeypatch.setattr(stack_prizes, "enqueue", lambda *_args, **_kwargs: True)
    return rig


def _score_call(rig, *, at, action, attempt_id="basket_a1", shots=None):
    payload = {
        "gameId": "ABC123", "playerId": 1, "action": action, "attemptId": attempt_id,
    }
    if action == "finish":
        payload["shots"] = shots if shots is not None else []
    with patch.object(score_api, "_now", return_value=at):
        return score_api.store_score(
            "ABC123", rig.Table("players"), payload,
            rig.Table("games").get_item(Key={"gameId": "ABC123"})["Item"],
        )


def test_score_start_finish_grants_all_basket_rules_and_canje(monkeypatch):
    rig = _shared_prize_rig(monkeypatch)
    started_at = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
    started = _score_call(rig, at=started_at, action="start")
    assert started["status"] == "started"
    assert started["configSnapshot"] == basket.BASKET_CONFIG
    finished_at = started_at + timedelta(seconds=30)
    finished = _score_call(rig, at=finished_at, action="finish")
    assert finished["status"] == "finished" and finished["score"] == 0
    assert _score_call(rig, at=finished_at + timedelta(seconds=1), action="finish") == finished
    assert rig.Table("players").get_item(
        Key={"gameId": "ABC123", "playerId": 1},
    )["Item"]["type"]["BASKET"]["rankAtFinish"] == 1

    from tests.test_stack_prize_rules import delivery_module
    worker = delivery_module(monkeypatch, rig)
    tasks = [row for row in stack_prizes.records(rig, "ABC123") if row.get("kind") == "grant"]
    assert {row["condition"] for row in tasks} == {"finish"}
    for task in tasks:
        worker.grant(task)
        worker.grant(task)
    assert len([row for row in stack_prizes.records(rig, "ABC123")
                if row.get("id", "").startswith("award_")]) == 2
    assert rig.Table("games").get_item(Key={"gameId": "ABC123"})["Item"][
        "stackPrizeStock"]["score-prize"]["remaining"] == 2

    award = next(row for row in stack_prizes.records(rig, "ABC123")
                 if row.get("id", "").startswith("award_"))
    redeemed = stack_prizes.redeem(rig, "ABC123", 1, award["id"])
    assert redeemed["name"] == "score-prize prize"
    with pytest.raises(stack_prizes.PrizeError, match="AlreadyDelivered"):
        stack_prizes.redeem(rig, "ABC123", 1, award["id"])

    game = rig.Table("games").get_item(Key={"gameId": "ABC123"})["Item"]
    game_lifecycle.change_active(rig, game, False)
    lifecycle_task = next(row for row in stack_prizes.records(rig, "ABC123")
                          if row.get("kind") == "lifecycle")
    game_lifecycle.finish(rig, lifecycle_task)
    final_task = next(row for row in stack_prizes.records(rig, "ABC123")
                      if row.get("kind") == "grant" and row.get("condition") == "top_final")
    worker.grant(final_task)
    assert any(row.get("condition") == "top_final" and row.get("playerId") == 1
               for row in stack_prizes.records(rig, "ABC123")
               if row.get("id", "").startswith("award_"))


def test_missing_basket_stock_is_recorded_and_grant_retry_is_idempotent(monkeypatch):
    rig = _shared_prize_rig(monkeypatch, stock=0)
    started_at = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
    assert _score_call(rig, at=started_at, action="start")["status"] == "started"
    assert _score_call(
        rig, at=started_at + timedelta(seconds=30), action="finish",
    )["status"] == "finished"
    from tests.test_stack_prize_rules import delivery_module
    worker = delivery_module(monkeypatch, rig)
    task = next(row for row in stack_prizes.records(rig, "ABC123") if row.get("kind") == "grant")
    worker.grant(task)
    worker.grant(task)
    records = stack_prizes.records(rig, "ABC123")
    assert not [row for row in records if row.get("id", "").startswith("award_")]
    allocations = [row for row in records if row.get("kind") == "allocation"]
    assert allocations and all(row["state"] == "out_of_stock" for row in allocations)
    assert rig.Table("games").get_item(Key={"gameId": "ABC123"})["Item"][
        "stackPrizeStock"]["score-prize"]["remaining"] == 0


def test_basket_late_finish_is_valid_until_precise_deadline_then_close_expires_pending(monkeypatch):
    rig = _shared_prize_rig(monkeypatch)
    started_at = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
    assert _score_call(rig, at=started_at, action="start")["status"] == "started"
    game_lifecycle.change_active(
        rig, rig.Table("games").get_item(Key={"gameId": "ABC123"})["Item"], False,
    )
    task = next(row for row in stack_prizes.records(rig, "ABC123") if row.get("kind") == "lifecycle")

    finish_deadline = started_at + timedelta(seconds=150)
    finished = _score_call(rig, at=finish_deadline, action="finish")
    assert finished["status"] == "finished"
    close_deadline = started_at + timedelta(seconds=152)
    with patch.object(game_lifecycle.time, "time", return_value=close_deadline.timestamp()):
        game_lifecycle.finish(rig, task)
    saved = rig.Table("players").get_item(Key={"gameId": "ABC123", "playerId": 1})["Item"]
    assert saved["type"]["BASKET"]["attempt"]["status"] == "finished"

    expired_rig = _shared_prize_rig(monkeypatch)
    assert _score_call(expired_rig, at=started_at, action="start")["status"] == "started"
    game_lifecycle.change_active(
        expired_rig, expired_rig.Table("games").get_item(Key={"gameId": "ABC123"})["Item"], False,
    )
    expired_task = next(row for row in stack_prizes.records(expired_rig, "ABC123")
                        if row.get("kind") == "lifecycle")
    with patch.object(game_lifecycle.time, "time", return_value=close_deadline.timestamp()):
        game_lifecycle.finish(expired_rig, expired_task)
    expired = expired_rig.Table("players").get_item(
        Key={"gameId": "ABC123", "playerId": 1},
    )["Item"]["type"]["BASKET"]
    assert expired["attempt"]["status"] == "expired"
    assert "score" not in expired


def test_assignment_exposes_attempt_snapshot_and_derived_status():
    started = datetime(2026, 11, 25, 12, 0, tzinfo=timezone.utc)
    player = {
        "gameId": "ABC123", "playerId": 5, "username": "Ana",
        "type": {"BASKET": {"attempt": {
            "attemptId": "a1", "status": "started", "startedAt": "2026-11-25T12:00:00Z",
            "absoluteExpiresAt": "2026-11-25T12:02:32Z",
            "configVersion": "1", "configSnapshot": basket.BASKET_CONFIG,
        }}},
    }
    assignment = basket.public_assignment(player, now=started + timedelta(seconds=31))
    assert assignment["gameType"] == "BASKET"
    assert assignment["attempt"]["status"] == "started"
    assert assignment["attempt"]["configSnapshot"] == basket.BASKET_CONFIG
    assert assignment["attempt"]["expiresAt"] == "2026-11-25T12:00:30Z"
    expired = basket.public_assignment(player, now=started + timedelta(seconds=152))
    assert expired["attempt"]["status"] == "expired"


def test_shared_prize_program_guard_rejects_non_basket_sources_and_conditions():
    from stand_common import stack_prizes
    stand = {"version": 3, "catalog": [{"id": "p", "source": "stand"}], "rules": []}
    stack_prizes._validate_basket_program(stand)
    with pytest.raises(stack_prizes.PrizeError):
        stack_prizes._validate_basket_program({
            "version": 3, "catalog": [{"id": "p", "source": "kivly"}], "rules": [],
        })
    with pytest.raises(stack_prizes.PrizeError):
        stack_prizes._validate_basket_program({
            "version": 3, "catalog": [{"id": "p", "source": "stand"}],
            "rules": [{"condition": "raffle"}],
        })
