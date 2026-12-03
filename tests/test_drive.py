"""Offline DRIVE v1 config, distance validation, single-attempt lifecycle, ranking, and prize outcome tests."""
import importlib.util
import sys
from copy import deepcopy
from pathlib import Path
from unittest.mock import patch

import pytest

from stand_common import drive
from stand_common.stack import get_ranking as stack_ranking, response_status as stack_response_status

ROOT = Path(__file__).parent.parent
SCORE_DIR = ROOT / "src" / "stand_prod_game_score"
if str(SCORE_DIR) not in sys.path:
    sys.path.insert(0, str(SCORE_DIR))
spec = importlib.util.spec_from_file_location("drive_score", SCORE_DIR / "games" / "drive.py")
drive_score = importlib.util.module_from_spec(spec)
spec.loader.exec_module(drive_score)

PUBLIC_DIR = ROOT / "src" / "stand_prod_game_fn_public"
if str(PUBLIC_DIR) not in sys.path:
    sys.path.insert(0, str(PUBLIC_DIR))
pub_spec = importlib.util.spec_from_file_location("public_lambda_for_drive", PUBLIC_DIR / "lambda_function.py")
public_lambda = importlib.util.module_from_spec(pub_spec)
pub_spec.loader.exec_module(public_lambda)


def test_v1_config_is_immutable_and_validates_stored_blob():
    assert drive.game_config({"type": {"DRIVE": drive.DRIVE_CONFIG}}) == drive.DRIVE_CONFIG
    with pytest.raises(ValueError, match="Invalid DRIVE configuration"):
        drive.game_config({"type": {"DRIVE": {**drive.DRIVE_CONFIG, "maxSpeed": 999}}})


@pytest.mark.parametrize("bad_distance", [-1, True, False, 12.5, "100", None, drive.MAX_DISTANCE + 1])
def test_invalid_distance_rejected(bad_distance):
    with pytest.raises(ValueError):
        drive.validate_distance(bad_distance)


def test_valid_integer_distances_accepted():
    assert drive.validate_distance(0) == 0
    assert drive.validate_distance(1420) == 1420
    assert drive.validate_distance(drive.MAX_DISTANCE) == drive.MAX_DISTANCE


class FakeDrivePlayerTable:
    def __init__(self, players=None):
        self.items = {
            p["playerId"]: deepcopy(p)
            for p in (players or [
                {"gameId": "DRV123", "playerId": 7, "username": "Carla", "type": {"DRIVE": {}}},
            ])
        }
        self.writes = 0

    def get_item(self, *, Key, ConsistentRead=True):
        assert ConsistentRead
        item = self.items.get(int(Key["playerId"]))
        return {"Item": deepcopy(item)} if item else {}

    def update_item(self, **kwargs):
        self.writes += 1
        pid = int(kwargs["Key"]["playerId"])
        item = self.items[pid]
        values = kwargs["ExpressionAttributeValues"]
        blob = item.setdefault("type", {}).setdefault("DRIVE", {})
        if ":attempt" in values and ":score" not in values:
            blob["attempt"] = deepcopy(values[":attempt"])
        else:
            blob["attempt"] = deepcopy(values[":attempt"])
            blob["score"] = values[":score"]
            blob["scoreUpdatedAt"] = values[":updated"]

    def query(self, **kwargs):
        return {"Items": [deepcopy(item) for item in self.items.values()]}


def test_atomic_start_idempotent_finish_and_single_attempt_conflict():
    table = FakeDrivePlayerTable()
    meta = {
        "gameId": "DRV123",
        "gameType": "DRIVE",
        "isActive": True,
        "type": {"DRIVE": dict(drive.DRIVE_CONFIG)},
    }

    with patch.object(drive_score, "stack_prizes") as mock_prizes:
        mock_prizes.start.return_value = None
        mock_prizes.finish.return_value = None

        # Start attempt
        res_start = drive_score.handle_score(
            meta,
            {"gameId": "DRV123", "playerId": 7, "action": "start", "attemptId": "attempt-1"},
            table,
        )
        assert res_start["ok"] is True
        assert res_start["status"] == "started"
        assert res_start["attemptId"] == "attempt-1"

        # Idempotent retry of same start attemptId succeeds without second write
        writes_before = table.writes
        res_start_again = drive_score.handle_score(
            meta,
            {"gameId": "DRV123", "playerId": 7, "action": "start", "attemptId": "attempt-1"},
            table,
        )
        assert res_start_again["ok"] is True
        assert table.writes == writes_before

        # Starting a DIFFERENT attemptId is rejected (strict 1 attempt)
        res_second = drive_score.handle_score(
            meta,
            {"gameId": "DRV123", "playerId": 7, "action": "start", "attemptId": "attempt-2"},
            table,
        )
        assert res_second["ok"] is False
        assert res_second["error"] == "AttemptAlreadyStarted"
        assert stack_response_status(res_second) == 409

        # Finish with invalid distance is rejected
        res_bad = drive_score.handle_score(
            meta,
            {"gameId": "DRV123", "playerId": 7, "action": "finish", "attemptId": "attempt-1", "distance": -5},
            table,
        )
        assert res_bad["ok"] is False
        assert res_bad["error"] == "InvalidDistance"
        assert stack_response_status(res_bad) == 400

        # Valid finish stores integer meters and returns rank
        res_finish = drive_score.handle_score(
            meta,
            {
                "gameId": "DRV123",
                "playerId": 7,
                "action": "finish",
                "attemptId": "attempt-1",
                "distance": 845,
                "reason": "collision",
            },
            table,
        )
        assert res_finish["ok"] is True
        assert res_finish["score"] == 845
        assert res_finish["rank"] == 1

        # Idempotent retry of finish with same distance returns confirmed score without mutating
        writes_after_finish = table.writes
        res_finish_retry = drive_score.handle_score(
            meta,
            {
                "gameId": "DRV123",
                "playerId": 7,
                "action": "finish",
                "attemptId": "attempt-1",
                "distance": 845,
                "reason": "collision",
            },
            table,
        )
        assert res_finish_retry["ok"] is True
        assert res_finish_retry["score"] == 845
        assert table.writes == writes_after_finish

        # Retry of finish with a DIFFERENT distance is rejected as AttemptConflict
        res_finish_tamper = drive_score.handle_score(
            meta,
            {
                "gameId": "DRV123",
                "playerId": 7,
                "action": "finish",
                "attemptId": "attempt-1",
                "distance": 9999,
            },
            table,
        )
        assert res_finish_tamper["ok"] is False
        assert res_finish_tamper["error"] == "AttemptConflict"
        assert stack_response_status(res_finish_tamper) == 409


def test_drive_ranking_uses_score_desc_then_finished_at_then_player_id():
    table = FakeDrivePlayerTable([
        {
            "gameId": "DRV123",
            "playerId": 10,
            "username": "LaterTie",
            "type": {"DRIVE": {"score": 500, "attempt": {"status": "finished", "finishedAt": "2026-07-01T10:05:00Z"}}},
        },
        {
            "gameId": "DRV123",
            "playerId": 3,
            "username": "TopDriver",
            "type": {"DRIVE": {"score": 920, "attempt": {"status": "finished", "finishedAt": "2026-07-01T10:10:00Z"}}},
        },
        {
            "gameId": "DRV123",
            "playerId": 2,
            "username": "EarlierTie",
            "type": {"DRIVE": {"score": 500, "attempt": {"status": "finished", "finishedAt": "2026-07-01T10:01:00Z"}}},
        },
    ])
    ranking = stack_ranking("DRV123", table, 10, game_type="DRIVE")["results"]
    assert [r["username"] for r in ranking] == ["TopDriver", "EarlierTie", "LaterTie"]
    assert [r["rank"] for r in ranking] == [1, 2, 3]
    assert [r["score"] for r in ranking] == [920, 500, 500]


def test_drive_prize_outcome_is_strictly_verifiable():
    # 1) Won when stackPrizes has confirmed awards
    assert public_lambda._drive_prize_outcome(
        {"stackPrizeProgram": {"rules": [{"kind": "score"}]}},
        {"awards": [{"id": "award_1"}], "pending": False},
        [],
        lambda: False,
    ) == "won"

    # 2) Not applicable when no rules configured
    assert public_lambda._drive_prize_outcome(
        {"stackPrizeProgram": {"rules": []}},
        {"awards": [], "pending": False},
        [],
        lambda: False,
    ) == "not_applicable"

    # 3) Pending while game is open even with no awards yet
    assert public_lambda._drive_prize_outcome(
        {"stackPrizeProgram": {"rules": [{"kind": "top_final"}]}, "stackPrizeState": "open"},
        {"awards": [], "pending": False},
        [],
        lambda: False,
    ) == "pending"

    # 4) Lost only once closed and no pending calculations
    assert public_lambda._drive_prize_outcome(
        {"stackPrizeProgram": {"rules": [{"kind": "top_final"}]}, "stackPrizeState": "closed"},
        {"awards": [], "pending": False},
        [],
        lambda: False,
    ) == "lost"

    # 5) Still pending if closed with unresolved raffle
    assert public_lambda._drive_prize_outcome(
        {"stackPrizeProgram": {"rules": [{"kind": "raffle"}]}, "stackPrizeState": "closed"},
        {"awards": [], "pending": False},
        [],
        lambda: False,
    ) == "pending"
