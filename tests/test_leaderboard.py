"""Ordering, bounded live reads and cycle-fenced publication."""
from decimal import Decimal
from unittest.mock import MagicMock

import pytest

from stand_common import leaderboard, rewards as stack_prizes
from tests.email_fake import FakeDynamoError
from tests.stack_prize_fake import PrizeDynamo


def timer(pid, score):
    return {"gameId": "ABC123", "playerId": pid, "type": {"T1MER": {"timer": 1, "score": score}}}


def test_index_order_preserves_precision_numeric_ties_and_absolute_time():
    players = [timer(10, 1), timer(1, Decimal("1.00000000000000000000000000001")),
               timer(2, Decimal("1.00")), timer(5, -1), timer(3, 0)]
    ordered = sorted(players, key=lambda p: leaderboard.index_fields("T1MER", p)["leaderboardKey"])
    assert [p["playerId"] for p in ordered] == [5, 3, 2, 10, 1]
    assert leaderboard.index_fields("T1MER", timer(1, None)) == {}
    attempt = {"status": "finished", "finishedAt": "2026-01-01T11:00:00+02:00"}
    earlier = leaderboard.score_values("CROSS", "ABC123", 10, 0, attempt=attempt)
    later = leaderboard.score_values("CROSS", "ABC123", 1, 0,
                                     attempt={**attempt, "finishedAt": "2026-01-01T09:00:00.000001Z"})
    assert earlier[":leaderboardKey"] < later[":leaderboardKey"]


def test_snapshot_hidden_until_publication_resumes_and_ignores_reopened_cycles(monkeypatch):
    dynamo = PrizeDynamo()
    monkeypatch.setenv("GAMES_TABLE", "games")
    monkeypatch.setenv("AWARDS_TABLE", "prizes")
    monkeypatch.setattr(leaderboard.boto3, "resource", lambda _: dynamo)
    monkeypatch.setattr(stack_prizes, "ClientError", FakeDynamoError)
    meta = {"gameId": "ABC123", "gameType": "T1MER", "isActive": False, "lifecycleState": "closing",
            "closeCycle": "first", "rewardRevision": 1}
    dynamo.Table("games").put_item(Item=meta)
    players = [timer(i, i) for i in range(1, 102)]
    gp = MagicMock()
    gp.query.return_value = {"Items": players[:10], "LastEvaluatedKey": {"playerId": 10}}
    transact = stack_prizes.transact

    def interrupt(db, operations):
        if operations[1]["Put"]["Item"]["key"] == "first":
            raise TimeoutError
        transact(db, operations)

    monkeypatch.setattr(stack_prizes, "transact", interrupt)
    with pytest.raises(TimeoutError):
        leaderboard.freeze(dynamo, meta, players)
    assert leaderboard.position("ABC123", "T1MER", gp, 101, meta=meta) == {"rank": None, "provisional": True}
    gp.query.assert_called_once()
    monkeypatch.setattr(stack_prizes, "transact", transact)
    rows = leaderboard.freeze(dynamo, meta, players)
    assert leaderboard.freeze(dynamo, meta, []) == rows
    assert leaderboard.position("ABC123", "T1MER", gp, 101, meta=meta) == {
        "rank": 101, "provisional": False, "closeCycle": "first",
    }
    gp.query.assert_called_once()
    reopened = {**meta, "isActive": True, "lifecycleState": "active"}
    dynamo.Table("games").put_item(Item=reopened)
    assert leaderboard.position("ABC123", "T1MER", gp, 101, meta=reopened)["provisional"]
    with pytest.raises(stack_prizes.PrizeError, match="StackPrizeConflict"):
        leaderboard.freeze(dynamo, {**meta, "closeCycle": "stale"}, players)
