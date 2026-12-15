"""Tests for T1MER verifiable prize outcome (won, lost, pending, not_applicable)."""
from copy import deepcopy
import importlib.util
from pathlib import Path
from unittest.mock import patch

from stand_common import game_lifecycle as lifecycle, stack_prizes as prizes
from tests.test_stack_prize_rules import rig, meta, PLAYER
from tests.test_game_players import response_body

_PUBLIC_PATH = Path(__file__).parent.parent / "src" / "stand_prod_game_fn_public" / "lambda_function.py"
_spec = importlib.util.spec_from_file_location("public_lambda_t1mer_outcome", _PUBLIC_PATH)
assert _spec and _spec.loader
pub = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(pub)


def _setup_t1mer(rig, prize_catalog=None, players=None):
    saved = meta(rig)
    saved["gameType"] = "T1MER"
    saved.pop("stackPrizeProgram", None)
    saved.pop("stackPrizeState", None)
    saved.pop("stackPrizeStock", None)
    if prize_catalog is not None:
        saved["prizeCatalog"] = prize_catalog
    else:
        saved.pop("prizeCatalog", None)
    rig.Table("games").put_item(Item=saved)

    for p in (players or []):
        rig.Table("players").put_item(Item=p)
    return saved


def _t1mer_player(pid, score_ms, timer_s, updated_at="2026-10-26T12:00:00Z"):
    item = deepcopy(PLAYER)
    item["playerId"] = pid
    item["username"] = f"player{pid}"
    item["type"] = {"T1MER": {"score": score_ms, "timer": timer_s, "scoreUpdatedAt": updated_at}}
    return item


def _call_get_player(rig, player_id, monkeypatch):
    from stand_common.utils import issue_player_token

    monkeypatch.setattr(pub, "dynamo_r", rig)
    monkeypatch.setattr(pub, "games_table", rig.Table("games"))
    monkeypatch.setattr(pub, "gp_table", rig.Table("players"))
    token = issue_player_token("ABC123", player_id, pub.PLAYER_TOKEN_SECRET)
    resp = pub.lambda_handler({
        "rawPath": "/v1/public/player",
        "requestContext": {"http": {"method": "POST"}},
        "body": f'{{"gameId": "ABC123", "playerToken": "{token}"}}',
    }, None)
    return resp["statusCode"], response_body(resp)


def test_t1mer_outcome_not_applicable_without_prizes(rig, monkeypatch):
    _setup_t1mer(rig, prize_catalog={}, players=[_t1mer_player(1, 50, 10.05)])
    status, body = _call_get_player(rig, 1, monkeypatch)
    assert status == 200
    assert body["prizeOutcome"] == "not_applicable"


def test_t1mer_outcome_pending_while_active_and_closing_then_won_or_lost(rig, monkeypatch):
    _setup_t1mer(
        rig,
        prize_catalog={"ranking": {"name": "Trofeo", "topX": 1, "limit": 5}},
        players=[_t1mer_player(1, 50, 10.05), _t1mer_player(2, 400, 10.4)],
    )
    # Active -> both pending
    _, b1 = _call_get_player(rig, 1, monkeypatch)
    _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b1["prizeOutcome"] == "pending"
    assert b2["prizeOutcome"] == "pending"

    # Closing (not settled yet) -> both pending
    closing = lifecycle.change_active(rig, meta(rig), False)
    assert closing["lifecycleState"] == "closing"
    _, b1 = _call_get_player(rig, 1, monkeypatch)
    _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b1["prizeOutcome"] == "pending"
    assert b2["prizeOutcome"] == "pending"

    # Settle cleanly -> #1 won, #2 lost
    task = next(r for r in prizes.records(rig, "ABC123") if r.get("kind") == "lifecycle" and r.get("work") == "pending")
    lifecycle.finish(rig, task)
    assert meta(rig)["lifecycleState"] == "inactive"
    assert meta(rig)["nativeSettledCycle"] == meta(rig)["closeCycle"]

    _, b1 = _call_get_player(rig, 1, monkeypatch)
    _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b1["prizeOutcome"] == "won"
    assert len(b1["nativePrizes"]) == 1
    assert b2["prizeOutcome"] == "lost"

    # Reopen -> #1 retains confirmed award ('won'), #2 returns to 'pending'
    lifecycle.change_active(rig, meta(rig), True)
    assert "nativeSettledCycle" not in meta(rig)
    _, b1 = _call_get_player(rig, 1, monkeypatch)
    _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b1["prizeOutcome"] == "won"
    assert b2["prizeOutcome"] == "pending"


def test_t1mer_outcome_stays_pending_if_archived_during_closing(rig, monkeypatch):
    _setup_t1mer(
        rig,
        prize_catalog={"ranking": {"name": "Trofeo", "topX": 1, "limit": 5}},
        players=[_t1mer_player(1, 50, 10.05), _t1mer_player(2, 400, 10.4)],
    )
    closing = lifecycle.change_active(rig, meta(rig), False)
    lifecycle.archive(rig, closing)
    assert "nativeSettledCycle" not in meta(rig)
    _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b2["prizeOutcome"] == "pending"


def test_t1mer_outcome_stays_pending_with_raffle_until_archived(rig, monkeypatch):
    _setup_t1mer(
        rig,
        prize_catalog={
            "ranking": {"name": "Trofeo", "topX": 1, "limit": 5},
            "raffle": {"name": "Sorteo", "limit": 1},
        },
        players=[_t1mer_player(1, 50, 10.05), _t1mer_player(2, 400, 10.4)],
    )
    lifecycle.change_active(rig, meta(rig), False)
    task = next(r for r in prizes.records(rig, "ABC123") if r.get("kind") == "lifecycle" and r.get("work") == "pending")
    lifecycle.finish(rig, task)
    _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b2["prizeOutcome"] == "pending"

    lifecycle.archive(rig, meta(rig))
    _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b2["prizeOutcome"] == "lost"


def test_t1mer_outcome_stays_pending_on_legacy_inactive_or_pending_error(rig, monkeypatch):
    saved = _setup_t1mer(
        rig,
        prize_catalog={"ranking": {"name": "Trofeo", "topX": 1, "limit": 5}},
        players=[_t1mer_player(2, 400, 10.4)],
    )
    saved["isActive"] = False
    saved.pop("lifecycleState", None)
    rig.Table("games").put_item(Item=saved)
    _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b2["prizeOutcome"] == "pending"

    # Even if settled, error in pending_calculations falls back safely to pending
    saved["lifecycleState"] = "inactive"
    saved["closeCycle"] = "c1"
    saved["nativeSettledCycle"] = "c1"
    rig.Table("games").put_item(Item=saved)
    with patch.object(lifecycle, "pending_calculations", side_effect=RuntimeError("boom")):
        _, b2 = _call_get_player(rig, 2, monkeypatch)
    assert b2["prizeOutcome"] == "pending"
