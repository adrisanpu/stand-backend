from copy import deepcopy
from unittest.mock import MagicMock

import pytest

from stand_common import instagram, raffle_async


@pytest.fixture
def draw(monkeypatch):
    monkeypatch.setenv("GAMES_TABLE", "games")
    monkeypatch.setenv("GAMEPLAYER_TABLE", "players")
    monkeypatch.setenv("REWARD_TASKS_TABLE", "tasks")
    monkeypatch.setenv("AWARDS_TABLE", "awards")
    game = {
        "gameId": "TEST", "gameType": "EMPAREJA2", "ownerUserId": "owner", "isActive": True,
        "instagram": {"enabled": True, "igAccountId": "123"},
        "prizeNotification": {"instagram": True},
        "raffleInstagramEnabledAt": "2026-12-29T10:00:00Z",
        "raffleDraw": {"id": "draw", "state": "running"},
    }
    player = {
        "playerId": 1, "username": "Ana", "type": {"EMPAREJA2": {}},
        "instagram": {"igAccountId": "123", "igsid": "10",
                      "firstVerifiedAt": "2026-12-28T10:00:00Z",
                      "followStatus": "following", "isFollowing": True},
    }
    row = {
        "gameId": "TEST", "id": "draw", "leaseOwner": "lease", "ownerUserId": "owner",
        "createdAt": "2026-12-29T11:00:00Z", "phase": "scan", "checked": 0, "eligible": 0,
        "reservoir": [], "requested": 1, "maxPlayerId": 1, "onlyValidated": False,
        "snapshot": raffle_async._snapshot(game),
        "instagramEntry": True, "followRequired": True,
    }
    games, players = MagicMock(), MagicMock()
    games.get_item.side_effect = lambda **_: {"Item": deepcopy(game)}
    players.get_item.side_effect = lambda **_: {"Item": deepcopy(player)}
    players.query.return_value = {"Items": [deepcopy(player)]}
    dynamo = MagicMock()
    dynamo.Table.side_effect = lambda name: {"games": games, "players": players}[name]
    monkeypatch.setattr(raffle_async, "_live_follow", lambda *_: True)
    checkpoint = MagicMock()
    failed = MagicMock()
    monkeypatch.setattr(raffle_async, "_checkpoint", checkpoint)
    monkeypatch.setattr(raffle_async, "_fail", failed)
    return dynamo, game, player, row, checkpoint, failed


def test_prior_follower_and_timely_enrollment_only(draw):
    _, game, player, row, *_ = draw
    assert raffle_async._enrolled_at_cutoff(game, player, row["createdAt"])
    player["instagram"].pop("firstVerifiedAt")
    player["raffleEnrollment"] = {"igAccountId": "123", "igsid": "10", "enrolledAt": "2026-12-29T10:59:59Z"}
    assert raffle_async._enrolled_at_cutoff(game, player, row["createdAt"])
    player["raffleEnrollment"]["enrolledAt"] = "2026-12-29T11:00:01Z"
    assert not raffle_async._enrolled_at_cutoff(game, player, row["createdAt"])
    player["raffleEnrollment"]["enrolledAt"] = "invalid"
    assert not raffle_async._enrolled_at_cutoff(game, player, row["createdAt"])


def test_scan_is_bounded_and_moves_to_final_recheck(draw):
    dynamo, _, _, row, checkpoint, failed = draw
    raffle_async.process(dynamo, row)
    changes = checkpoint.call_args.args[2]
    assert changes == {
        "checked": 1, "eligible": 1, "reservoir": [1],
        "phase": "recheck", "recheckCursor": 0, "verified": [],
    }
    failed.assert_not_called()
    assert dynamo.Table("players").query.call_args.kwargs["Limit"] == raffle_async.PAGE_SIZE


def test_non_instagram_registration_is_automatic_and_requires_no_meta(draw, monkeypatch):
    dynamo, game, player, row, checkpoint, failed = draw
    game["prizeNotification"] = {"play": True, "email": False}
    player.pop("instagram")
    row.update(snapshot=raffle_async._snapshot(game), instagramEntry=False, followRequired=False)
    monkeypatch.setattr(raffle_async, "_live_follow", lambda *_: pytest.fail("must not call Meta"))
    raffle_async.process(dynamo, row)
    assert checkpoint.call_args.args[2]["reservoir"] == [1]
    assert dynamo.Table("players").query.call_args.kwargs["Limit"] == 100
    failed.assert_not_called()
    condition = raffle_async._player_condition("TEST", raffle_async._player_snapshot(game, player, False))
    assert "#ig" not in condition["ConditionCheck"]["ExpressionAttributeNames"]
    assert "ExpressionAttributeValues" not in condition["ConditionCheck"]


def test_non_instagram_rollout_is_feature_gated(draw, monkeypatch):
    _, game, *_ = draw
    game["prizeNotification"] = {"play": True, "email": False}
    game.pop("raffleInstagramEnabledAt")
    monkeypatch.delenv("RAFFLE_ASYNC_ENABLED", raising=False)
    assert not raffle_async.enabled(game)
    monkeypatch.setenv("RAFFLE_ASYNC_ENABLED", "true")
    assert raffle_async.enabled(game)


def test_quiz_and_validation_filters_are_distinct(draw):
    _, game, player, *_ = draw
    player["validated"] = False
    player["type"]["EMPAREJA2"]["quizCompleted"] = True
    assert raffle_async._eligible_base(game, player, True, "quiz")
    assert not raffle_async._eligible_base(game, player, True, "validated")
    player["type"]["EMPAREJA2"]["quizCompleted"] = False
    player["validated"] = True
    assert not raffle_async._eligible_base(game, player, True, "quiz")
    assert raffle_async._eligible_base(game, player, True, "validated")


def test_automatic_entry_still_requires_configured_raffle_form(draw):
    _, game, player, *_ = draw
    game["formConfig"] = {"quizMoment": "raffle"}
    player["type"]["EMPAREJA2"].update(raffleEligible=True, quizCompleted=False)
    assert not raffle_async._eligible_base(game, player, False)
    player["type"]["EMPAREJA2"]["quizCompleted"] = True
    assert raffle_async._eligible_base(game, player, False)


def test_meta_failure_never_commits_partial_reservoir(draw, monkeypatch):
    dynamo, _, _, row, checkpoint, failed = draw
    monkeypatch.setattr(raffle_async, "_live_follow", MagicMock(side_effect=instagram.InstagramTransientError()))
    raffle_async.process(dynamo, row)
    checkpoint.assert_not_called()
    assert failed.call_args.args[-1] == "InstagramVerificationUnavailable"


def test_configuration_change_fails_without_selecting(draw):
    dynamo, game, _, row, checkpoint, failed = draw
    game["prizeCatalog"] = {"raffle": {"name": "Changed"}}
    raffle_async.process(dynamo, row)
    checkpoint.assert_not_called()
    assert failed.call_args.args[-1] == "RaffleConfigurationChanged"


def test_recheck_aborts_if_selected_player_changes_identity(draw, monkeypatch):
    dynamo, _, player, row, checkpoint, failed = draw
    row.update(phase="recheck", reservoir=[1], verified=[], recheckCursor=0)
    def switch_identity(*_):
        player["instagram"]["igsid"] = "11"
        return True
    monkeypatch.setattr(raffle_async, "_live_follow", switch_identity)
    raffle_async.process(dynamo, row)
    checkpoint.assert_not_called()
    assert failed.call_args.args[-1] == "RaffleCandidateChanged"


def test_finalization_commits_notice_and_winners_together(draw, monkeypatch):
    dynamo, game, player, row, _, _ = draw
    row.update(phase="recheck", reservoir=[1], verified=[raffle_async._player_snapshot(game, player)])
    transactions = []
    monkeypatch.setattr(raffle_async.rewards, "transact", lambda _, ops: transactions.append(ops))
    monkeypatch.setattr(raffle_async.rewards, "enqueue", lambda *_: True)
    raffle_async._finalize(dynamo, row, game)
    operations = transactions[0]
    assert len(operations) == 4
    event_update = operations[0]["Update"]
    assert event_update["ExpressionAttributeValues"][":winners"][0]["playerId"] == 1
    assert event_update["ExpressionAttributeValues"][":draw"]["state"] == "complete"
    assert operations[2]["Put"]["Item"]["kind"] == "raffle_notice"
    assert operations[3]["ConditionCheck"]["Key"]["playerId"] == 1


def test_attempt_grant_and_notice_are_in_same_transaction(draw, monkeypatch):
    dynamo, game, player, row, _, _ = draw
    game["gameType"] = "STACK"
    game["rewardProgram"] = {}
    player["type"] = {"STACK": {}}
    row["snapshot"] = raffle_async._snapshot(game)
    row["verified"] = [raffle_async._player_snapshot(game, player)]
    monkeypatch.setattr(raffle_async.rewards, "job", lambda *_: {
        "gameId": "TEST", "id": "grant", "kind": "grant", "winners": [{"playerId": 1}], "work": "grant",
    })
    transactions = []
    monkeypatch.setattr(raffle_async.rewards, "transact", lambda _, ops: transactions.append(ops))
    monkeypatch.setattr(raffle_async.rewards, "enqueue", lambda *_: True)
    raffle_async._finalize(dynamo, row, game)
    puts = [op["Put"]["Item"] for op in transactions[0] if "Put" in op]
    assert [put["kind"] for put in puts] == ["grant", "raffle_notice"]
    assert puts[1]["grantJobId"] == puts[0]["id"]
