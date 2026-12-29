from unittest.mock import MagicMock

import pytest

from stand_common import instagram, raffle_notifications as notices

_winner_award = notices._winner_award


@pytest.fixture
def delivery(monkeypatch):
    game = {
        "gameId": "TEST", "ownerUserId": "owner", "gameType": "EMPAREJA2",
        "raffleWinners": [{"playerId": 1}],
        "prizeNotification": {"instagram": True},
    }
    player = {
        "playerId": 1, "email": "winner@example.com", "verifiedAt": "2025-01-01",
        "verificationMethod": "email-code", "instagram": {"igsid": "123"},
    }
    award = {"prize": {"name": "Premio", "source": "stand"}, "state": "instagram_required"}
    row = {
        "gameId": "TEST", "id": "notice", "ownerUserId": "owner", "leaseOwner": "lease",
        "createdAt": "2026-12-29T12:00:00Z",
        "entries": [{"playerId": 1, "state": "pending"}], "cursor": 0, "stage": "pending",
    }
    dynamo = MagicMock()
    monkeypatch.setenv("GAMES_TABLE", "games")
    monkeypatch.setenv("GAMEPLAYER_TABLE", "players")
    dynamo.Table.side_effect = lambda name: MagicMock(**{
        "get_item.return_value": {"Item": game if name == "games" else player},
    })
    finish = MagicMock()
    stage = MagicMock()
    monkeypatch.setattr(notices, "_finish", finish)
    monkeypatch.setattr(notices, "_stage", stage)
    monkeypatch.setattr(notices, "_winner_award", lambda *_: award)
    monkeypatch.setattr(instagram, "dm_enabled", lambda _: True)
    monkeypatch.setattr(instagram, "raffle_message_window_open", lambda *_: True)
    send = MagicMock()
    monkeypatch.setattr(instagram, "send_message", send)
    monkeypatch.setenv("EMAIL_SENDER_ADDRESS", "sender@example.com")
    monkeypatch.setenv("REWARD_EMAIL_ENABLED", "true")
    ses = MagicMock()
    ses.send_raw_email.return_value = {"MessageId": "message"}
    monkeypatch.setattr(notices.boto3, "client", lambda *_args, **_kwargs: ses)
    return dynamo, row, game, player, award, finish, stage, send, ses


def test_instagram_sends_only_after_recording_attempt(delivery):
    dynamo, row, _, _, _, finish, stage, send, ses = delivery
    order = []
    stage.side_effect = lambda *_: order.append("stage")
    send.side_effect = lambda *_: order.append("send")
    notices.process(dynamo, row)
    assert order == ["stage", "send"]
    assert finish.call_args.args[-1] == "instagram_sent"
    ses.send_raw_email.assert_not_called()


def test_failed_attempt_checkpoint_prevents_sending(delivery):
    dynamo, row, _, _, _, _, stage, send, ses = delivery
    stage.side_effect = RuntimeError("lease lost")
    with pytest.raises(RuntimeError, match="lease lost"):
        notices.process(dynamo, row)
    send.assert_not_called()
    ses.send_raw_email.assert_not_called()


def test_no_notice_before_prize_exists(delivery, monkeypatch):
    dynamo, row, _, _, _, _, _, send, ses = delivery
    row["createdAt"] = notices._iso_now()
    defer = MagicMock()
    monkeypatch.setattr(notices, "_winner_award", lambda *_: None)
    monkeypatch.setattr(notices, "_defer", defer)
    notices.process(dynamo, row)
    defer.assert_called_once()
    send.assert_not_called()
    ses.send_raw_email.assert_not_called()


def test_uncertain_instagram_result_is_not_retried_or_emailed(delivery):
    dynamo, row, _, _, _, finish, _, send, ses = delivery
    send.side_effect = instagram.InstagramTransientError()
    notices.process(dynamo, row)
    assert finish.call_args.args[-1] == "uncertain"
    ses.send_raw_email.assert_not_called()


def test_interrupted_send_is_not_retried(delivery):
    dynamo, row, _, _, _, finish, _, send, ses = delivery
    row["stage"] = "sending_email"
    notices.process(dynamo, row)
    assert finish.call_args.args[-1] == "uncertain"
    send.assert_not_called()
    ses.send_raw_email.assert_not_called()


def test_rejected_instagram_uses_verified_email(delivery):
    dynamo, row, _, _, _, finish, stage, send, ses = delivery
    send.side_effect = instagram.InstagramError("Rejected")
    notices.process(dynamo, row)
    assert [call.args[-1] for call in stage.call_args_list] == [
        "sending_instagram", "email_fallback", "sending_email",
    ]
    assert finish.call_args.args[-1] == "email_sent"
    ses.send_raw_email.assert_called_once()


def test_closed_instagram_window_uses_verified_email(delivery, monkeypatch):
    dynamo, row, _, _, _, finish, _, send, ses = delivery
    monkeypatch.setattr(instagram, "raffle_message_window_open", lambda *_: False)
    notices.process(dynamo, row)
    assert finish.call_args.args[-1] == "email_sent"
    send.assert_not_called()
    ses.send_raw_email.assert_called_once()


def test_fallback_does_not_send_unverified_email(delivery):
    dynamo, row, _, player, _, finish, _, send, ses = delivery
    player.pop("verifiedAt")
    send.side_effect = instagram.InstagramError("Rejected")
    notices.process(dynamo, row)
    assert finish.call_args.args[-1] == "manual"
    ses.send_raw_email.assert_not_called()


def test_email_uncertain_response_requires_manual_reconciliation(delivery):
    dynamo, row, _, _, _, finish, _, send, ses = delivery
    send.side_effect = instagram.InstagramError("Rejected")
    ses.send_raw_email.return_value = {}
    notices.process(dynamo, row)
    assert finish.call_args.args[-1] == "uncertain"
    ses.send_raw_email.assert_called_once()


def test_deleted_winner_is_not_notified(delivery):
    dynamo, row, game, _, _, finish, _, send, ses = delivery
    game["raffleWinners"] = []
    notices.process(dynamo, row)
    assert finish.call_args.args[-1] == "manual"
    send.assert_not_called()
    ses.send_raw_email.assert_not_called()


def test_does_not_duplicate_existing_email_award(delivery):
    dynamo, row, game, _, award, finish, _, send, ses = delivery
    game["prizeNotification"] = {"play": False, "email": True}
    award["emailState"] = "accepted"
    notices.process(dynamo, row)
    assert finish.call_args.args[-1] == "email_sent"
    send.assert_not_called()
    ses.send_raw_email.assert_not_called()


def test_blocked_award_email_requires_manual_attention(delivery):
    dynamo, row, game, _, award, finish, _, send, ses = delivery
    game["prizeNotification"] = {"play": False, "email": True}
    award["emailState"] = "blocked"
    notices.process(dynamo, row)
    assert finish.call_args.args[-1] == "manual"
    send.assert_not_called()
    ses.send_raw_email.assert_not_called()


def test_grant_award_must_belong_to_this_draw_and_be_confirmed(delivery, monkeypatch):
    dynamo, row, game, player, award, *_ = delivery
    row["grantJobId"] = "grant-current"
    award.update(condition="raffle", grantJobId="grant-previous")
    monkeypatch.setattr(notices.rewards, "player_records", lambda *_: [award])
    assert _winner_award(dynamo, game, player, row) is None
    award["grantJobId"] = "grant-current"
    award["prize"]["source"] = "kivly"
    assert _winner_award(dynamo, game, player, row) is None
    award["prize"]["source"] = "stand"
    assert _winner_award(dynamo, game, player, row) is award


def test_award_records_the_grant_that_created_it():
    game = {"gameId": "TEST", "ownerUserId": "owner", "gameType": "STACK"}
    player = {"playerId": 1}
    rule = {"id": "rule", "condition": "raffle"}
    prize = {"id": "prize", "name": "Premio", "source": "stand"}
    award = notices.rewards.award_units(game, player, rule, prize, 1, "grant-current")[0]
    assert award["grantJobId"] == "grant-current"
