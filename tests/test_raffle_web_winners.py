"""Tests for Web-only raffle winner selection in draws_api."""
import importlib.util
import json
import pytest
from pathlib import Path
from stand_common import instagram

_LAMBDA_PATH = (
    Path(__file__).parent.parent
    / "src"
    / "draws_api"
    / "lambda_function.py"
)

spec = importlib.util.spec_from_file_location("raffle_lambda", _LAMBDA_PATH)
raffle = importlib.util.module_from_spec(spec)
spec.loader.exec_module(raffle)


def _run(monkeypatch, players, only_validated=False):
    saved = []
    marked = []
    monkeypatch.setattr(
        raffle, "_get_game", lambda _gid: {"gameId": "G1", "gameType": "T1MER", "isActive": True},
    )
    monkeypatch.setattr(raffle, "_query_all_players", lambda _gid: players)
    monkeypatch.setattr(raffle, "_save_raffle_winners_to_game", lambda *a, **k: saved.append(a))
    monkeypatch.setattr(raffle, "_mark_winner", lambda *a, **k: marked.append(a))
    resp = raffle.draw(
        {"gameId": "G1", "numberOfWinners": 1, "applicableOnlyValidated": only_validated},
    )
    return json.loads(resp["body"]), saved, marked


def test_web_players_without_instagram_can_win(monkeypatch):
    monkeypatch.setattr(raffle.random, "randrange", lambda _a, _b: 0)
    players = [{"playerId": 1, "username": "Ana", "type": {"T1MER": {"raffleEligible": True}}}]

    body, saved, marked = _run(monkeypatch, players)

    assert body["ok"] is True
    assert body["winners"] == ["Ana"]
    assert "notifiedPlayers" not in body
    assert "raffleRequiredFollows" not in body
    assert saved[0][1][0]["username"] == "Ana"
    assert marked[0][1] == 1


def test_winner_ignores_legacy_instagram_identity(monkeypatch):
    monkeypatch.setattr(raffle.random, "randrange", lambda _a, _b: 0)
    players = [{"playerId": 4, "instagramUsername": "@legacy", "instagramPSID": "psid4"}]

    body, _, _ = _run(monkeypatch, players)

    assert body["winners"] == ["Jugador 4"]


def test_ineligible_players_are_skipped(monkeypatch):
    players = [
        {"playerId": 1, "username": "Ana", "type": {"T1MER": {"raffleEligible": False}}},
        {"playerId": 2, "username": "Bea", "validated": False},
    ]

    body, saved, _ = _run(monkeypatch, players, only_validated=True)

    assert body["winners"] == []
    assert saved == []


def test_save_winners_persists_web_identity_only(monkeypatch):
    monkeypatch.setenv("GAMES_TABLE", "games")
    calls = []

    class FakeTable:
        def get_item(self, Key):
            return {"Item": {"gameId": "G1", "raffleWinners": []}}

        def update_item(self, **kwargs):
            calls.append(kwargs)

    monkeypatch.setattr(raffle, "games_table", FakeTable())
    monkeypatch.setattr(raffle.stack_prizes, "transact", lambda _, operations: calls.append(operations[0]["Update"]))
    raffle._save_raffle_winners_to_game(
        "G1", [{"playerId": 3, "username": "Eva", "validationCode": 1234}], False, "2026-01-01T00:00:00Z",
    )

    row = calls[0]["ExpressionAttributeValues"][":w"][0]
    assert row == {"playerId": 3, "username": "Eva", "wonAt": "2026-01-01T00:00:00Z", "validationCode": 1234}


@pytest.mark.parametrize("only_validated", [False, True])
def test_raffle_survey_filters_candidates_even_without_validated_filter(monkeypatch, only_validated):
    game = {"gameId": "G1", "gameType": "T1MER", "isActive": True,
            "formConfig": {"quizMoment": "raffle"}, "quizOrder": ["q1"]}
    candidates = [
        {"playerId": 1, "username": "Pending", "validated": True,
         "type": {"T1MER": {"raffleEligible": True, "quizCompleted": False}}},
        {"playerId": 2, "username": "Complete", "validated": True,
         "type": {"T1MER": {"raffleEligible": True, "quizCompleted": True}}},
    ]
    monkeypatch.setattr(raffle, "_get_game", lambda _: game)
    monkeypatch.setattr(raffle, "_query_all_players", lambda _: candidates)
    monkeypatch.setattr(raffle, "_save_raffle_winners_to_game", lambda *_: None)
    monkeypatch.setattr(raffle, "_mark_winner", lambda *_: None)
    monkeypatch.setattr(raffle.random, "randrange", lambda *_: 0)
    result = raffle.draw(
        {"gameId": "G1", "numberOfWinners": 1, "applicableOnlyValidated": only_validated},
    )
    assert json.loads(result["body"])["winners"] == ["Complete"]


def test_instagram_raffle_rechecks_opted_in_and_previously_verified_only(monkeypatch):
    game = {"raffleInstagramEnabledAt": "2026-12-29T12:00:00Z",
            "prizeCatalog": {"raffle": {"instagramFollowRequired": True}},
            "instagram": {"igAccountId": "123", "enabled": True, "dmDeliveryEnabled": True},
            "prizeNotification": {"instagram": True}}
    def player(pid, **fields):
        return {"playerId": pid, "instagram": {"igAccountId": "123", "igsid": str(pid), **fields}}
    legacy = player(1, verifiedAt="2026-12-28T10:00:00Z")
    registered = {**player(2), "raffleEnrollment": {
        "igAccountId": "123", "igsid": "2", "enrolledAt": "2026-12-29T13:00:00Z",
    }}
    late_follow = player(3, verifiedAt="2026-12-29T13:00:00Z")
    old_unfollowed = player(4, firstVerifiedAt="2026-12-28T10:00:00Z", followStatus="not_following")
    wrong_identity = {**player(5), "raffleEnrollment": {"igAccountId": "123", "igsid": "999", "enrolledAt": "x"}}
    monkeypatch.setattr(instagram, "dm_enabled", lambda _: True)
    checked = []
    def check(_db, _game, candidate, *, force_live):
        checked.append(candidate["playerId"])
        return {"eligible": candidate["playerId"] != 4, "status": "not_following" if candidate["playerId"] == 4 else "following"}
    monkeypatch.setattr(instagram, "verify_player_follow", check)
    assert raffle._instagram_raffle_candidates(
        game, [legacy, registered, late_follow, old_unfollowed, wrong_identity],
    ) == [legacy, registered]
    assert checked == [1, 2, 4]


def test_instagram_raffle_fails_closed_when_follow_verification_is_unavailable(monkeypatch):
    game = {"raffleInstagramEnabledAt": "2026-12-29T12:00:00Z",
            "prizeCatalog": {"raffle": {"instagramFollowRequired": True}},
            "instagram": {"igAccountId": "123"}, "prizeNotification": {"instagram": True}}
    player = {"playerId": 1, "instagram": {"igAccountId": "123", "igsid": "101",
              "verifiedAt": "2026-12-28T12:00:00Z"}}
    monkeypatch.setattr(instagram, "dm_enabled", lambda _: True)
    monkeypatch.setattr(instagram, "verify_player_follow", lambda *_args, **_kwargs: {
        "eligible": False, "status": "no_consent",
    })
    with pytest.raises(instagram.InstagramTransientError):
        raffle._instagram_raffle_candidates(game, [player])
    assert raffle._instagram_raffle_candidates({"prizeNotification": {"instagram": True}}, [player]) == [player]


def test_instagram_raffle_aborts_when_time_budget_is_exhausted(monkeypatch):
    game = {"raffleInstagramEnabledAt": "2026-12-29T12:00:00Z",
            "prizeCatalog": {"raffle": {"instagramFollowRequired": True}},
            "instagram": {"igAccountId": "123"}, "prizeNotification": {"instagram": True}}
    player = {"playerId": 1, "instagram": {"igAccountId": "123", "igsid": "101",
              "verifiedAt": "2026-12-28T12:00:00Z"}}
    monkeypatch.setattr(instagram, "dm_enabled", lambda _: True)
    monkeypatch.setattr(instagram, "verify_player_follow", lambda *_args, **_kwargs: pytest.fail("no time for API call"))
    with pytest.raises(instagram.InstagramTransientError, match="InstagramDrawTimeBudgetExceeded"):
        raffle._instagram_raffle_candidates(game, [player], remaining_ms=lambda: 14000)


def test_native_draw_does_not_save_winners_if_instagram_check_fails(monkeypatch):
    game = {"gameId": "G1", "gameType": "EMPAREJA2", "isActive": True,
            "raffleInstagramEnabledAt": "2026-12-29T12:00:00Z",
            "instagram": {"igAccountId": "123"}, "prizeNotification": {"instagram": True}}
    player = {"playerId": 1, "instagram": {"igAccountId": "123", "igsid": "101",
              "verifiedAt": "2026-12-28T12:00:00Z"}}
    monkeypatch.setattr(raffle, "_get_game", lambda _: game)
    monkeypatch.setattr(raffle, "_query_all_players", lambda _: [player])
    monkeypatch.setattr(instagram, "dm_enabled", lambda _: True)
    monkeypatch.setattr(instagram, "verify_player_follow", lambda *_args, **_kwargs: {
        "eligible": False, "status": "account_disconnected",
    })
    saved = []
    monkeypatch.setattr(raffle, "_save_raffle_winners_to_game", lambda *_args: saved.append(True))
    response = raffle.draw({"gameId": "G1", "numberOfWinners": 1, "manual": True})
    assert response["statusCode"] == 503
    assert json.loads(response["body"])["error"] == "InstagramVerificationUnavailable"
    assert saved == []


def test_instagram_raffle_rejects_automatic_launch_without_selecting(monkeypatch):
    game = {"gameId": "G1", "gameType": "EMPAREJA2", "isActive": True,
            "raffleInstagramEnabledAt": "2026-12-29T12:00:00Z"}
    monkeypatch.setattr(raffle, "_get_game", lambda _: game)
    monkeypatch.setattr(raffle, "_query_all_players", lambda _: pytest.fail("must not select"))
    response = raffle.draw({"gameId": "G1", "numberOfWinners": 1})
    assert response["statusCode"] == 409
    assert json.loads(response["body"])["error"] == "ManualDrawRequired"


def test_enabled_raffle_returns_a_recoverable_job_instead_of_selecting_inline(monkeypatch):
    from stand_common import raffle_async
    game = {"gameId": "G1", "gameType": "EMPAREJA2", "isActive": True,
            "raffleInstagramEnabledAt": "2026-12-29T12:00:00Z"}
    monkeypatch.setattr(raffle, "_get_game", lambda _: game)
    monkeypatch.setattr(raffle, "_query_all_players", lambda _: pytest.fail("must not select inline"))
    monkeypatch.setattr(raffle_async, "start", lambda *_: {"id": "draw-1"})
    response = raffle.draw({"gameId": "G1", "numberOfWinners": 1, "manual": True})
    assert response["statusCode"] == 202
    assert json.loads(response["body"])["drawId"] == "draw-1"
