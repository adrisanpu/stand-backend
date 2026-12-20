"""Operator raffle winner list exposes Web identity and legacy display names without IG ids."""
from operator_api import event_read


def test_raffle_winners_keep_web_and_legacy_names_without_psid():
    item = {"raffleWinners": [
        {"playerId": 1, "username": "Ana", "wonAt": "t1", "validationCode": 1234},
        {"playerId": 2, "instagramUsername": "legacy_user", "instagramPSID": "psid-2", "wonAt": "t0"},
        {"playerId": 3, "wonAt": "t2"},
        "corrupt",
    ]}

    assert event_read._raffle_winners_from_game(item) == [
        {"playerId": 1, "username": "Ana", "wonAt": "t1", "validationCode": 1234},
        {"playerId": 2, "username": "legacy_user", "wonAt": "t0"},
        {"playerId": 3, "username": None, "wonAt": "t2"},
    ]


def test_raffle_winners_ignore_non_list_values():
    assert event_read._raffle_winners_from_game({"raffleWinners": {"playerId": 1}}) == []
