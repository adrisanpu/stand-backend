"""RULETA configuration, shared prize linkage, inventory reservations, and owner CRUD contracts."""
import importlib.util
import json
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from stand_common import prize_inventory
from stand_common.games.ruleta.rules import DEFAULT_CONFIG, game_config, public_config, validate_config

from operator_api import event_prizes, event_read, event_update, events, resources


spec = importlib.util.spec_from_file_location(
    "ruleta_game_crud", Path(__file__).parent.parent / "src" / "operator_api" / "lambda_function.py",
)
game = importlib.util.module_from_spec(spec)
spec.loader.exec_module(game)
META = {"gameId": "ABCDEF", "gameType": "RULETA", "ownerUserId": "owner", "isActive": True}
SHARED_CATALOG = [
    {"id": "prize-1", "name": "Camiseta", "imageKey": None},
    {"id": "prize-2", "name": "Gorra", "imageKey": None},
]


def event(body=None, **query):
    return {
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
        "body": json.dumps(body or {}), "queryStringParameters": query,
    }


def config(**panel):
    return {"panels": [{"id": "prize", "label": " Prize ", "count": 2, **panel}]}


def test_absent_defaults_are_independent_and_edits_normalize():
    first = game_config(META)
    first["panels"].clear()
    assert game_config({**META, "type": {}}) == DEFAULT_CONFIG
    assert validate_config(config(count=Decimal("3"))) == {
        "panels": [{"id": "prize", "label": "Prize", "color": "#DC2626", "count": 3}],
    }
    assert validate_config({}, base=config()) == validate_config(config())
    with pytest.raises(ValueError):
        validate_config({})


def test_prize_linked_panels_and_shared_reservations_validate_and_sanitize():
    raw = {
        "panels": [
            {"id": "p1", "label": "Camiseta Roja", "color": "#DC2626", "count": 2, "sharedPrizeId": "prize-1"},
            {"id": "p2", "label": "Camiseta Azul", "color": "#2563EB", "count": 1, "sharedPrizeId": "prize-1"},
            {"id": "p3", "label": "Sigue intentando", "color": "#111827", "count": 3},
        ],
        "prizeReservations": {"prize-1": 5},
    }
    normalized = validate_config(raw, shared_catalog=SHARED_CATALOG)
    assert normalized["prizeReservations"] == {"prize-1": 5}
    assert normalized["panels"][0]["sharedPrizeId"] == "prize-1"
    assert normalized["panels"][1]["sharedPrizeId"] == "prize-1"
    assert "sharedPrizeId" not in normalized["panels"][2]

    sanitized = public_config(normalized)
    assert "prizeReservations" not in sanitized
    assert all("sharedPrizeId" not in panel for panel in sanitized["panels"])
    assert [panel["count"] for panel in sanitized["panels"]] == [2, 1, 3]


@pytest.mark.parametrize("bad_raw", [
    {
        "panels": [{"id": "p1", "label": "Unknown", "count": 1, "sharedPrizeId": "missing"}],
    },
    {
        "panels": [{"id": "p1", "label": "Text only", "count": 1}],
        "prizeReservations": {"prize-1": 2},
    },
    {
        "panels": [{"id": "p1", "label": "Camiseta", "count": 1, "sharedPrizeId": "prize-1"}],
        "prizeReservations": {"prize-1": -1},
    },
    {
        "panels": [{"id": "p1", "label": "Camiseta", "count": 1, "sharedPrizeId": "prize-1"}],
        "prizeReservations": {"prize-1": True},
    },
    {
        "panels": [{"id": "p1", "label": "Camiseta", "count": 1, "sharedPrizeId": "prize-1"}],
        "prizeReservations": {"prize-1": "5"},
    },
])
def test_invalid_prize_links_and_reservations_rejected(bad_raw):
    with pytest.raises(ValueError):
        validate_config(bad_raw, shared_catalog=SHARED_CATALOG)


@pytest.mark.parametrize("invalid", [
    None, {}, [], {"panels": []}, {"panels": "bad"}, {"panels": [None]},
    config(count=True), config(count=0), config(count=-1), config(count=1.5),
    config(count="2"), config(count=361), config(count=Decimal("NaN")),
    config(count=Decimal("Infinity")), config(label=" "), config(label="a" * 81),
    config(id=""), config(id="bad id"), config(id="a" * 65),
    config(color="red"), config(color=None), config(unknown=1),
    {"panels": config()["panels"] * 2},
    {"panels": [{"id": str(i), "label": "a", "count": 1} for i in range(33)]},
    {"panels": [{"id": "a", "label": "a", "count": 360}, {"id": "b", "label": "b", "count": 1}]},
])
def test_malformed_saved_config_never_defaults(invalid):
    with pytest.raises(ValueError):
        game_config({**META, "type": {"RULETA": invalid}})


@pytest.mark.parametrize("invalid_type", [None, [], "bad"])
def test_malformed_type_is_explicitly_rejected(invalid_type):
    with pytest.raises(ValueError):
        game_config({**META, "type": invalid_type})


def test_owner_create_persists_defaults_and_custom_settings():
    table = MagicMock()
    with patch.object(resources, "games_table", table), \
         patch.object(resources, "get_user", return_value={}), \
         patch.object(resources, "is_user_pro", return_value=True), \
         patch.object(events, "_new_join_code", return_value="ABCDEF"), \
         patch.object(events, "_load_default_quiz_from_catalog", return_value=(None, None)):
        for settings in ({}, {"ruleta": config()}):
            response = events.create(event({"gameType": "RULETA", "settings": settings}))
            assert response["statusCode"] == 201
            assert table.put_item.call_args.kwargs["Item"]["type"]["RULETA"] == validate_config(settings.get("ruleta"))
        table.reset_mock()
        for invalid in ({}, None, [], config(count=0)):
            assert events.create(event({"gameType": "RULETA", "settings": {"ruleta": invalid}}))["statusCode"] == 400
        table.put_item.assert_not_called()


def test_legacy_rulet4_game_type_is_rejected():
    response = events.create(event({"gameType": "RULET4"}))
    assert response["statusCode"] == 400
    assert "RULETA" in json.loads(response["body"])["supportedGameTypes"]
    assert "RULET4" not in json.loads(response["body"])["supportedGameTypes"]


@pytest.mark.parametrize("stored", [False, True])
def test_read_returns_config_and_explicit_persistence_marker(stored):
    item = {**META, **({"type": {"RULETA": config()}} if stored else {})}
    table = MagicMock()
    table.get_item.return_value = {"Item": item}
    table.query.return_value = {"Items": [item]}
    with patch.object(resources, "games_table", table):
        for query in ({"gameId": "ABCDEF"}, {"gameName": "Roulette"}):
            response = event_read.get(event(**query))
            assert response["statusCode"] == 200
            result = json.loads(response["body"])["game"]
            assert result["type"]["RULETA"] == game_config(item)
            assert result["ruletaConfigStored"] is stored


@pytest.mark.parametrize("item", [META, {**META, "type": {"RULETA": deepcopy(DEFAULT_CONFIG), "other": {}}}])
def test_update_is_one_conditional_atomic_config_write(item):
    table = MagicMock()
    table.get_item.return_value = {"Item": item}
    with patch.object(resources, "games_table", table):
        response = event_update.update(event({"gameId": "ABCDEF", "settings": {"ruleta": config()}}))
    assert response["statusCode"] == 200
    table.update_item.assert_called_once()
    write = table.update_item.call_args.kwargs
    assert "ownerUserId = :owner" in write["ConditionExpression"]
    assert "gameType = :gt" in write["ConditionExpression"]
    assert write["ExpressionAttributeValues"][":config"] == (
        validate_config(config()) if "type" in item else {"RULETA": validate_config(config())}
    )


def test_update_validates_shared_prize_links_against_owner_catalog():
    table = MagicMock()
    table.get_item.return_value = {"Item": META}
    linked = {
        "panels": [{"id": "p1", "label": "Camiseta", "color": "#DC2626", "count": 2, "sharedPrizeId": "prize-1"}],
        "prizeReservations": {"prize-1": 4},
    }
    users = MagicMock()
    users.get_item.return_value = {"Item": {"sharedPrizeCatalog": SHARED_CATALOG}}
    with patch.object(resources, "games_table", table), patch.object(resources, "users_table", users):
        ok_resp = event_update.update(event({"gameId": "ABCDEF", "settings": {"ruleta": linked}}))
        assert ok_resp["statusCode"] == 200
        bad_resp = event_update.update(event({
            "gameId": "ABCDEF",
            "settings": {"ruleta": {"panels": [{"id": "p1", "label": "X", "count": 1, "sharedPrizeId": "missing"}]}},
        }))
        assert bad_resp["statusCode"] == 400
        users.update_item.assert_not_called()
        table.update_item.assert_called_once()


def test_deleting_shared_prize_linked_by_ruleta_panel_returns_conflict():
    users_table = MagicMock()
    users_table.get_item.return_value = {
        "Item": {"userId": "owner", "sharedPrizeCatalog": SHARED_CATALOG, "sharedPrizeCatalogRevision": 1},
    }
    ruleta_game = {
        **META,
        "type": {
            "RULETA": {
                "panels": [{"id": "p1", "label": "Camiseta", "color": "#DC2626", "count": 1, "sharedPrizeId": "prize-1"}],
                "prizeReservations": {"prize-1": 3},
            }
        },
    }
    with patch.object(resources, "users_table", users_table), \
         patch.object(event_prizes.shared_prizes, "migrate", return_value=SHARED_CATALOG), \
         patch.object(event_prizes.shared_prizes, "_read_games", return_value=[ruleta_game]), \
         patch.object(event_prizes.prize_inventory, "enabled", return_value=False):
        resp = event_prizes.shared_catalog(
            event({"catalog": [{"id": "prize-2", "name": "Gorra"}], "expectedRevision": 1}),
            "PUT",
        )
    assert resp["statusCode"] == 409
    assert json.loads(resp["body"])["error"] == "SharedPrizeInUse"


def test_inventory_reservation_limits_share_single_reservation_across_ruleta_panels():
    meta = {
        **META,
        "type": {
            "RULETA": {
                "panels": [
                    {"id": "p1", "label": "A", "color": "#DC2626", "count": 2, "sharedPrizeId": "prize-1"},
                    {"id": "p2", "label": "B", "color": "#2563EB", "count": 3, "sharedPrizeId": "prize-1"},
                ],
                "prizeReservations": {"prize-1": 7},
            }
        },
    }
    limits = prize_inventory.reservation_limits(MagicMock(), "owner", meta)
    assert limits == {"prize-1": 7}


@pytest.mark.parametrize("item,settings,status", [
    (META, {"ruleta": []}, 400),
    (META, {"ruleta": None}, 400),
    (META, {"ruleta": config(count=0)}, 400),
    ({**META, "ownerUserId": "other"}, {"ruleta": config()}, 403),
    ({**META, "gameType": "STACK"}, {"ruleta": config()}, 400),
    ({**META, "type": {"RULETA": {}}}, {"ruleta": config()}, 400),
])
def test_invalid_updates_never_write(item, settings, status):
    table = MagicMock()
    table.get_item.return_value = {"Item": item}
    with patch.object(resources, "games_table", table):
        assert event_update.update(event({"gameId": "ABCDEF", "settings": settings, "isActive": False}))["statusCode"] == status
    table.update_item.assert_not_called()


def test_corrupt_saved_config_read_returns_error_not_default():
    table = MagicMock()
    table.get_item.return_value = {"Item": {**META, "type": {"RULETA": {}}}}
    with patch.object(resources, "games_table", table):
        response = game.lambda_handler({**event(gameId="ABCDEF"), "httpMethod": "GET", "rawPath": "/v2/events/ABCDEF"}, None)
    assert response["statusCode"] == 500
    assert "detail" not in json.loads(response["body"])
