"""Configurable /play registration fields, persistence and API contracts."""
import io
import itertools
import json
from unittest.mock import MagicMock, patch

import pytest

from stand_common.utils import default_participant_fields, normalize_participant_fields, OPTIONAL_PARTICIPANT_FIELDS
from stand_common.email_verification import VerificationError
from tests.test_public_web import assign_mod

from operator_api import event_read, event_update, events, resources
from participant_api import overview, participants, registration_api

WEB_TYPES = ("EMPAREJA2", "T1MER", "STACK")
FIELDS = ("email", "instagram", "phone")
CONTACT_FIELDS = ("email", "phone")
CONFIGS = [
    dict(zip(FIELDS, ({"required": enabled} for enabled in flags)))
    for flags in itertools.product((False, True), repeat=3)
]
VALUES = {"email": " Ana@Example.COM ", "instagram": " @ana ", "phone": " +34 612 345 678 "}
STORED = {"email": "ana@example.com", "instagramUsername": "@ana", "phone": "+34 612 345 678"}


def operator_event(body):
    return {
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
        "body": json.dumps(body),
    }


@pytest.fixture
def web(monkeypatch, verified_web_assignment):
    from dataclasses import replace
    monkeypatch.setitem(assign_mod.GAMES, "EMPAREJA2", replace(assign_mod.GAMES["EMPAREJA2"], assign=None))
    meta = {"gameId": "ABCDEF", "gameType": "T1MER", "isActive": True,
            "joinChannel": "web", "ownerUserId": "owner"}
    put, find = assign_mod._put_verified_player, MagicMock(return_value=None)
    monkeypatch.setattr(assign_mod, "_get_game_meta", lambda _: meta)
    monkeypatch.setattr(assign_mod, "_find_verified_player", find)
    return meta, put, find, assign_mod.event_runtime.read


def assign_body(values):
    return {
        "source": "web", "game_id": "ABCDEF",
        "username": "Player",
        "phone": VALUES["phone"],
        **{("instagram_username" if name == "instagram" else name): value for name, value in values.items()},
    }


@pytest.mark.parametrize("gt", WEB_TYPES)
def test_defaults_and_legacy_partial_config(gt):
    defaults = {"email": {"required": True}, "instagram": {"required": False},
                "phone": {"required": False, "enabled": False},
                "profilePhoto": {"enabled": False},
                **{name: {"enabled": False, **({"required": False} if name != "jobTitle" else {})}
                   for name in OPTIONAL_PARTICIPANT_FIELDS}}
    assert default_participant_fields(gt) == defaults
    assert normalize_participant_fields(gt, {}) == defaults
    assert normalize_participant_fields(gt, {"instagram": {"required": True}}) == {
        **defaults, "instagram": {"required": True},
    }
    assert default_participant_fields("RULETA") == defaults


@pytest.mark.parametrize("gt", WEB_TYPES)
@pytest.mark.parametrize("config", CONFIGS)
def test_enabled_only_join_and_persistence(web, gt, config):
    meta, put, find, _ = web
    meta.update(gameType=gt, participantFields=config)
    submitted = {name: VALUES[name] for name in CONTACT_FIELDS}
    submitted["instagram"] = VALUES["instagram"]
    result = assign_mod.enroll(assign_body(submitted))
    assert result["ok"] is True
    assert result["playerToken"]
    item = put.call_args.args[2]
    for name, key in (("email", "email"), ("phone", "phone")):
        if name == "phone" and not config[name]["required"]:
            assert key not in item
        else:
            assert item[key] == STORED[key]
    assert "instagramUsername" not in item
    assert item["username"] == "Player"
    assert find.call_args.args[1:] == ("ABCDEF", "ana@example.com")
    if gt == "T1MER" and not any(config[name]["required"] for name in CONTACT_FIELDS):
        assert result["assignment"]["displayName"] == "Player"
    assert item["type"][gt]["raffleEligible"] is False


@pytest.mark.parametrize("gt", WEB_TYPES)
def test_async_raffle_registration_is_eligible(web, monkeypatch, gt):
    meta, put, _, _ = web
    meta["gameType"] = gt
    monkeypatch.setenv("RAFFLE_ASYNC_ENABLED", "true")
    assert assign_mod.enroll(assign_body({"email": VALUES["email"]}))["ok"] is True
    assert put.call_args.args[2]["type"][gt]["raffleEligible"] is True


@pytest.mark.parametrize("field", CONTACT_FIELDS)
@pytest.mark.parametrize("bad,reason", [
    (None, "missing"), ("", "missing"), ("   ", "missing"),
    (123, "invalid"), ({}, "invalid"), ([], "invalid"), (False, "invalid"),
])
def test_required_fields_validate_before_reserving_slot(web, field, bad, reason):
    meta, put, _, reserve = web
    meta["participantFields"] = {name: {"required": name == field} for name in FIELDS}
    result = assign_mod.enroll(assign_body({"email": VALUES["email"], field: bad}))
    assert result == {"ok": False, "reason": f"{reason}_{field}"}
    put.assert_not_called()
    reserve.assert_not_called()


def test_required_email_format_is_validated(web):
    meta, put, _, reserve = web
    meta["participantFields"] = {"email": {"required": True}}
    assert assign_mod.enroll(assign_body({"email": "invalid"}))["reason"] == "invalid_email"
    put.assert_not_called()
    reserve.assert_not_called()


@pytest.mark.parametrize("gt", WEB_TYPES)
def test_disabled_phone_is_ignored(web, gt):
    meta, put, find, _ = web
    meta.update(gameType=gt, participantFields={name: {"required": False} for name in FIELDS})
    result = assign_mod.enroll(assign_body({"email": VALUES["email"], "instagram": [], "phone": 123}))
    assert result["ok"] is True
    assert "phone" not in put.call_args.args[2]
    find.assert_called_once()


@pytest.mark.parametrize("config", CONFIGS)
@pytest.mark.parametrize("username,reason", [
    (None, "missing_username"), ("", "missing_username"), ("  ", "missing_username"),
    (False, "invalid_username"), ({}, "invalid_username"), ("a" * 101, "invalid_username"),
    ("Ana\x7f", "invalid_username"), ("Ana\x85B", "invalid_username"),
])
def test_username_is_required_and_validated_before_any_write(web, config, username, reason):
    meta, put, _, reserve = web
    meta["participantFields"] = config
    values = {name: VALUES[name] for name in CONTACT_FIELDS if name == "email" or config[name]["required"]}
    result = assign_mod.enroll(assign_body({**values, "username": username}))
    assert result == {"ok": False, "reason": reason}
    put.assert_not_called()
    reserve.assert_not_called()


@pytest.mark.parametrize("config", CONFIGS)
def test_missing_username_is_required_even_for_legacy_instagram_config(web, config):
    meta, put, _, _ = web
    meta["participantFields"] = config
    values = {name: VALUES[name] for name in CONTACT_FIELDS if name == "email" or config[name]["required"]}
    body = assign_body(values)
    body.pop("username")
    result = assign_mod.enroll(body)
    assert result == {"ok": False, "reason": "missing_username"}
    put.assert_not_called()


def test_legacy_required_email_and_dedup_are_preserved(web):
    _, put, find, reserve = web
    assert assign_mod.enroll(assign_body({}))["reason"] == "missing_email"
    assert assign_mod.enroll(assign_body({"email": "bad"}))["reason"] == "invalid_email"
    find.return_value = {"playerId": 7, "email": "ana@example.com", "type": {"T1MER": {}}}
    result = assign_mod.enroll(assign_body({"email": VALUES["email"]}))
    assert result["already_joined"] is True
    assert result["assignment"]["playerId"] == 7
    put.assert_not_called()
    reserve.assert_not_called()


@pytest.mark.parametrize("config", CONFIGS)
def test_public_metadata_and_join_ignore_legacy_instagram_config(web, config, monkeypatch):
    meta, put, _, _ = web
    meta["participantFields"] = config
    monkeypatch.setattr(participants, "get_game", lambda _: meta)
    monkeypatch.setattr(overview, "_client_appearance", lambda _: {})
    monkeypatch.setattr(overview, "_t1mer_ranking", lambda *_: [])

    response = overview.get_game_info({"queryStringParameters": {"gameId": "ABCDEF"}})
    expected = normalize_participant_fields("T1MER", config)
    expected.pop("instagram")
    assert json.loads(response["body"])["participantFields"] == expected

    body = {"gameId": "ABCDEF", "consent": True, "username": "Player"}
    body.update({name: VALUES[name] for name in CONTACT_FIELDS})
    body["instagram"] = VALUES["instagram"]
    pending = {
        name: STORED[name] for name in CONTACT_FIELDS if name == "email" or config[name]["required"]
    }
    pending["username"] = "Player"
    with patch.object(registration_api, "verification_table"), \
         patch.object(registration_api, "confirm_code", return_value=({"registration": pending}, "server-receipt")), \
         patch.object(assign_mod, "enroll", wraps=assign_mod.enroll) as enroll:
        response = registration_api.join({"body": json.dumps(body)})
    assert response["statusCode"] == 200
    assert json.loads(response["body"])["playerToken"]
    assert put.call_count == 1
    assert enroll.call_count == 1
    assert "instagram_username" not in enroll.call_args.args[0]


def test_public_metadata_fills_missing_phone_and_legacy_defaults(monkeypatch):
    monkeypatch.setattr(participants, "get_game", lambda _: {
        "gameType": "EMPAREJA2", "participantFields": {"email": {"required": False}},
    })
    monkeypatch.setattr(overview, "_client_appearance", lambda _: {})
    response = overview.get_game_info({"queryStringParameters": {"gameId": "ABCDEF"}})
    expected = default_participant_fields("EMPAREJA2")
    expected.pop("instagram")
    assert json.loads(response["body"])["participantFields"] == expected


def test_legacy_required_phone_does_not_bypass_email_verification(web, monkeypatch):
    meta, put, _, reserve = web
    meta["participantFields"] = {"email": {"required": False}, "phone": {"required": True}}

    monkeypatch.setattr(participants, "get_game", lambda _: meta)
    monkeypatch.setattr(registration_api, "verification_table", lambda *_: MagicMock())
    monkeypatch.setattr(registration_api, "confirm_code", MagicMock(side_effect=VerificationError("VerificationRequired", 403)))
    response = registration_api.join({"body": json.dumps({
        "gameId": "ABCDEF", "consent": True, "username": "Player",
    })})
    assert response["statusCode"] == 403
    assert json.loads(response["body"])["error"] == "VerificationRequired"
    put.assert_not_called()
    reserve.assert_not_called()


@pytest.mark.parametrize("config", CONFIGS)
def test_operator_cannot_disable_email_but_can_configure_phone(config):
    table = MagicMock()
    with patch.object(resources, "games_table", table), \
         patch.object(resources, "get_user", return_value={}), \
         patch.object(resources, "is_user_pro", return_value=True), \
         patch.object(events, "_new_join_code", return_value="ABCDEF"), \
         patch.object(events, "_load_default_quiz_from_catalog", return_value=(None, None)):
        created = events.create(operator_event({"gameType": "T1MER", "participantFields": config}))
        if not config["email"]["required"]:
            assert created["statusCode"] == 400
            table.put_item.assert_not_called()
            return
        assert created["statusCode"] == 201
        stored = table.put_item.call_args.kwargs["Item"]
        expected = normalize_participant_fields("T1MER", config)
        assert stored["participantFields"] == expected
        table.get_item.return_value = {"Item": stored}
        updated = event_update.update(operator_event({"gameId": "ABCDEF", "participantFields": config}))
    assert updated["statusCode"] == 200
    assert table.update_item.call_args.kwargs["ExpressionAttributeValues"][":pf"] == expected
    assert event_read._public_game_shape(stored)["participantFields"] == expected


@pytest.mark.parametrize("config", [
    "bad", [], False, {"phone": True}, {"phone": None}, {"phone": {"required": "false"}},
    {"phone": {"required": 1}}, {"phone": {"enabled": "true"}}, {"unknown": {"required": True}},
])
def test_invalid_config_rejected_before_any_write(config):
    table = MagicMock()
    table.get_item.return_value = {"Item": {"gameId": "ABCDEF", "gameType": "T1MER", "ownerUserId": "owner"}}
    with patch.object(resources, "games_table", table):
        created = events.create(operator_event({"gameType": "T1MER", "participantFields": config}))
        updated = event_update.update(operator_event({
            "gameId": "ABCDEF", "participantFields": config, "isActive": False,
        }))
    assert created["statusCode"] == updated["statusCode"] == 400
    table.put_item.assert_not_called()
    table.update_item.assert_not_called()


def test_web_config_accepts_legacy_instagram_campaign_with_web_enrollment(web):
    meta, put, _, reserve = web
    meta.update(
        joinChannel="instagram", playMode="master",
        participantFields={name: {"required": False} for name in FIELDS},
    )
    result = assign_mod.enroll(assign_body({"email": VALUES["email"]}))
    assert result["ok"] is True
    assert "joinSource" not in put.call_args.args[2]
    put.assert_called_once()


@pytest.mark.parametrize("value,expected", [(None, None), ("", None), ("   ", None), (" +34 612345678 ", "+34 612345678")])
def test_optional_phone_can_be_omitted_and_is_trimmed(web, value, expected):
    meta, put, _, _ = web
    meta["participantFields"] = {"phone": {"enabled": True, "required": False}}
    result = assign_mod.enroll(assign_body({"email": VALUES["email"], "phone": value}))
    assert result["ok"] is True
    assert put.call_args.args[2].get("phone") == expected
