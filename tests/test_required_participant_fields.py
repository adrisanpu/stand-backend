import json
from unittest.mock import MagicMock

import pytest

from stand_common import game_forms, kivly_registration
from stand_common.email_verification import RegistrationError, registration_values, resume_requirements
from stand_common.utils import (
    default_participant_fields, effective_participant_fields, normalize_participant_fields,
    validate_participant_phone_requirement,
)
from tests.test_email_verification import (
    rig, request_code, response_body, sent_code, join, resume_request, seed_returning_player,
)
from tests.test_participant_fields import operator_event
from tests.test_public_web import assign_mod

from operator_api import event_update, events, resources
from participant_api import overview, participants


VALUES = {"phone": "+34600000000", "address": "Street 1", "company": "ACME",
          "sex": "female", "birthDate": "1990-01-01"}


def configure(rig, **fields):
    meta = rig["dynamo"].rows("games")[0]
    meta["participantFields"] = {**default_participant_fields(meta["gameType"]), **fields}
    rig["dynamo"].seed("games", meta)
    return meta


def test_default_registration_needs_only_name_and_verified_email(rig):
    configure(rig)
    challenge = response_body(request_code(phone=None))
    result = join(rig, challenge["challengeId"], sent_code(rig))
    assert result["statusCode"] == 200
    assert "phone" not in rig["dynamo"].rows("players")[0]


@pytest.mark.parametrize("field", VALUES)
@pytest.mark.parametrize("required", [False, True])
def test_legacy_and_explicit_required_options_are_preserved(field, required):
    result = normalize_participant_fields("T1MER", {field: {"enabled": True, "required": required}}, strict=True)
    assert result[field] == {"enabled": True, "required": required}
    assert normalize_participant_fields("T1MER", {field: {"enabled": True}})[field] == {
        "enabled": True, "required": False,
    }


@pytest.mark.parametrize("field", VALUES)
@pytest.mark.parametrize("bad,error", [(None, "missing"), ("  ", "missing"), ([], "invalid"), (True, "invalid")])
def test_required_values_rejected_before_code_or_assignment(rig, field, bad, error):
    meta = configure(rig, **{field: {"enabled": True, "required": True}})
    response = request_code(**{field: bad})
    assert response["statusCode"] == 400
    assert response_body(response)["error"] == f"{error}_{field}"
    assert not rig["ses"].sent
    assert not rig["invoke"].call_count
    result = assign_mod.enroll({
        "source": "web", "game_id": meta["gameId"], "email": "a@example.com",
        "username": "Ana", **{field: bad},
    })
    assert result == {"ok": False, "reason": f"{error}_{field}"}
    assert not rig["dynamo"].rows("players")


@pytest.mark.parametrize("field", VALUES)
def test_returning_player_completes_required_field_only_after_verification(rig, field):
    configure(rig, **{field: {"enabled": True, "required": True}})
    original = seed_returning_player(rig, **{field: None})
    response = response_body(resume_request())
    assert response["detailsRequired"] and response["fields"][field]
    assert not rig["ses"].sent
    response = response_body(resume_request(**{field: VALUES[field]}))
    assert rig["dynamo"].rows("players")[0][field] is None
    result = join(rig, response["challengeId"], sent_code(rig))
    assert result["statusCode"] == 200
    players = rig["dynamo"].rows("players")
    assert len(players) == 1
    assert players[0][field] == VALUES[field]
    assert players[0]["type"] == original["type"]


@pytest.mark.parametrize("field", VALUES)
@pytest.mark.parametrize("bad,error", [("", "missing"), ([], "invalid")])
def test_returning_player_cannot_submit_invalid_required_details(rig, field, bad, error):
    configure(rig, **{field: {"enabled": True, "required": True}})
    seed_returning_player(rig, **{field: None})
    result = resume_request(**{field: bad})
    assert result["statusCode"] == 400
    assert response_body(result)["error"] == f"{error}_{field}"
    assert not rig["ses"].sent
    assert rig["dynamo"].rows("players")[0][field] is None


@pytest.mark.parametrize("field,bad", [("sex", "unknown"), ("birthDate", "2020-02-30"),
                                      ("company", "x" * 161), ("address", "x" * 301)])
def test_returning_invalid_stored_profile_is_repaired(rig, field, bad):
    configure(rig, **{field: {"enabled": True, "required": True}})
    seed_returning_player(rig, **{field: bad})
    assert response_body(resume_request())["fields"][field]
    challenge = response_body(resume_request(**{field: VALUES[field]}))
    assert join(rig, challenge["challengeId"], sent_code(rig))["statusCode"] == 200
    assert rig["dynamo"].rows("players")[0][field] == VALUES[field]


def test_normal_registration_also_repairs_required_returning_profile(rig):
    configure(rig, company={"enabled": True, "required": True})
    seed_returning_player(rig)
    challenge = response_body(request_code(company="ACME"))
    assert join(rig, challenge["challengeId"], sent_code(rig))["statusCode"] == 200
    assert rig["dynamo"].rows("players")[0]["company"] == "ACME"
    assert len(rig["dynamo"].rows("players")) == 1


def test_optional_fields_do_not_block_resume_and_missing_values_can_be_supplied(rig):
    configure(rig, company={"enabled": True}, phone={"enabled": True})
    seed_returning_player(rig, phone=None)
    meta = rig["dynamo"].rows("games")[0]
    needed, _, _ = resume_requirements(meta, rig["dynamo"].rows("players")[0])
    assert not needed["phone"] and not needed["company"]
    challenge = response_body(resume_request(company="ACME", phone=""))
    assert join(rig, challenge["challengeId"], sent_code(rig))["statusCode"] == 200
    assert rig["dynamo"].rows("players")[0]["company"] == "ACME"


def test_legacy_job_title_can_be_enabled_but_not_required():
    fields = normalize_participant_fields("STACK", {"jobTitle": {"enabled": True}})
    assert fields["jobTitle"] == {"enabled": True}
    with pytest.raises(ValueError, match="Unsupported participantFields.jobTitle option"):
        normalize_participant_fields("STACK", {"jobTitle": {"enabled": True, "required": True}})
    with pytest.raises(ValueError, match="Unsupported participantFields.profilePhoto option"):
        normalize_participant_fields("STACK", {"profilePhoto": {"enabled": True, "required": True}})


@pytest.mark.parametrize("config", [
    {"company": {"required": True, "enabled": False}}, {"sex": {"required": "true"}},
    {"address": {"required": 1}}, {"birthDate": {"enabled": None}}, None,
    {"profilePhoto": {"required": True}}, {"jobTitle": {"required": False}},
])
def test_malformed_config_rejected_on_create_and_update_without_writes(monkeypatch, config):
    table = MagicMock()
    table.get_item.return_value = {"Item": {
        "gameId": "ABCDEF", "gameType": "T1MER", "ownerUserId": "owner",
    }}
    monkeypatch.setattr(resources, "games_table", table)
    for handler, body in ((events.create, {"gameType": "T1MER"}),
                          (event_update.update, {"gameId": "ABCDEF", "isActive": False})):
        assert handler(operator_event({**body, "participantFields": config}))["statusCode"] == 400
    table.put_item.assert_not_called()
    table.update_item.assert_not_called()


def test_form_save_rejects_integration_phone_disabling_and_preserves_required(monkeypatch):
    monkeypatch.setenv("GAMES_TABLE", "games")
    monkeypatch.setenv("GAMEPLAYER_TABLE", "players")
    db = MagicMock()
    db.Table.return_value.query.return_value = {"Items": []}
    meta = {"gameId": "ABC123", "ownerUserId": "owner", "gameType": "T1MER",
            "prizeNotification": {"play": False, "email": True}}
    body = {"expectedRevision": game_forms.revision(meta), "formConfig": {},
            "questions": [], "participantFields": {"company": {"enabled": True, "required": True}}}
    with pytest.raises(game_forms.FormError, match="PrizeEmailPhoneRequired"):
        game_forms.save(db, meta, body)
    db.Table.return_value.update_item.assert_not_called()
    body["participantFields"]["phone"] = {"enabled": True, "required": True}
    db.Table.return_value.update_item.return_value = {"Attributes": {**meta, "participantFields": body["participantFields"]}}
    result = game_forms.save(db, meta, body)
    assert result["participantFields"]["company"] == {"enabled": True, "required": True}


@pytest.mark.parametrize("integration,error", [
    ({"kivly": {"enabled": True}, "gameType": "STACK"}, "KivlyPhoneRequired"),
    ({"prizeNotification": {"play": False, "email": True}}, "PrizeEmailPhoneRequired"),
])
def test_integration_public_schema_and_registration_force_phone(integration, error):
    meta = {"gameType": "T1MER", "participantFields": {"phone": {"enabled": False}}, **integration}
    assert effective_participant_fields(meta)["phone"] == {"enabled": True, "required": True}
    with pytest.raises(ValueError, match=error):
        validate_participant_phone_requirement(meta, normalize_participant_fields("T1MER"))
    with pytest.raises(RegistrationError, match="missing_phone"):
        registration_values(meta, {"email": "a@example.com", "username": "Ana"})


def test_native_email_activation_after_setup_forces_public_and_resume_phone(rig, monkeypatch):
    meta = configure(rig)
    seed_returning_player(rig, phone=None)
    assert "challengeId" in response_body(resume_request())
    meta["prizeNotification"] = {"play": False, "email": True}
    rig["dynamo"].seed("games", meta)
    monkeypatch.setattr(overview, "_client_appearance", lambda _: {})
    monkeypatch.setattr(overview, "_t1mer_ranking", lambda *_: [])
    response = overview.get_game_info({"queryStringParameters": {"gameId": meta["gameId"]}})
    assert response_body(response)["participantFields"]["phone"] == {"enabled": True, "required": True}
    assert response_body(resume_request())["fields"]["phone"] is True
    assert request_code(phone=None)["statusCode"] == 400


def test_account_kivly_activation_after_setup_forces_phone_without_rewriting_config(monkeypatch):
    meta = {"gameId": "ABC123", "ownerUserId": "owner", "gameType": "STACK",
            "participantFields": {"phone": {"enabled": False, "required": False}}}
    conn = {"locationId": "loc", "clubSettings": {
        "clubName": "Club", "privacyUrl": "https://club.test/privacy", "termsUrl": "https://club.test/terms",
    }}
    monkeypatch.setattr(kivly_registration, "connection", lambda *_: None)
    assert effective_participant_fields(kivly_registration.apply_account_settings(None, meta))["phone"]["enabled"] is False
    monkeypatch.setattr(kivly_registration, "connection", lambda *_: conn)
    resolved = kivly_registration.apply_account_settings(None, meta)
    assert effective_participant_fields(resolved)["phone"] == {"enabled": True, "required": True}
    assert meta["participantFields"]["phone"]["enabled"] is False
    assert resume_requirements(resolved, {"username": "Ana"})[0]["phone"] is True
    monkeypatch.setattr(participants, "get_game", lambda _: resolved)
    monkeypatch.setattr(overview, "_client_appearance", lambda _: {})
    monkeypatch.setattr(overview, "stack_game_config", lambda _: {})
    monkeypatch.setattr(overview, "stack_ranking", lambda *_args, **_kwargs: {"results": []})
    response = overview.get_game_info({"queryStringParameters": {"gameId": "ABC123"}})
    assert response_body(response)["participantFields"]["phone"] == {"enabled": True, "required": True}


def test_required_field_enabled_after_email_challenge_cannot_be_bypassed(rig):
    configure(rig)
    challenge = response_body(request_code())
    configure(rig, company={"enabled": True, "required": True})
    result = join(rig, challenge["challengeId"], sent_code(rig))
    assert result["statusCode"] == 400
    assert response_body(result)["error"] == "missing_company"
    assert not rig["dynamo"].rows("players")


def test_prize_email_activated_after_challenge_rejects_missing_phone(rig):
    configure(rig)
    challenge = response_body(request_code())
    meta = rig["dynamo"].rows("games")[0]
    meta["prizeNotification"] = {"play": False, "email": True}
    rig["dynamo"].seed("games", meta)
    response = join(rig, challenge["challengeId"], sent_code(rig))
    assert response["statusCode"] == 400
    assert response_body(response)["error"] == "missing_phone"
    assert not rig["invoke"].call_count
    assert not rig["dynamo"].rows("players")


@pytest.mark.parametrize("required", [False, True])
def test_game_update_rejects_disabling_integration_phone_before_other_changes(monkeypatch, required):
    table = MagicMock()
    table.get_item.return_value = {"Item": {
        "gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "T1MER",
        "prizeNotification": {"play": False, "email": True},
    }}
    monkeypatch.setattr(resources, "games_table", table)
    response = event_update.update(operator_event({
        "gameId": "ABCDEF", "participantFields": {"phone": {"enabled": required, "required": False}},
        "prizeCatalog": {},
    }))
    assert response["statusCode"] == 400
    assert json.loads(response["body"])["error"] == "PrizeEmailPhoneRequired"
    table.update_item.assert_not_called()


def test_enabling_notification_without_rewriting_fields_immediately_changes_effective_schema(monkeypatch):
    table = MagicMock()
    meta = {"gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "T1MER",
            "participantFields": {"phone": {"enabled": False, "required": False}}}
    table.get_item.return_value = {"Item": meta}
    table.update_item.return_value = {"Attributes": {
        **meta, "prizeNotification": {"play": False, "email": True},
    }}
    monkeypatch.setattr(resources, "games_table", table)
    response = event_update.update(operator_event({
        "gameId": "ABCDEF", "prizeNotification": {"play": False, "email": True},
    }))
    assert response["statusCode"] == 200
    updated = table.update_item.call_args.kwargs
    assert updated["ExpressionAttributeValues"][":notification"]["email"] is True
    assert updated["ExpressionAttributeValues"][":legacyNotification"] == {"play": True, "email": False}
    assert effective_participant_fields({**meta, "prizeNotification": {"email": True}})["phone"]["required"]


def test_unavailable_instagram_dm_cannot_be_enabled(monkeypatch):
    table = MagicMock()
    table.get_item.return_value = {"Item": {
        "gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "T1MER",
    }}
    monkeypatch.setenv("STACK_INSTAGRAM_DM_ENABLED", "false")
    monkeypatch.setattr(resources, "games_table", table)
    response = event_update.update(operator_event({
        "gameId": "ABCDEF",
        "prizeNotification": {"play": False, "email": False, "instagram": True},
    }))
    assert response["statusCode"] == 409
    assert json.loads(response["body"])["error"] == "InstagramDmUnavailable"
    table.update_item.assert_not_called()


@pytest.mark.parametrize("connected,subscribed,error", [
    (False, False, "InstagramNotConnected"),
    (True, False, "InstagramWebhookNotSubscribed"),
])
def test_instagram_channel_requires_connected_subscribed_account(monkeypatch, connected, subscribed, error):
    from stand_common import instagram
    table = MagicMock()
    table.get_item.return_value = {"Item": {
        "gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "T1MER",
    }}
    monkeypatch.setattr(resources, "games_table", table)
    monkeypatch.setenv("STACK_INSTAGRAM_DM_ENABLED", "true")
    monkeypatch.setattr(instagram, "get_connection", lambda *_: {
        "status": "connected" if connected else "disconnected", "webhookSubscribed": subscribed,
    })
    response = event_update.update(operator_event({
        "gameId": "ABCDEF", "prizeNotification": {"play": False, "email": False, "instagram": True},
    }))
    assert response["statusCode"] == 400
    assert json.loads(response["body"])["error"] == error
    table.update_item.assert_not_called()


def test_instagram_channel_activates_metadata_in_same_conditional_write(monkeypatch):
    from stand_common import instagram
    table = MagicMock()
    meta = {"gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "T1MER"}
    table.get_item.return_value = {"Item": meta}
    monkeypatch.setattr(resources, "games_table", table)
    monkeypatch.setenv("STACK_INSTAGRAM_DM_ENABLED", "true")
    monkeypatch.setattr(instagram, "get_connection", lambda *_: {
        "status": "connected", "webhookSubscribed": True, "igAccountId": "ig", "username": "brand",
    })
    monkeypatch.setattr(instagram, "prepare_event_activation", lambda *_args, **_kwargs: {
        "enabled": True, "igAccountId": "ig", "username": "brand",
    })
    response = event_update.update(operator_event({
        "gameId": "ABCDEF", "prizeNotification": {"play": False, "email": False, "instagram": True},
    }))
    assert response["statusCode"] == 200
    write = table.update_item.call_args.kwargs
    assert write["ExpressionAttributeValues"][":instagram"]["dmDeliveryEnabled"] is True
    assert write["ExpressionAttributeValues"][":notification"]["instagram"] is True
    assert "attribute_not_exists(#ig)" in write["ConditionExpression"]


@pytest.mark.parametrize("game_type", [
    "EMPAREJA2", "T1MER", "STACK", "BASKET", "RULETA", "LETRAS",
    "IMPOSTOR",
])
def test_creation_persists_required_profile_configuration_for_every_game(monkeypatch, game_type):
    table = MagicMock()
    monkeypatch.setattr(resources, "games_table", table)
    monkeypatch.setattr(resources, "get_user", lambda _: {})
    monkeypatch.setattr(resources, "is_user_pro", lambda _: True)
    monkeypatch.setattr(events, "_new_join_code", lambda: "ABCDEF")
    monkeypatch.setattr(events, "_load_default_quiz_from_catalog", lambda *_: (None, None))
    monkeypatch.setattr(kivly_registration, "connection", lambda *_: None)
    response = events.create(operator_event({
        "gameType": game_type, "participantFields": {
            "phone": {"enabled": False, "required": False},
            "company": {"enabled": True, "required": True},
        },
    }))
    assert response["statusCode"] == 201
    fields = table.put_item.call_args.kwargs["Item"]["participantFields"]
    assert fields["company"] == {"enabled": True, "required": True}
    assert fields["phone"] == {"enabled": False, "required": False}


@pytest.mark.parametrize("config", ["bad", [], False, {"sex": {"enabled": "true"}}])
def test_malformed_stored_config_is_not_accepted_by_public_registration(rig, config):
    meta = rig["dynamo"].rows("games")[0]
    meta["participantFields"] = config
    rig["dynamo"].seed("games", meta)
    response = request_code()
    assert response["statusCode"] == 400
    assert response_body(response)["error"] == "InvalidParticipantFields"
    assert not rig["ses"].sent
