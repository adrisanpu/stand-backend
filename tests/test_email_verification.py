from dataclasses import replace
import io
import json
import re
from concurrent.futures import ThreadPoolExecutor
from email.header import decode_header, make_header
from email.utils import parseaddr
from unittest.mock import MagicMock

import pytest

from stand_common import email_verification as verification, event_runtime
from stand_common.email_verification import identity_id
from stand_common.utils import default_participant_fields
from tests.email_fake import FakeDynamo, FakeDynamoError
from tests.test_public_web import assign_mod, public_mod

from participant_api import overview, participants, player_api, registration_api


SECRET = "email-verification-test-secret-long-enough"
GAME_ID = "ABC123"
EMAIL = "player@example.com"


class FakeKeyExpression:
    def __init__(self, field, value=None):
        self.field = field
        self.value = value

    def eq(self, value):
        return FakeKeyExpression(self.field, value)

    def __and__(self, other):
        return [self, other]


class FakeSes:
    def __init__(self, exception=None):
        self.sent = []
        self.exception = exception

    def send_email(self, **kwargs):
        self.sent.append(kwargs)
        if self.exception:
            raise self.exception


@pytest.fixture
def rig(monkeypatch):
    dynamo = FakeDynamo()
    ses = FakeSes()
    invoke = MagicMock(wraps=assign_mod.enroll)
    monkeypatch.setattr(assign_mod, "enroll", invoke)
    monkeypatch.setenv("EMAIL_VERIFICATION_TABLE", "verification")
    monkeypatch.setenv("CLIENT_INDEX_TABLE", "clients")
    monkeypatch.setenv("EMAIL_SENDER_ADDRESS", "no-reply@playstand.app")
    monkeypatch.delenv("EMAIL_SENDER_NAME", raising=False)
    monkeypatch.setenv("PLAYER_TOKEN_SECRET", SECRET)
    monkeypatch.setenv("EMAIL_MAX_PER_HOUR", "5")
    monkeypatch.setenv("EMAIL_IP_MAX_PER_HOUR", "3000")
    monkeypatch.setenv("EMAIL_GLOBAL_MAX_PER_HOUR", "20000")
    monkeypatch.setattr(verification, "log", lambda *_: None)
    monkeypatch.setattr(verification, "ClientError", FakeDynamoError)
    monkeypatch.setattr(verification, "BotoCoreError", FakeDynamoError)
    monkeypatch.setattr(assign_mod, "PLAYER_TOKEN_SECRET", SECRET)
    monkeypatch.setattr(participants, "PLAYER_TOKEN_SECRET", SECRET)
    monkeypatch.setattr(assign_mod, "dynamo_r", dynamo)
    monkeypatch.setattr(participants, "dynamo_r", dynamo)
    monkeypatch.setattr(assign_mod, "games_table", dynamo.Table("games"))
    monkeypatch.setattr(assign_mod, "gp_table", dynamo.Table("players"))
    monkeypatch.setattr(participants, "games_table", dynamo.Table("games"))
    monkeypatch.setattr(participants, "gp_table", dynamo.Table("players"))
    monkeypatch.setattr(overview.t1mer.leaderboard, "Key", FakeKeyExpression)
    monkeypatch.setattr(assign_mod, "ClientError", FakeDynamoError)
    monkeypatch.setitem(assign_mod.GAMES, "T1MER", replace(assign_mod.GAMES["T1MER"], assign=lambda _event: {"type": {"T1MER": {}}}))

    monkeypatch.setattr(participants.boto3, "client", lambda service: ses if service == "ses" else MagicMock())
    dynamo.seed("games", {
        "gameId": GAME_ID,
        "ownerUserId": "owner",
        "gameType": "T1MER",
        "isActive": True,
        "maxPlayers": 10,
        "participantFields": {**default_participant_fields("T1MER"),
                              "phone": {"enabled": True, "required": True}},
    })
    return {"dynamo": dynamo, "ses": ses, "invoke": invoke}


def api_event(path, body, ip="203.0.113.8"):
    return {
        "rawPath": f"/v2/public/events/{body.get('gameId', GAME_ID)}/{'sessions' if path == 'join' else path}",
        "requestContext": {"http": {"method": "POST", "sourceIp": ip}},
        "body": json.dumps(body),
    }


def api_call(path, body, ip="203.0.113.8"):
    return public_mod.lambda_handler(api_event(path, body, ip), None)


def response_body(response):
    return json.loads(response["body"])


def request_code(email=EMAIL, game_id=GAME_ID, ip="203.0.113.8", **overrides):
    body = {"gameId": game_id, "email": email, "username": "Player", "phone": "+34612345678", "consent": True, **overrides}
    return api_call("email/request", body, ip)


def sent_code(rig, index=-1):
    text = rig["ses"].sent[index]["Message"]["Body"]["Text"]["Data"]
    return re.search(r"\b(\d{6})\b", text).group(1)


def resume_request(**overrides):
    return api_call("email/request", {
        "mode": "resume", "gameId": GAME_ID, "email": EMAIL, **overrides,
    })


def seed_returning_player(rig, **overrides):
    player = {
        "gameId": GAME_ID, "playerId": 1, "email": EMAIL, "username": "Original", "phone": "+34612345678",
        "verifiedAt": "2026-01-01T00:00:00Z", "verificationMethod": "email-code",
        "validated": True, "validationCode": 1234, "type": {"T1MER": {"score": 99, "timer": 1.0}},
        "profilePicUrl": "https://example.test/profile.png", **overrides,
    }
    rig["dynamo"].seed("players", player)
    rig["dynamo"].seed("verification", {
        "id": identity_id(SECRET, player["gameId"], player["email"]), "playerId": player["playerId"],
    })
    return player


def test_resume_unknown_email_requests_details_without_email_or_personal_data(rig):
    response = resume_request()
    assert response["statusCode"] == 200
    body = response_body(response)
    assert body == {
        "ok": True, "detailsRequired": True, "existingPlayer": False, "knownClient": False,
        "fields": {"username": True, "phone": True, "consent": True, "loyaltyConsent": False},
    }
    assert rig["ses"].sent == []
    assert rig["dynamo"].rows("verification") == []


def test_resume_existing_player_issues_code_and_restores_same_progress(rig):
    player = seed_returning_player(rig)
    response = resume_request(email=" PLAYER@EXAMPLE.COM ")
    assert response["statusCode"] == 200
    body = response_body(response)
    assert set(body) == {"ok", "challengeId", "emailMasked", "expiresAt", "resendAvailableAt"}
    assert "Original" not in json.dumps(body)
    joined = join(rig, body["challengeId"], sent_code(rig))
    assert joined["statusCode"] == 200
    result = response_body(joined)
    assert result["alreadyJoined"] is True
    assert result["assignment"]["playerId"] == 1
    assert result["assignment"]["score"] == 99
    stored = rig["dynamo"].Table("players").get_item(Key={"gameId": GAME_ID, "playerId": 1})["Item"]
    assert stored["username"] == player["username"]
    assert stored["profilePicUrl"] == player["profilePicUrl"]
    assert stored["type"] == player["type"]
    assert len(rig["dynamo"].rows("players")) == 1


def seed_client_profile(rig, owner="owner", **overrides):
    from stand_common import client_index
    rig["dynamo"].seed("clients", {
        "clientId": client_index.client_id(SECRET, owner, EMAIL), "recordKey": client_index.PROFILE_KEY,
        "ownerUserId": owner, "email": EMAIL, "name": "Known", "phone": "+34612345678",
        "participationCount": 1, **overrides,
    })


def test_resume_known_client_of_same_owner_gets_code_without_details(rig):
    seed_client_profile(rig)
    body = response_body(resume_request())
    assert set(body) == {"ok", "challengeId", "emailMasked", "expiresAt", "resendAvailableAt"}
    assert "Known" not in json.dumps(body)
    joined = join(rig, body["challengeId"], sent_code(rig))
    assert joined["statusCode"] == 200
    assert response_body(joined)["alreadyJoined"] is False
    player = rig["dynamo"].rows("players")[0]
    assert (player["username"], player["phone"], player["email"]) == ("Known", "+34612345678", EMAIL)
    assert player["verificationMethod"] == "email-code"


def test_resume_known_client_only_asks_missing_required_fields(rig):
    seed_client_profile(rig, phone=None)
    game = rig["dynamo"].rows("games")[0]
    game["gameType"] = "STACK"
    rig["dynamo"].seed("games", game)
    body = response_body(resume_request())
    assert body["knownClient"] is True and body["existingPlayer"] is False
    assert body["fields"]["username"] is False and body["fields"]["consent"] is False
    assert body["fields"]["phone"] is True
    assert resume_request(username="Other")["statusCode"] == 400
    assert rig["ses"].sent == []
    response = resume_request(phone="+34 612345678")
    assert response["statusCode"] == 200
    join(rig, response_body(response)["challengeId"], sent_code(rig))
    assert rig["dynamo"].rows("players")[0]["username"] == "Known"


def test_resume_ignores_client_profile_from_another_owner(rig):
    seed_client_profile(rig, owner="someone-else")
    body = response_body(resume_request())
    assert body["knownClient"] is False
    assert body["fields"]["username"] is True and body["fields"]["consent"] is True
    assert rig["ses"].sent == []


def test_resume_does_not_reuse_another_games_registration(rig):
    seed_returning_player(rig, gameId="OTHER1")
    response = resume_request()
    assert response_body(response)["existingPlayer"] is False
    assert rig["ses"].sent == []


def test_resume_legacy_player_requires_only_unproven_consent(rig):
    seed_returning_player(rig, verifiedAt=None)
    body = response_body(resume_request())
    assert body["fields"] == {"username": False, "phone": False, "consent": True, "loyaltyConsent": False}
    assert rig["ses"].sent == []
    assert resume_request(consent=False)["statusCode"] == 400
    assert resume_request(consent=True)["statusCode"] == 200
    assert len(rig["ses"].sent) == 1


def test_resume_cannot_replace_existing_identity_fields_or_fabricate_consent(rig):
    seed_returning_player(rig)
    for fields in ({"username": "Attacker"}, {"phone": "+34600000000"}, {"consent": True}):
        response = resume_request(**fields)
        assert response["statusCode"] == 400
        assert response_body(response)["error"] == "UnexpectedResumeField"
    assert rig["ses"].sent == []


def test_resume_fills_missing_name_only_after_code_verification(rig):
    seed_returning_player(rig, username="")
    body = response_body(resume_request())
    assert body["fields"]["username"] is True
    assert body["fields"]["consent"] is False
    response = response_body(resume_request(username="Recovered"))
    assert rig["dynamo"].rows("players")[0]["username"] == ""
    assert join(rig, response["challengeId"], "999999")["statusCode"] == 400
    assert rig["dynamo"].rows("players")[0]["username"] == ""
    result = join(rig, response["challengeId"], sent_code(rig))
    assert result["statusCode"] == 200
    assert rig["dynamo"].rows("players")[0]["username"] == "Recovered"


def test_resume_missing_required_phone_cannot_skip_details(rig):
    seed_returning_player(rig, phone=None)
    game = rig["dynamo"].rows("games")[0]
    game["gameType"] = "STACK"
    rig["dynamo"].seed("games", game)
    body = response_body(resume_request())
    assert body["fields"] == {"username": False, "phone": True, "consent": False, "loyaltyConsent": False}
    assert resume_request(phone="bad")["statusCode"] == 400
    assert rig["ses"].sent == []
    response = resume_request(phone="+34 612345678")
    assert response["statusCode"] == 200
    assert "challengeId" in response_body(response)


def test_resume_retains_cooldown_and_resend_limits(rig, monkeypatch):
    seed_returning_player(rig)
    first = response_body(resume_request())
    limited = resume_request()
    assert limited["statusCode"] == 429
    assert response_body(limited)["error"] == "EmailRateLimited"
    now = verification.time.time()
    monkeypatch.setattr(verification.time, "time", lambda: now + 61)
    second = response_body(resume_request())
    assert second["challengeId"] != first["challengeId"]
    assert len(rig["ses"].sent) == 2
    assert join(rig, first["challengeId"], sent_code(rig, 0))["statusCode"] == 409


@pytest.mark.parametrize("email", ["invalid", "", None, 123])
def test_resume_rejects_invalid_email(rig, email):
    assert resume_request(email=email)["statusCode"] == 400
    assert rig["ses"].sent == []


def test_resume_changed_club_terms_need_explicit_acceptance(rig, monkeypatch):
    from stand_common import kivly_registration
    seed_returning_player(rig, kivly={"membership": {
        "consentVersion": "old-version", "locationId": "location1", "customerId": "customer1",
    }})
    monkeypatch.setattr(kivly_registration, "game_settings", lambda meta: {
        "enabled": True, "consentVersion": "new-version", "locationId": "location1",
    })
    monkeypatch.setattr(verification, "game_settings", kivly_registration.game_settings)
    body = response_body(resume_request())
    assert body["fields"]["loyaltyConsent"] is True
    assert body["fields"]["username"] is False
    assert rig["ses"].sent == []
    assert resume_request(loyaltyConsentVersion="old-version")["statusCode"] == 400
    accepted = resume_request(loyaltyConsentVersion="new-version")
    assert accepted["statusCode"] == 200
    assert "challengeId" in response_body(accepted)


def test_resume_current_club_consent_does_not_need_acceptance_again(rig, monkeypatch):
    seed_returning_player(rig, kivly={"membership": {
        "consentVersion": "current-version", "locationId": "location1", "customerId": "customer1",
    }})
    monkeypatch.setattr(verification, "game_settings", lambda meta: {
        "enabled": True, "consentVersion": "current-version", "locationId": "location1",
    })
    monkeypatch.setattr(verification, "consent_values", lambda meta, values: {
        "loyaltyConsentVersion": values["loyaltyConsentVersion"],
    })
    body = response_body(resume_request())
    assert "challengeId" in body
    assert len(rig["ses"].sent) == 1


def test_resume_delivery_failure_returns_error_not_details_or_access(rig):
    seed_returning_player(rig)
    rig["ses"].exception = FakeDynamoError("MessageRejected")
    response = resume_request()
    assert response["statusCode"] == 502
    assert response_body(response)["error"] == "EmailDeliveryFailed"
    assert rig["invoke"].call_count == 0


def join(rig, challenge_id, code, game_id=GAME_ID):
    return api_call("join", {"gameId": game_id, "challengeId": challenge_id, "code": code})


def test_verification_sender_uses_configured_display_name(rig, monkeypatch):
    monkeypatch.setenv("EMAIL_SENDER_NAME", "Premios España")
    response = request_code()
    assert response["statusCode"] == 200
    sent = rig["ses"].sent[0]
    name, address = parseaddr(sent["Source"])
    assert str(make_header(decode_header(name))) == "Premios España"
    assert address == "no-reply@playstand.app"
    assert sent["Destination"]["ToAddresses"] == [EMAIL]


def test_verification_rejects_invalid_sender_before_creating_challenge(rig, monkeypatch):
    monkeypatch.setenv("EMAIL_SENDER_NAME", "STAND\nBcc: other@example.test")
    response = request_code()
    assert response["statusCode"] == 503
    assert response_body(response)["error"] == "VerificationUnavailable"
    assert rig["ses"].sent == []
    assert rig["dynamo"].rows("verification") == []


@pytest.mark.parametrize("sender", ["contact@playstand.app", "no-reply@playstand.app"])
def test_request_issues_six_digit_code_including_leading_zero_and_needs_no_identity(
    rig, monkeypatch, capsys, sender,
):
    monkeypatch.setenv("EMAIL_SENDER_ADDRESS", sender)
    monkeypatch.setattr(verification.secrets, "randbelow", lambda _limit: 42)
    response = request_code()
    body = response_body(response)

    assert response["statusCode"] == 200
    assert rig["ses"].sent[0]["Source"] == sender
    assert sent_code(rig) == "000042"
    assert len(body["challengeId"]) >= 32
    assert body["emailMasked"] != EMAIL
    assert not {"playerId", "sessionId"} & set(body)
    assert "playerId" not in rig["ses"].sent[0]
    stored = next(
        row for row in rig["dynamo"].rows("verification")
        if row["id"].startswith("challenge:")
    )
    assert not {"playerId", "sessionId"} & set(stored)
    output = capsys.readouterr().out
    assert EMAIL not in output
    assert sent_code(rig) not in output
    assert sent_code(rig) not in json.dumps(body)


@pytest.mark.parametrize(
    ("body_change", "game_change", "expected_status", "expected_error"),
    [
        ({"consent": False}, {}, 400, "ConsentRequired"),
        ({"email": "not-an-email"}, {}, 400, "invalid_email"),
        ({"language": "fr"}, {}, 400, "InvalidLanguage"),
        ({}, {"isActive": False}, 403, "GameInactive"),
        ({}, {"gameType": "UNSUPPORTED"}, 400, "unsupported_game_type"),
    ],
)
def test_request_rejects_invalid_registration_before_sending(
    rig, body_change, game_change, expected_status, expected_error
):
    if game_change:
        game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
        game.update(game_change)
        rig["dynamo"].seed("games", game)
    response = api_call("email/request", {"gameId": GAME_ID, "email": EMAIL, "username": "Player", "phone": "+34612345678", "consent": True, **body_change})
    assert response["statusCode"] == expected_status
    assert response_body(response)["error"] == expected_error
    assert rig["ses"].sent == []
    assert rig["dynamo"].rows("verification") == []


def test_email_registration_ignores_legacy_instagram_participant_field(rig):
    game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
    game.update({
        "playMode": "master", "joinChannel": "instagram",
        "participantFields": {
            "email": {"required": True},
            "instagram": {"required": True},
            "phone": {"required": False},
        },
    })
    rig["dynamo"].seed("games", game)
    response = api_call(
        "email/request",
        {
            "gameId": GAME_ID, "email": EMAIL, "username": "Player",
            "instagram": "@legacy", "consent": True, "phone": "+34612345678",
        },
    )
    assert response["statusCode"] == 200
    assert response_body(response)["ok"] is True
    assert len(rig["ses"].sent) == 1
    challenge = next(
        item for item in rig["dynamo"].rows("verification")
        if item.get("id", "").startswith("challenge:")
    )
    assert challenge["registration"] == {"email": EMAIL, "username": "Player"}


def test_phone_is_bound_to_the_verified_form_not_the_final_join_body(rig):
    game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
    game["participantFields"] = {"phone": {"required": False, "enabled": True}}
    rig["dynamo"].seed("games", game)
    requested = response_body(request_code(phone="+34 612345678", username="Full Name"))
    response = api_call("join", {
        "gameId": GAME_ID, "challengeId": requested["challengeId"], "code": sent_code(rig),
        "phone": "+34 699999999", "username": "Changed Name",
    })
    assert response["statusCode"] == 200
    player = rig["dynamo"].rows("players")[0]
    assert player["phone"] == "+34 612345678"
    assert player["username"] == "Full Name"


@pytest.mark.parametrize("missing", ["sourceIp", "sender"])
def test_request_requires_source_ip_and_configured_sender(rig, monkeypatch, missing):
    if missing == "sender":
        monkeypatch.delenv("EMAIL_SENDER_ADDRESS")
        event = api_event("email/request", {"gameId": GAME_ID, "email": EMAIL, "username": "Player", "phone": "+34612345678", "consent": True})
    else:
        event = api_event("email/request", {"gameId": GAME_ID, "email": EMAIL, "username": "Player", "phone": "+34612345678", "consent": True})
        event["requestContext"]["http"].pop("sourceIp")
    response = public_mod.lambda_handler(event, None)
    assert response["statusCode"] == 503
    assert response_body(response)["error"] == "VerificationUnavailable"
    assert rig["dynamo"].rows("verification") == []
    assert rig["ses"].sent == []


def test_wrong_codes_count_atomically_and_expiry_is_checked_without_ttl_deletion(rig, monkeypatch):
    response = response_body(request_code())
    challenge_id = response["challengeId"]
    for attempt in range(4):
        failed = join(rig, challenge_id, "999999")
        assert failed["statusCode"] == 400
        assert response_body(failed)["error"] == "InvalidVerificationCode"
    exhausted = join(rig, challenge_id, "999999")
    assert exhausted["statusCode"] == 429
    assert response_body(exhausted)["error"] == "VerificationAttemptsExceeded"
    challenge = rig["dynamo"].Table("verification").get_item(
        Key={"id": f"challenge:{challenge_id}"}
    )["Item"]
    assert challenge["attempts"] == 5
    assert join(rig, challenge_id, sent_code(rig))["statusCode"] == 429

    current = [1_700_000_000]
    monkeypatch.setattr(verification.time, "time", lambda: current[0])
    expired = response_body(request_code(email="expired@example.com"))
    current[0] += verification.CODE_TTL + 1
    result = join(rig, expired["challengeId"], sent_code(rig))
    assert result["statusCode"] == 410
    assert response_body(result)["error"] == "VerificationExpired"
    # The challenge remains stored: correctness does not depend on asynchronous TTL cleanup.
    assert rig["dynamo"].Table("verification").get_item(
        Key={"id": f"challenge:{expired['challengeId']}"}
    )["Item"]["expiresAt"] < current[0]


def test_resend_cooldown_supersedes_previous_code_and_email_hourly_quota(rig, monkeypatch):
    clock = [1_700_000_000]
    monkeypatch.setattr(verification.time, "time", lambda: clock[0])
    first = response_body(request_code())
    early = request_code()
    assert early["statusCode"] == 429
    assert response_body(early)["error"] == "EmailRateLimited"

    clock[0] += verification.RESEND_SECONDS
    second = response_body(request_code())
    old = join(rig, first["challengeId"], sent_code(rig, 0))
    assert old["statusCode"] == 409
    assert response_body(old)["error"] == "VerificationSuperseded"
    assert join(rig, second["challengeId"], sent_code(rig, 1))["statusCode"] == 200

    for index in range(3):
        clock[0] += verification.RESEND_SECONDS
        assert request_code()["statusCode"] == 200
    clock[0] += verification.RESEND_SECONDS
    limited = request_code()
    assert limited["statusCode"] == 429
    assert response_body(limited)["error"] == "EmailRateLimited"


@pytest.mark.parametrize(
    ("email_limit", "ip_limit", "global_limit", "second_ip", "expected_success"),
    [
        (5, 1, 10, "203.0.113.8", 1),
        (5, 10, 1, "203.0.113.9", 1),
    ],
)
def test_hourly_ip_and_global_limits_cross_email_addresses(
    rig, monkeypatch, email_limit, ip_limit, global_limit, second_ip, expected_success
):
    monkeypatch.setenv("EMAIL_MAX_PER_HOUR", str(email_limit))
    monkeypatch.setenv("EMAIL_IP_MAX_PER_HOUR", str(ip_limit))
    monkeypatch.setenv("EMAIL_GLOBAL_MAX_PER_HOUR", str(global_limit))
    first = request_code(email="first@example.com")
    second = request_code(email="second@example.com", ip=second_ip)
    assert first["statusCode"] == 200
    assert second["statusCode"] == 429
    assert sum(call["Destination"]["ToAddresses"][0] in ("first@example.com", "second@example.com")
               for call in rig["ses"].sent) == expected_success


def test_concurrent_requests_cannot_overrun_ip_quota(rig, monkeypatch):
    monkeypatch.setenv("EMAIL_IP_MAX_PER_HOUR", "3")
    with ThreadPoolExecutor(max_workers=12) as pool:
        responses = list(pool.map(
            lambda index: request_code(email=f"person{index}@example.com"), range(12)
        ))
    assert sum(response["statusCode"] == 200 for response in responses) == 3
    assert sum(response["statusCode"] == 429 for response in responses) == 9
    assert len(rig["ses"].sent) == 3
    rate = [row for row in rig["dynamo"].rows("verification") if row["id"].startswith("rate:ip:")]
    assert len(rate) == 1 and rate[0]["count"] == 3


def test_concurrent_wrong_codes_stop_at_five_attempts(rig):
    challenge_id = response_body(request_code())["challengeId"]
    with ThreadPoolExecutor(max_workers=20) as pool:
        responses = list(pool.map(lambda _: join(rig, challenge_id, "111111"), range(20)))
    stored = rig["dynamo"].Table("verification").get_item(
        Key={"id": f"challenge:{challenge_id}"}
    )["Item"]
    assert stored["attempts"] == 5
    assert sum(response["statusCode"] == 400 for response in responses) == 4
    assert sum(response["statusCode"] == 429 for response in responses) == 16


@pytest.mark.parametrize("tamper", ["receipt", "email", "game"])
def test_assign_rejects_forged_or_misbound_receipts_before_email_recovery(rig, tamper):
    requested = response_body(request_code())
    challenge_id = requested["challengeId"]
    code = sent_code(rig)
    assert join(rig, challenge_id, code)["statusCode"] == 200
    challenge = rig["dynamo"].Table("verification").get_item(
        Key={"id": f"challenge:{challenge_id}"}
    )["Item"]
    receipt = challenge_id + ".forged" if tamper == "receipt" else (
        challenge_id + "." + verification._digest(
            SECRET, "receipt", f"{challenge_id}:{challenge['binding']}"
        )
    )
    game_id = "DEF456" if tamper == "game" else GAME_ID
    email = "other@example.com" if tamper == "email" else EMAIL
    rig["dynamo"].seed("players", {
        "gameId": game_id, "playerId": 1, "email": email, "type": {"T1MER": {}},
    })
    rig["dynamo"].seed("games", {
        "gameId": game_id, "gameType": "T1MER", "isActive": True,
        "maxPlayers": 10, "participantFields": default_participant_fields("T1MER"),
    })
    monkeypatch = pytest.MonkeyPatch()
    try:
        monkeypatch.setattr(
            assign_mod, "_find_verified_player",
            lambda *_args: pytest.fail("invalid receipt reached existing-player recovery"),
        )
        result = assign_mod.enroll({
            "source": "web", "game_id": game_id, "email": email,
            "username": "Player",
            "phone": "+34612345678",
            "email_verification": receipt,
        })
    finally:
        monkeypatch.undo()
    assert result["ok"] is False
    assert result["reason"] in {"VerificationRequired", "VerificationSuperseded"}


def test_direct_web_assign_without_receipt_cannot_recover_existing_player(rig, monkeypatch):
    rig["dynamo"].seed("players", {
        "gameId": GAME_ID, "playerId": 7, "email": EMAIL, "type": {"T1MER": {}},
    })
    monkeypatch.setattr(
        assign_mod, "_find_verified_player",
        lambda *_args: pytest.fail("unverified request recovered an existing player"),
    )
    result = assign_mod.enroll({
        "source": "web", "game_id": GAME_ID, "email": EMAIL,
        "username": "Player",
        "phone": "+34612345678",
    })
    assert result == {"ok": False, "reason": "VerificationRequired"}
    assert rig["dynamo"].rows("players")[0]["playerId"] == 7


def test_public_join_does_not_accept_email_as_a_verification_bypass(rig):
    rig["dynamo"].seed("players", {
        "gameId": GAME_ID, "playerId": 7, "email": EMAIL, "type": {"T1MER": {}},
    })
    response = api_call("join", {"gameId": GAME_ID, "email": EMAIL})
    assert response["statusCode"] == 403
    assert response_body(response)["error"] == "VerificationRequired"
    assert rig["invoke"].call_count == 0
    assert rig["dynamo"].rows("players")[0]["playerId"] == 7


def test_legacy_optional_email_cannot_bypass_verification(rig):
    game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
    game["participantFields"] = {"email": {"required": False}, "instagram": {"required": False}}
    rig["dynamo"].seed("games", game)
    response = api_call("join", {
        "gameId": GAME_ID, "username": "Player", "instagram": "@legacy", "consent": True,
    })
    assert response["statusCode"] == 403
    assert response_body(response)["error"] == "VerificationRequired"
    assert rig["invoke"].call_count == 0
    assert not rig["dynamo"].rows("players")


def test_verified_join_atomically_creates_player_count_and_identity(rig):
    challenge = response_body(request_code())
    response = join(rig, challenge["challengeId"], sent_code(rig))

    assert response["statusCode"] == 200
    result = response_body(response)
    assert result["ok"] is True
    assert result["playerToken"]
    assert "email_verification" not in result
    invoke_payload = rig["invoke"].call_args_list[0].args[0]
    assert invoke_payload["email_verification"].startswith(challenge["challengeId"] + ".")
    assert invoke_payload["email"] == EMAIL
    player = rig["dynamo"].rows("players")[0]
    assert player["email"] == EMAIL
    assert player["verificationMethod"] == "email-code"
    assert player["verifiedAt"]
    game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
    assert event_runtime.RUNTIME_FIELDS.isdisjoint(game)
    runtime = event_runtime.read(rig["dynamo"], GAME_ID)
    assert runtime["playersCount"] == runtime["lastPlayerId"] == 1
    assert runtime["validatedCount"] == 0
    assert event_runtime.players_by_code(
        rig["dynamo"], rig["dynamo"].Table("players"), GAME_ID, player["validationCode"],
    ) == [player]
    mapping = rig["dynamo"].Table("verification").get_item(
        Key={"id": identity_id(SECRET, GAME_ID, EMAIL)}
    )["Item"]
    assert mapping["playerId"] == player["playerId"]
    record = rig["dynamo"].Table("verification").get_item(
        Key={"id": f"challenge:{challenge['challengeId']}"}
    )["Item"]
    assert record["state"] == "completed"
    assert record["playerId"] == player["playerId"]


@pytest.mark.parametrize("game_type", [
    "LETRAS", "IMPOSTOR",
])
def test_other_web_games_allow_verified_email_join_and_recovery(rig, game_type):
    game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
    game.update(
        gameType=game_type,
        ownerUserId="owner",
        participantFields=default_participant_fields(game_type),
    )
    rig["dynamo"].seed("games", game)

    challenge = response_body(request_code())
    response = join(rig, challenge["challengeId"], sent_code(rig))

    assert response["statusCode"] == 200
    result = response_body(response)
    assert result["ok"] is True
    assert result["assignment"]
    player = rig["dynamo"].rows("players")[0]
    assert player["email"] == EMAIL
    assert player["verificationMethod"] == "email-code"
    assert player["verifiedAt"]
    recovered = player_api._player_response(game, player, GAME_ID, player["playerId"], result["playerToken"])
    assert json.loads(recovered["body"])["assignment"]


@pytest.mark.parametrize("game_type", ["T1MER", "STACK", "EMPAREJA2"])
def test_username_is_bound_persisted_recovered_and_used_for_display(rig, monkeypatch, game_type):
    from stand_common.games.stack import rules as stack

    monkeypatch.setattr(stack.leaderboard, "Key", FakeKeyExpression)
    game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
    game["gameType"] = game_type
    game["participantFields"] = {
        "email": {"required": True}, "instagram": {"required": True},
        "phone": {"required": False, "enabled": True},
    }
    rig["dynamo"].seed("games", game)
    monkeypatch.setitem(assign_mod.GAMES, game_type, replace(assign_mod.GAMES[game_type], assign=lambda _event: {"type": {game_type: {}}}))
    contact = {"phone": "+34 612345678"}
    challenge = response_body(request_code(username="  Ana 🌟  ", **contact))
    record = rig["dynamo"].Table("verification").get_item(
        Key={"id": f"challenge:{challenge['challengeId']}"}
    )["Item"]
    assert record["registration"] == {"email": EMAIL, "username": "Ana 🌟", **contact}
    assert "username" not in challenge

    response = api_call("join", {
        "gameId": GAME_ID, "challengeId": challenge["challengeId"], "code": sent_code(rig),
        "username": "untrusted replacement",
    })
    assert response["statusCode"] == 200
    result = response_body(response)
    player = rig["dynamo"].rows("players")[0]
    assert player["username"] == "Ana 🌟"
    assert "instagramUsername" not in player
    assert "participantPhotoKey" not in player
    name_key = "participantName" if game_type == "EMPAREJA2" else "displayName"
    assert result["assignment"][name_key] == "Ana 🌟"
    invoke_payload = rig["invoke"].call_args_list[0].args[0]
    assert invoke_payload["username"] == "Ana 🌟"
    assert "instagram_username" not in invoke_payload

    recovered = player_api.get_player_state({
        "requestContext": {"http": {"method": "POST"}},
        "body": json.dumps({"gameId": GAME_ID, "playerToken": result["playerToken"]}),
    })
    assert recovered["statusCode"] == 200
    assert response_body(recovered)["assignment"][name_key] == "Ana 🌟"
    retry = join(rig, challenge["challengeId"], sent_code(rig))
    assert response_body(retry)["assignment"][name_key] == "Ana 🌟"
    assert len(rig["dynamo"].rows("players")) == 1

    if game_type in ("T1MER", "STACK"):
        player["type"][game_type].update(score=3, timer=3, attempt={
            "status": "finished", "finishedAt": "2026-10-17T12:00:00Z",
        })
        rig["dynamo"].seed("players", player)
        ranking = overview._t1mer_ranking(GAME_ID) if game_type == "T1MER" else (
            stack.get_ranking(GAME_ID, rig["dynamo"].Table("players"))["results"]
        )
        assert ranking[0]["username"] == "Ana 🌟"


@pytest.mark.parametrize("username", [None, "", "   "])
def test_empty_username_is_rejected_before_sending(rig, username):
    response = request_code(username=username)
    assert response["statusCode"] == 400
    assert response_body(response)["error"] == "missing_username"
    assert rig["ses"].sent == []


def test_new_verified_registration_recovers_existing_name_without_renaming(rig, monkeypatch):
    challenge = response_body(request_code(username="Original"))
    first = response_body(join(rig, challenge["challengeId"], sent_code(rig)))
    later = verification.time.time() + 61
    monkeypatch.setattr(verification.time, "time", lambda: later)
    challenge = response_body(request_code(username="Replacement"))
    recovered = response_body(join(rig, challenge["challengeId"], sent_code(rig)))
    assert recovered["alreadyJoined"] is True
    assert recovered["assignment"]["playerId"] == first["assignment"]["playerId"]
    assert recovered["assignment"]["displayName"] == "Original"
    assert rig["dynamo"].rows("players")[0]["username"] == "Original"


def test_verified_registration_fills_missing_legacy_name_without_new_player(rig):
    seed_returning_player(rig, playerId=7, username="", type={"T1MER": {}})
    challenge = response_body(request_code(username="New registration name"))
    result = response_body(join(rig, challenge["challengeId"], sent_code(rig)))
    assert result["alreadyJoined"] is True
    assert result["assignment"]["displayName"] == "New registration name"
    assert rig["dynamo"].rows("players")[0]["username"] == "New registration name"
    recovered = player_api.get_player_state({
        "requestContext": {"http": {"method": "POST"}},
        "body": json.dumps({"gameId": GAME_ID, "playerToken": result["playerToken"]}),
    })
    assert recovered["statusCode"] == 200
    assert response_body(recovered)["assignment"]["displayName"] == "New registration name"


@pytest.mark.parametrize("username", [123, False, [], {}, "a" * 101, "Ana\x00", "Ana\x85B"])
def test_invalid_username_is_rejected_before_sending(rig, username):
    response = request_code(username=username)
    assert response["statusCode"] == 400
    assert response_body(response)["error"] == "invalid_username"
    assert rig["ses"].sent == []
    assert rig["dynamo"].rows("verification") == []


@pytest.mark.parametrize("username", ["a" * 100, "🌟" * 100, "Ana María"])
def test_valid_username_accepts_unicode_and_length_boundary(rig, username):
    challenge = response_body(request_code(username=username))
    result = response_body(join(rig, challenge["challengeId"], sent_code(rig)))
    assert result["assignment"]["displayName"] == username


@pytest.mark.parametrize("tampered", ["replacement", None])
def test_server_receipt_binds_username_against_assignment_tampering(rig, tampered):
    challenge = response_body(request_code(username="Original"))
    _, receipt = verification.confirm_code(
        rig["dynamo"].Table("verification"), SECRET, GAME_ID, challenge["challengeId"], sent_code(rig),
    )
    result = assign_mod.enroll({
        "source": "web", "game_id": GAME_ID, "email": EMAIL,
        "username": tampered, "email_verification": receipt, "phone": "+34612345678",
    })
    assert result == {"ok": False, "reason": "missing_username" if tampered is None else "VerificationRequired"}
    assert rig["dynamo"].rows("players") == []


def test_same_challenge_retry_is_idempotent_and_preserves_stack_attempts_and_progress(rig, monkeypatch):
    import stand_common.games.stack.rules as stack

    game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
    game["gameType"] = "STACK"
    game["participantFields"] = default_participant_fields("STACK")
    rig["dynamo"].seed("games", game)
    monkeypatch.setitem(assign_mod.GAMES, "STACK", replace(assign_mod.GAMES["STACK"], assign=lambda _event: {
            "type": {"STACK": {"attempts": 0, "progress": {"level": 0, "score": 0}}},
        }))
    monkeypatch.setattr(stack, "public_assignment", lambda *_args: {"score": 0})
    challenge = response_body(request_code(phone="+34 612345678"))
    code = sent_code(rig)
    assert join(rig, challenge["challengeId"], code)["statusCode"] == 200
    player = rig["dynamo"].rows("players")[0]
    player["type"]["STACK"].update(attempts=4, progress={"level": 3, "score": 88})
    rig["dynamo"].seed("players", player)
    before = rig["dynamo"].Table("verification").get_item(
        Key={"id": f"challenge:{challenge['challengeId']}"}
    )["Item"]
    retry = join(rig, challenge["challengeId"], code)
    after = rig["dynamo"].Table("verification").get_item(
        Key={"id": f"challenge:{challenge['challengeId']}"}
    )["Item"]
    assert retry["statusCode"] == 200
    assert response_body(retry)["alreadyJoined"] is True
    assert after["attempts"] == before["attempts"] == 0
    assert after["verifiedAt"] == before["verifiedAt"]
    assert len(rig["dynamo"].rows("players")) == 1
    persisted = rig["dynamo"].Table("players").get_item(
        Key={"gameId": GAME_ID, "playerId": player["playerId"]}
    )["Item"]["type"]["STACK"]
    assert persisted["attempts"] == 4
    assert persisted["progress"] == {"level": 3, "score": 88}
    assert event_runtime.read(rig["dynamo"], GAME_ID)["playersCount"] == 1


def test_new_challenge_recovers_existing_player_after_lost_response(rig, monkeypatch):
    clock = [1_700_000_000]
    monkeypatch.setattr(verification.time, "time", lambda: clock[0])
    first = response_body(request_code())
    assert join(rig, first["challengeId"], sent_code(rig))["statusCode"] == 200
    clock[0] += verification.RESEND_SECONDS
    second = response_body(request_code())
    recovered = join(rig, second["challengeId"], sent_code(rig, 1))

    assert recovered["statusCode"] == 200
    assert response_body(recovered)["alreadyJoined"] is True
    assert len(rig["dynamo"].rows("players")) == 1
    assert event_runtime.read(rig["dynamo"], GAME_ID)["playersCount"] == 1


def test_simultaneous_confirmed_joins_create_at_most_one_player(rig):
    challenge = response_body(request_code())
    event = api_event("join", {
        "gameId": GAME_ID, "challengeId": challenge["challengeId"], "code": sent_code(rig),
    })
    with ThreadPoolExecutor(max_workers=8) as pool:
        responses = list(pool.map(lambda _: public_mod.lambda_handler(event, None), range(8)))

    assert all(response["statusCode"] == 200 for response in responses)
    assert sum(not response_body(response)["alreadyJoined"] for response in responses) == 1
    assert len(rig["dynamo"].rows("players")) == 1
    assert event_runtime.read(rig["dynamo"], GAME_ID)["playersCount"] == 1
    assert len(rig["dynamo"].rows("runtime")) == 2


def test_contending_verified_players_cannot_overbook_the_last_slot(rig):
    db = rig["dynamo"]
    db.seed("games", {**db.rows("games")[0], "maxPlayers": 1})
    table = db.Table("verification")
    for number in (1, 2):
        db.seed("verification", {
            "id": f"challenge:{number}", "verifiedAt": 1, "expiresAt": 9999999999, "attempts": 0,
        })
        db.seed("verification", {"id": f"recipient:{number}", "challengeId": str(number)})

    def enroll(number):
        return assign_mod._put_verified_player(
            table, {"id": f"challenge:{number}", "recipientId": f"recipient:{number}"},
            {"gameId": GAME_ID, "playerId": 1, "email": f"user{number}@example.com", "validationCode": 1000 + number},
            1, "now",
        )

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(enroll, (1, 2))) == ["created", "full"]
    winner, = db.rows("players")
    assert event_runtime.read(db, GAME_ID)["playersCount"] == 1
    assert [r["key"] for r in db.rows("runtime") if "playerId" in r] == [f"CODE#{winner['validationCode']}"]
    assert len(db.rows("verification")) == 5


def test_capacity_failure_rolls_back_player_and_identity_transaction(rig):
    game = rig["dynamo"].Table("games").get_item(Key={"gameId": GAME_ID})["Item"]
    game.update(maxPlayers=1)
    rig["dynamo"].seed("runtime", {
        "gameId": GAME_ID, "key": "RUNTIME", "playersCount": 1, "validatedCount": 0, "lastPlayerId": 1,
    })
    rig["dynamo"].seed("games", game)
    challenge = response_body(request_code())
    response = join(rig, challenge["challengeId"], sent_code(rig))

    assert response["statusCode"] == 403
    assert response_body(response)["error"] == "player_limit_reached"
    assert rig["dynamo"].rows("players") == []
    assert event_runtime.read(rig["dynamo"], GAME_ID)["playersCount"] == 1
    assert len(rig["dynamo"].rows("runtime")) == 1
    assert rig["dynamo"].Table("verification").get_item(
        Key={"id": identity_id(SECRET, GAME_ID, EMAIL)}
    ) == {}


def test_retry_recovers_atomic_join_if_challenge_finalization_fails(rig, monkeypatch):
    challenge = response_body(request_code())
    code = sent_code(rig)
    table = rig["dynamo"].Table("verification")
    original_update = table.update_item
    raised = [False]

    def fail_completion_once(**kwargs):
        if not raised[0] and ":completed" in (kwargs.get("ExpressionAttributeValues") or {}):
            raised[0] = True
            raise RuntimeError("simulated completion write failure")
        return original_update(**kwargs)

    monkeypatch.setattr(table, "update_item", fail_completion_once)
    first = join(rig, challenge["challengeId"], code)
    assert first["statusCode"] != 200
    assert len(rig["dynamo"].rows("players")) == 1
    assert event_runtime.read(rig["dynamo"], GAME_ID)["playersCount"] == 1

    retry = join(rig, challenge["challengeId"], code)
    assert retry["statusCode"] == 200
    assert response_body(retry)["alreadyJoined"] is True
    assert len(rig["dynamo"].rows("players")) == 1
    assert event_runtime.read(rig["dynamo"], GAME_ID)["playersCount"] == 1


def test_ses_failure_is_explicit_and_returns_no_challenge_or_code(rig):
    rig["ses"].exception = FakeDynamoError("MessageRejected")
    response = request_code()
    body = response_body(response)

    assert response["statusCode"] == 502
    assert not body["ok"] and body["error"] == "EmailDeliveryFailed" and body["retryAfter"] == 60
    assert "challengeId" not in body and body["code"] == "EmailDeliveryFailed"
    challenge = next(row for row in rig["dynamo"].rows("verification") if row["id"].startswith("challenge:"))
    assert challenge["state"] == "failed"
    assert len([row for row in rig["dynamo"].rows("verification") if row["id"].startswith("rate:")]) == 3


@pytest.mark.parametrize("signature", ["", "A" * 64, "g" * 64, "0" * 63, "\u00e9" * 64])
def test_malformed_receipt_signatures_are_rejected_not_internal_errors(rig, signature):
    challenge = response_body(request_code())
    result = assign_mod.enroll({
        "source": "web", "game_id": GAME_ID, "email": EMAIL,
        "email_verification": challenge["challengeId"] + "." + signature,
        "phone": "+34612345678",
        "username": "Player",
    })
    assert result == {"ok": False, "reason": "VerificationRequired"}
    assert rig["dynamo"].rows("players") == []


def test_local_enrollment_failure_cannot_return_success(rig):
    challenge = response_body(request_code())
    rig["invoke"].side_effect = RuntimeError("internal")
    response = join(rig, challenge["challengeId"], sent_code(rig))
    assert response["statusCode"] == 500
    assert response_body(response)["code"] == "InternalError"
    assert rig["dynamo"].rows("players") == []


@pytest.mark.parametrize(
    ("game_change", "status", "error"),
    [("inactive", 403, "GameInactive"), ("deleted", 404, "GameNotFound")],
)
def test_game_changes_before_registration_transaction_do_not_consume_capacity(
    rig, monkeypatch, game_change, status, error
):
    challenge = response_body(request_code())
    table = rig["dynamo"].Table("verification")
    transact = table.meta.client.transact_write_items
    game_table = rig["dynamo"].Table("games")
    original_get = game_table.get_item
    reads = []

    def get_game(**kwargs):
        reads.append(kwargs)
        return original_get(**kwargs)

    def change_game_before_commit(TransactItems):
        if any(action.get("ConditionCheck", {}).get("TableName") == "games" for action in TransactItems):
            with rig["dynamo"].lock:
                if game_change == "inactive":
                    game_table.items[(GAME_ID,)]["isActive"] = False
                else:
                    del game_table.items[(GAME_ID,)]
        return transact(TransactItems=TransactItems)

    monkeypatch.setattr(game_table, "get_item", get_game)
    monkeypatch.setattr(table.meta.client, "transact_write_items", change_game_before_commit)
    response = join(rig, challenge["challengeId"], sent_code(rig))
    assert response["statusCode"] == status
    assert response_body(response)["error"] == error
    assert any(read.get("ConsistentRead") is True for read in reads)
    assert rig["dynamo"].rows("players") == []
    assert table.get_item(Key={"id": identity_id(SECRET, GAME_ID, EMAIL)}) == {}
    assert rig["dynamo"].rows("runtime") == []
