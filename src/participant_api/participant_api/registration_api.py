import boto3
from botocore.exceptions import ClientError

from stand_common import client_index, kivly_registration, auto_close as stack_auto_close
from stand_common.games.letras import commands as mobile_gameplay
from stand_common.email_verification import (
    RegistrationError, VerificationError, confirm_code, find_verified_player, registration_values,
    request_code, resume_requirements, verification_table,
)
from stand_common.utils import (
    OPTIONAL_PARTICIPANT_FIELDS, _json_sanitize, _read_json_body, _resp,
    effective_participant_fields, is_valid_email, is_valid_join_code, is_valid_phone, log,
    normalize_email, verify_player_token,
)

from stand_common.game_runtime import enrollment
from stand_common.game_runtime.registry import GAMES
from participant_api import participants


def _reason_to_status(reason: str) -> int:
    return {
        "missing_email": 400,
        "invalid_email": 400,
        "missing_phone": 400,
        "invalid_phone": 400,
        "game_not_found": 404,
        "game_inactive": 403,
        "player_limit_reached": 403,
        "unsupported_game_type": 400,
        "web_join_disabled": 403,
        "GameNotFound": 404,
        "GameInactive": 403,
        "internal_error": 500,
        "put_failed": 500,
        "race_condition_retry_exhausted": 503,
        "VerificationRequired": 403,
        "VerificationExpired": 410,
        "VerificationAttemptsExceeded": 429,
        "VerificationSuperseded": 409,
        "VerificationUsed": 409,
        "VerificationUnavailable": 503,
    }.get(reason, 400)


def _verification_error(error):
    payload = {"ok": False, "error": error.code}
    if error.retry_after is not None:
        payload["retryAfter"] = error.retry_after
    return _resp(error.status, payload)


def _registration_game(game_id):
    if not isinstance(game_id, str) or not is_valid_join_code(game_id):
        raise VerificationError("InvalidGameId", 400)
    meta = participants.get_game(game_id)
    if not meta:
        raise VerificationError("GameNotFound", 404)
    if not meta.get("isActive", True) or stack_auto_close.starts_closed(meta):
        raise VerificationError("GameInactive", 403)
    if (meta.get("gameType") or "").upper() not in GAMES:
        raise VerificationError("unsupported_game_type", 400)
    return meta


def email_request(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    try:
        game_id = body.get("gameId")
        meta = _registration_game(game_id)
        if body.get("mode") == "resume":
            return email_resume(event, body, game_id, meta)
        if body.get("consent") is not True:
            return _resp(400, {"ok": False, "error": "ConsentRequired"})
        values = registration_values(meta, body)
        if "email" not in values:
            return _resp(400, {"ok": False, "error": "EmailNotRequested"})
        language = body.get("language", "es")
        if language not in ("es", "en"):
            return _resp(400, {"ok": False, "error": "InvalidLanguage"})
        request_context = event.get("requestContext") or {}
        source_ip = (request_context.get("http") or {}).get("sourceIp") or (
            request_context.get("identity") or {}
        ).get("sourceIp")
        result = request_code(
            verification_table(participants.dynamo_r), boto3.client("ses"), participants.PLAYER_TOKEN_SECRET,
            game_id, values, source_ip, language,
        )
        return _resp(200, result)
    except RegistrationError as exc:
        return _resp(400, {"ok": False, "error": str(exc)})
    except VerificationError as exc:
        return _verification_error(exc)


def email_resume(event, body, game_id, meta):
    raw_email = body.get("email")
    if not isinstance(raw_email, str):
        return _resp(400, {"ok": False, "error": "invalid_email"})
    email = normalize_email(raw_email)
    if len(email) > 254 or not is_valid_email(email):
        return _resp(400, {"ok": False, "error": "invalid_email"})
    language = body.get("language", "es")
    if language not in ("es", "en"):
        return _resp(400, {"ok": False, "error": "InvalidLanguage"})

    table = verification_table(participants.dynamo_r)
    player = find_verified_player(
        table, participants.gp_table, participants.PLAYER_TOKEN_SECRET, game_id, email,
    )
    profile = None
    if player is None:
        try:
            profile = client_index.find_profile(
                participants.dynamo_r, meta.get("ownerUserId"), email, participants.PLAYER_TOKEN_SECRET,
            )
        except (ClientError, client_index.ClientIndexError) as exc:
            log("email_resume_profile_lookup_failed", {"errorType": type(exc).__name__, "gameId": game_id})
    needed, stored_values, loyalty_version = resume_requirements(meta, player, profile)
    participant_fields = effective_participant_fields(meta)
    collectable = {
        name: needed.get(name, False) or (
            participant_fields[name]["enabled"] and name not in stored_values
        ) for name in ("phone", *OPTIONAL_PARTICIPANT_FIELDS)
    }
    supplied_fields = {
        "username": needed["username"],
        "phone": collectable["phone"],
        "consent": needed["consent"],
        "loyaltyConsentVersion": needed["loyaltyConsent"],
        **{name: collectable[name] for name in OPTIONAL_PARTICIPANT_FIELDS},
    }
    allowed = {"gameId", "email", "mode", "language"}
    allowed.update(name for name, required in supplied_fields.items() if required)
    unexpected = set(body) - allowed
    if unexpected:
        return _resp(400, {"ok": False, "error": "UnexpectedResumeField"})
    if needed["consent"] and "consent" in body and body["consent"] is not True:
        return _resp(400, {"ok": False, "error": "ConsentRequired"})
    if needed["loyaltyConsent"] and "loyaltyConsentVersion" in body:
        if body["loyaltyConsentVersion"] != loyalty_version:
            return _resp(400, {"ok": False, "error": "KivlyConsentRequired"})

    candidate = {"email": email, **stored_values}
    for field in ("username", "phone", *OPTIONAL_PARTICIPANT_FIELDS):
        if (needed.get(field) or collectable.get(field)) and field in body:
            candidate[field] = body[field]
    if "phone" in candidate and candidate["phone"] and not is_valid_phone(candidate["phone"]):
        raise RegistrationError("invalid_phone")
    if needed["loyaltyConsent"] and body.get("loyaltyConsentVersion") == loyalty_version:
        candidate["loyaltyConsentVersion"] = loyalty_version
    pending = {
        "username": needed["username"] and "username" not in body,
        "phone": needed["phone"] and "phone" not in body,
        "consent": needed["consent"] and body.get("consent") is not True,
        "loyaltyConsent": needed["loyaltyConsent"] and
                          body.get("loyaltyConsentVersion") != loyalty_version,
        **{name: needed.get(name, False) and name not in body for name in OPTIONAL_PARTICIPANT_FIELDS},
    }
    if any(pending.values()):
        return _resp(200, {
            "ok": True,
            "detailsRequired": True,
            "fields": needed,
            "existingPlayer": player is not None,
            "knownClient": profile is not None,
            **({"loyaltyConsentVersion": loyalty_version}
               if pending["loyaltyConsent"] else {}),
        })

    values = registration_values(meta, candidate)
    resume = None
    if player:
        resume = {
            "playerId": int(player["playerId"]),
            "fields": [field for field in ("username", "phone", *OPTIONAL_PARTICIPANT_FIELDS)
                       if (needed.get(field) or collectable.get(field)) and values.get(field)],
        }
    request_context = event.get("requestContext") or {}
    source_ip = (request_context.get("http") or {}).get("sourceIp") or (
        request_context.get("identity") or {}
    ).get("sourceIp")
    result = request_code(
        table, boto3.client("ses"), participants.PLAYER_TOKEN_SECRET, game_id, values,
        source_ip, language, resume=resume,
    )
    return _resp(200, result)


def join(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})

    try:
        game_id = body.get("gameId")
        meta = _registration_game(game_id)
        record, receipt = confirm_code(
            verification_table(participants.dynamo_r), participants.PLAYER_TOKEN_SECRET, game_id,
            body.get("challengeId"), body.get("code"),
        )
        values = registration_values(meta, record["registration"])
        if values != record["registration"]:
            raise VerificationError("VerificationSuperseded", 409)
        result = enrollment.assign_web(
            game_id, values["email"], values.get("phone"),
            verification=receipt, username=values["username"],
            profile_fields={name: values[name] for name in OPTIONAL_PARTICIPANT_FIELDS if name in values},
            **({"loyalty_consent_version": values["loyaltyConsentVersion"]}
               if "loyaltyConsentVersion" in values else {}),
        )
    except RegistrationError as exc:
        return _resp(400, {"ok": False, "error": str(exc)})
    except VerificationError as exc:
        return _verification_error(exc)
    if not result.get("ok"):
        status = result.get("status") if (result.get("reason") or "").startswith("Kivly") else None
        return _resp(status if type(status) is int and 400 <= status <= 599 else _reason_to_status(result.get("reason", "")), {
            **result, "ok": False, "error": result.get("reason", "JoinFailed"),
        })

    assignment = result.get("assignment")
    player_token = result.get("playerToken")
    claims = verify_player_token(player_token, participants.PLAYER_TOKEN_SECRET) if isinstance(player_token, str) else None
    if isinstance(assignment, dict) and claims:
        player = participants.get_player(claims["gameId"], claims["playerId"])
        if player:
            kivly_registration.require_player(participants.dynamo_r, meta, player)
            if meta.get("gameType") in mobile_gameplay.TYPES:
                assignment = mobile_gameplay.assignment(meta, player)
            assignment["profilePicUrl"] = participants.player_profile_pic_url(player)
            assignment.setdefault("participantName", participants.player_display_label(player))

    return _resp(200, _json_sanitize({
        "ok": True,
        "gameId": game_id,
        "gameType": result.get("gameType"),
        "playerToken": result.get("playerToken"),
        "assignment": assignment,
        "alreadyJoined": bool(result.get("already_joined")),
    }))
