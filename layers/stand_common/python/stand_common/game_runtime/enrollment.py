import os
import re
import secrets
import time
from datetime import datetime, timezone
from decimal import Decimal

from stand_common.game_runtime.registry import GAMES
from stand_common.game_runtime.initialization import assign_generic

import boto3
from botocore.exceptions import ClientError
from stand_common.utils import (
    log, _json_sanitize, _iso_now, issue_player_token, GAME_MUTABLE_CONDITION,
    OPTIONAL_PARTICIPANT_FIELDS,
)
from stand_common.email_verification import (
    VerificationError, RegistrationError, registration_values, verification_table,
    require_verified_registration, complete_registration, identity_id,
    _profile_value,
    resume_requirements,
    find_verified_player,
)
from stand_common import event_runtime, kivly_registration, kivly_participation, client_index
from stand_common.games.t1mer import rules as t1mer

# ========= ENV VARS =========
GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-events")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-players")
PLAYER_TOKEN_SECRET = os.environ.get("PLAYER_TOKEN_SECRET", "stand-dev-player-token-v1")

# ========= AWS =========
dynamo_r = boto3.resource("dynamodb")

games_table = dynamo_r.Table(GAMES_TABLE)
gp_table = dynamo_r.Table(GAMEPLAYER_TABLE)


def _get_game_meta(game_id: str) -> dict | None:
    resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
    return kivly_registration.apply_account_settings(dynamo_r, resp.get("Item"))

def _empareja2_web_assignment(player: dict) -> dict:
    from stand_common.games.empareja2.assignment import _character_image_url
    blob = (player.get("type") or {}).get("EMPAREJA2") or {}
    cname = blob.get("characterName")
    partner = blob.get("partnerCharacterName")
    code = player.get("validationCode")
    return {
        "playerId": player.get("playerId"),
        "characterId": blob.get("characterId"),
        "characterName": cname,
        "partnerCharacterName": partner,
        "characterImageUrl": (_character_image_url(cname, blob["characterImageKey"])
                              if blob.get("characterImageKey") else _character_image_url(cname)) if cname else None,
        "partnerCharacterImageUrl": (_character_image_url(partner, blob["partnerCharacterImageKey"])
                                     if blob.get("partnerCharacterImageKey") else _character_image_url(partner)) if partner else None,
        "validationCode": int(code) if isinstance(code, Decimal) else code,
        "validated": bool(player.get("validated")),
    }


def _web_display_name(player: dict) -> str:
    display = (player.get("username") or "").strip()
    if not display:
        email = (player.get("email") or "").strip()
        display = email.split("@", 1)[0] if email else f"Jugador {player.get('playerId', '')}"
    return display


def _web_assignment(game_type: str, player: dict) -> dict:
    if game_type == "RULETA":
        from stand_common.games.ruleta.commands import public_assignment
        return public_assignment(player, _web_display_name(player))
    if game_type == "EMPAREJA2":
        return _empareja2_web_assignment(player)
    plugin = GAMES[game_type]
    if plugin.projection:
        return plugin.projection(player, gp_table, None)
    if game_type == "T1MER":
        return t1mer.public_assignment(player, _web_display_name(player))
    return {"playerId": player["playerId"], "validationCode": player.get("validationCode"),
            "validated": bool(player.get("validated")), "displayName": _web_display_name(player)}


def _web_player_token(player: dict, game_id: str) -> str:
    pid = player.get("playerId")
    return issue_player_token(game_id, int(pid), PLAYER_TOKEN_SECRET)


def _verified_email(event, game_id, values):
    receipt = event.get("email_verification")
    if not isinstance(receipt, str):
        raise VerificationError("VerificationRequired", 403)
    table = verification_table(dynamo_r)
    record = require_verified_registration(table, PLAYER_TOKEN_SECRET, game_id, values, receipt)
    return table, record


def _find_verified_player(table, game_id, email):
    return find_verified_player(table, gp_table, PLAYER_TOKEN_SECRET, game_id, email)


def _apply_resume_fields(existing, values, resume):
    if not resume:
        return
    if int(existing.get("playerId", -1)) != int(resume.get("playerId", -2)):
        raise VerificationError("VerificationSuperseded", 409)
    allowed = {"username", "phone", *OPTIONAL_PARTICIPANT_FIELDS}
    fields = resume.get("fields")
    if not isinstance(fields, list) or any(field not in allowed for field in fields):
        raise VerificationError("VerificationUnavailable", 503)
    for field in fields:
        value = values.get(field)
        if not isinstance(value, str) or not value:
            raise VerificationError("VerificationUnavailable", 503)
        old = existing.get(field)
        if field == "username":
            current_valid = (isinstance(old, str) and bool(old.strip()) and len(old.strip()) <= 100
                             and not re.search(r"[\x00-\x1f\x7f-\x9f]", old.strip()))
        elif field == "phone":
            current_valid = kivly_registration.is_valid_phone(old)
        else:
            try:
                current_valid = bool(_profile_value(field, old))
            except RegistrationError:
                current_valid = False
        if current_valid:
            continue
        name = f"#{field}"
        values_by_name = {":new": value}
        if field in existing:
            condition = f"attribute_exists(playerId) AND {name} = :old"
            values_by_name[":old"] = old
        else:
            condition = f"attribute_exists(playerId) AND attribute_not_exists({name})"
        gp_table.update_item(
            Key={"gameId": existing["gameId"], "playerId": int(existing["playerId"])},
            UpdateExpression=f"SET {name} = :new",
            ConditionExpression=condition,
            ExpressionAttributeNames={name: field},
            ExpressionAttributeValues=values_by_name,
        )
        existing[field] = value


def _complete_required_fields(meta, existing, values, verified_record):
    needed, _, _ = resume_requirements(meta, existing)
    resume = verified_record.get("resume")
    if not resume:
        resume = {
            "playerId": existing["playerId"],
            "fields": [name for name in ("username", "phone", *OPTIONAL_PARTICIPANT_FIELDS)
                       if needed.get(name)],
        }
    existing.setdefault("gameId", meta["gameId"])
    _apply_resume_fields(existing, values, resume)
    _, trusted, _ = resume_requirements(meta, existing)
    registration_values(meta, {"email": existing["email"], **trusted, **{
        name: value for name, value in values.items() if name == "loyaltyConsentVersion"
    }})


def _complete_verified_player(table, record, player):
    game_id = player["gameId"]
    player_id = player["playerId"]
    verified_at = datetime.fromtimestamp(int(record["verifiedAt"]), timezone.utc).isoformat().replace("+00:00", "Z")
    gp_table.update_item(
        Key={"gameId": game_id, "playerId": int(player_id)},
        UpdateExpression="SET verifiedAt = if_not_exists(verifiedAt, :at), verificationMethod = :method",
        ConditionExpression="attribute_exists(playerId)",
        ExpressionAttributeValues={":at": verified_at, ":method": "email-code"},
    )
    complete_registration(table, record, player_id)
    return {
        **player,
        "verifiedAt": player.get("verifiedAt") or verified_at,
        "verificationMethod": "email-code",
    }


def _existing_web_response(table, record, game_id, game_type, player, owner_id):
    player = _complete_verified_player(table, record, player)
    client_index.index_player(dynamo_r, owner_id, game_id, player, PLAYER_TOKEN_SECRET)
    return _json_sanitize({
        "ok": True, "created_new": False, "already_joined": True,
        "gameId": game_id, "gameType": game_type,
        "playerToken": _web_player_token(player, game_id),
        "assignment": _web_assignment(game_type, player),
    })


def _put_verified_player(table, record, player, max_players, now):
    """Commit identity, player, capacity and validation code together."""
    game_id = player["gameId"]
    challenge_id = record["id"].split(":", 1)[1]
    capacity = "maxPlayers = :max"
    if max_players == 9999:
        capacity = f"(attribute_not_exists(maxPlayers) OR {capacity})"
    transactions = [
        {"ConditionCheck": {
            "TableName": games_table.name, "Key": {"gameId": game_id},
            "ConditionExpression": (
                GAME_MUTABLE_CONDITION + " AND attribute_not_exists(deletionStartedAt)"
                " AND (attribute_not_exists(isActive) OR isActive = :active)"
                f" AND (attribute_not_exists(lifecycleState) OR lifecycleState = :open) AND {capacity}"
            ),
            "ExpressionAttributeValues": {":max": max_players, ":active": True, ":open": "active"},
        }},
        {"Put": {
            "TableName": gp_table.name, "Item": player,
            "ConditionExpression": "attribute_not_exists(playerId)",
        }},
        {"Put": {
            "TableName": table.name,
            "Item": {"id": identity_id(PLAYER_TOKEN_SECRET, game_id, player["email"]), "playerId": player["playerId"]},
            "ConditionExpression": "attribute_not_exists(id)",
        }},
        {"ConditionCheck": {
            "TableName": table.name, "Key": {"id": record["recipientId"]},
            "ConditionExpression": "challengeId = :cid",
            "ExpressionAttributeValues": {":cid": challenge_id},
        }},
        {"ConditionCheck": {
            "TableName": table.name, "Key": {"id": record["id"]},
            "ConditionExpression": "attribute_exists(verifiedAt) AND expiresAt > :now AND attempts < :max",
            "ExpressionAttributeValues": {":now": int(time.time()), ":max": 5},
        }},
        *event_runtime.join_actions(player, max_players, now),
    ]
    membership = (player.get("kivly") or {}).get("membership")
    if membership:
        transactions.append({"Put": {
            "TableName": os.environ["KIVLY_REGISTRATION_TABLE"],
            "Item": kivly_participation.claim_item(game_id, player["playerId"], membership),
            "ConditionExpression": "attribute_not_exists(id)",
        }})
    try:
        table.meta.client.transact_write_items(TransactItems=transactions)
    except ClientError as exc:
        response = exc.response
        if response.get("Error", {}).get("Code") == "TransactionCanceledException":
            reasons = response.get("CancellationReasons") or []
            failed = {index for index, reason in enumerate(reasons) if reason.get("Code") == "ConditionalCheckFailed"}
            if 3 in failed:
                raise VerificationError("VerificationSuperseded", 409) from exc
            if 4 in failed:
                raise VerificationError("VerificationExpired", 410) from exc
            if 2 in failed:
                return "exists"
            if 7 in failed:
                return "identity_exists"
            if 0 in failed:
                current = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
                if not current:
                    raise VerificationError("GameNotFound", 404) from exc
                if (not current.get("isActive", True) or current.get("lifecycleState", "active") != "active"
                        or any(key in current for key in ("archivedAt", "deletedAt", "deletionStartedAt"))):
                    raise VerificationError("GameInactive", 403) from exc
                raise VerificationError("GameChanged", 409) from exc
            if 5 in failed and int(event_runtime.read(dynamo_r, game_id)["playersCount"]) >= max_players:
                return "full"
            if 6 in failed:
                return "code_collision"
            if 1 in failed or 5 in failed or any(reason.get("Code") == "TransactionConflict" for reason in reasons):
                return "collision"
        raise
    return "created"


def _handle_web_assign(event: dict) -> dict:
    game_id = (event or {}).get("game_id", "").strip()

    if not game_id:
        return {"ok": False, "reason": "missing_game_id"}

    meta = _get_game_meta(game_id)
    if not meta:
        return {"ok": False, "reason": "game_not_found"}
    if not meta.get("isActive", True):
        return {"ok": False, "reason": "game_inactive"}

    game_type = (meta.get("gameType") or "UNKNOWN").upper()
    if game_type not in GAMES:
        return {"ok": False, "reason": "unsupported_game_type", "gameType": game_type}
    try:
        values = registration_values(meta, event)
    except RegistrationError as exc:
        return {"ok": False, "reason": str(exc)}
    email = values["email"]
    phone = values.get("phone")
    username = values.get("username")

    verified_table, verified_record = _verified_email(event, game_id, values)
    existing = _find_verified_player(verified_table, game_id, email)
    max_players_raw = meta.get("maxPlayers") or 9999
    max_players = int(max_players_raw)
    membership = kivly_registration.ensure_membership(dynamo_r, meta, values)
    if membership:
        linked = kivly_participation.existing_player(dynamo_r, game_id, membership)
        if existing and linked and int(existing["playerId"]) != int(linked["playerId"]):
            raise kivly_registration.RegistrationError("KivlyIdentityConflict", 409)
        if linked:
            existing = linked
        if existing:
            old_membership = (existing.get("kivly") or {}).get("membership") or {}
            old_id = old_membership.get("customerId")
            if (old_id and old_id != "pending-reconciliation"
                    and old_id != membership["customerId"]):
                raise kivly_registration.RegistrationError("KivlyIdentityConflict", 409)
            kivly_participation.require_joinable(existing)
    if existing:
        try:
            _complete_required_fields(meta, existing, values, verified_record)
        except RegistrationError as exc:
            return {"ok": False, "reason": str(exc)}
        if membership:
            kivly_participation.bind_existing_player(dynamo_r, existing, membership)
            kivly_participation.require_unique_player(
                dynamo_r, {**existing, "kivly": {**(existing.get("kivly") or {}), "membership": membership}},
            )
        return _existing_web_response(
            verified_table, verified_record, game_id, game_type, existing, meta["ownerUserId"],
        )

    now = _iso_now()
    code = 1000 + secrets.randbelow(9000)
    for _ in range(6):
        runtime = event_runtime.read(dynamo_r, game_id)
        new_pid = int(runtime["lastPlayerId"]) + 1
        base_item = {
            "gameId": game_id,
            "playerId": new_pid,
            "joinedAt": now,
            "validated": False,
            "validationCode": code,
            "email": email,
            "verifiedAt": datetime.fromtimestamp(
                int(verified_record["verifiedAt"]), timezone.utc,
            ).isoformat().replace("+00:00", "Z"),
            "verificationMethod": "email-code",
        }
        if phone:
            base_item["phone"] = phone
        if username:
            base_item["username"] = username
        for field in OPTIONAL_PARTICIPANT_FIELDS:
            if field in values:
                base_item[field] = values[field]
        if membership:
            base_item["kivly"] = {"membership": membership}

        assigner = GAMES[game_type].assign or assign_generic
        base_item["gameVersion"] = GAMES[game_type].version
        patch = assigner({
            "gameId": game_id,
            "playerId": new_pid,
            "gameType": game_type,
            "gameMeta": meta,
            "now": now,
            "dynamo_r": dynamo_r,
            "log_fn": log,
            "validationCode": base_item["validationCode"],
        })
        if patch:
            base_item.update(patch)
        t = base_item.get("type") or {}
        for blob in t.values():
            if isinstance(blob, dict):
                blob["raffleEligible"] = os.environ.get("RAFFLE_ASYNC_ENABLED") == "true"

        outcome = _put_verified_player(verified_table, verified_record, base_item, max_players, now)
        if outcome == "collision":
            continue
        if outcome == "code_collision":
            code = event_runtime.available_code(dynamo_r, game_id)
            if code is None:
                return {"ok": False, "reason": "validation_code_limit_reached"}
            continue
        if outcome == "full":
            return {"ok": False, "reason": "player_limit_reached", "maxPlayers": max_players}
        if outcome in ("exists", "identity_exists"):
            # Another confirmation won the same identity; recover it without reserving another slot.
            winner = (kivly_participation.existing_player(dynamo_r, game_id, membership)
                      if outcome == "identity_exists" else
                      _find_verified_player(verified_table, game_id, email))
            if not winner:
                raise VerificationError("VerificationUnavailable", 503)
            if membership:
                previous_membership = (winner.get("kivly") or {}).get("membership") or {}
                if (previous_membership.get("customerId")
                        not in (None, "pending-reconciliation", membership["customerId"])):
                    raise kivly_registration.RegistrationError("KivlyIdentityConflict", 409)
                kivly_participation.require_joinable(winner)
                kivly_participation.bind_existing_player(dynamo_r, winner, membership)
                kivly_participation.require_unique_player(
                    dynamo_r, {**winner, "kivly": {**(winner.get("kivly") or {}), "membership": membership}},
                )
            _complete_required_fields(meta, winner, values, verified_record)
            return _existing_web_response(
                verified_table, verified_record, game_id, game_type, winner, meta["ownerUserId"],
            )
        client_index.index_player(dynamo_r, meta["ownerUserId"], game_id, base_item, PLAYER_TOKEN_SECRET)
        complete_registration(verified_table, verified_record, new_pid)
        log("assign_web_ok", {"gameId": game_id, "playerId": new_pid, "gameType": game_type})
        return _json_sanitize({
            "ok": True,
            "created_new": True,
            "gameId": game_id,
            "gameType": game_type,
            "playerToken": _web_player_token(base_item, game_id),
            "assignment": _web_assignment(game_type, base_item),
        })

    return {"ok": False, "reason": "race_condition_retry_exhausted"}


def enroll(event: dict) -> dict:
    try:
        source = ((event or {}).get("source") or "").strip().lower()
        if source == "web":
            return _handle_web_assign(event)
        return {"ok": False, "reason": "unsupported_source"}
    except VerificationError as e:
        return {"ok": False, "reason": e.code}
    except RegistrationError as e:
        return {"ok": False, "reason": str(e)}
    except (kivly_registration.RegistrationError, kivly_registration.KivlyError) as exc:
        status, payload = kivly_registration.error_response(exc)
        return {**payload, "reason": payload["error"], "status": status}
    except Exception as e:
        log("assign_internal_error", {"errorType": type(e).__name__})
        return {"ok": False, "reason": "internal_error"}


def assign_web(game_id: str, email: str | None, phone: str | None = None,
               verification: str | None = None, username: str | None = None,
               loyalty_consent_version: str | None = None,
               profile_fields: dict | None = None) -> dict:
    payload = {
        "source": "web",
        "game_id": game_id,
        "email": email,
        "phone": phone,
    }
    if verification:
        payload["email_verification"] = verification
    if username:
        payload["username"] = username
    if loyalty_consent_version:
        payload["loyaltyConsentVersion"] = loyalty_consent_version
    if profile_fields:
        payload.update(profile_fields)
    return enroll(payload)
