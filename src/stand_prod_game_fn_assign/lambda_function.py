import os
import re
import secrets
import time
from datetime import datetime, timezone
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError
from boto3.dynamodb.conditions import Key
from stand_common.utils import (
    log, _json_sanitize, _iso_now, normalize_email, issue_player_token, GAME_MUTABLE_CONDITION,
    OPTIONAL_PARTICIPANT_FIELDS,
)
from stand_common.email_verification import (
    VerificationError, RegistrationError, registration_values, verification_table,
    require_verified_registration, complete_registration, identity_id,
    _profile_value,
    resume_requirements,
    find_existing_player_by_email, find_verified_player,
)
from stand_common import game_access, kivly_registration, kivly_participation, client_index

# ========= ENV VARS =========
GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-game-table")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-gameplayer-table")
PLAYER_TOKEN_SECRET = os.environ.get("PLAYER_TOKEN_SECRET", "stand-dev-player-token-v1")

# ========= AWS =========
dynamo_r = boto3.resource("dynamodb")

games_table = dynamo_r.Table(GAMES_TABLE)
gp_table = dynamo_r.Table(GAMEPLAYER_TABLE)

class ValidationCodeExhausted(Exception):
    pass


def _ensure_validation_code_registry(game_id: str) -> int:
    game = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
    if not game:
        raise ValueError("Game not found while allocating validation code")
    if game.get("validationCodesInitialized"):
        return int(game.get("validationCodeOffset", 0))

    used_codes = {}
    last = None
    while True:
        kwargs = {
            "KeyConditionExpression": Key("gameId").eq(game_id),
            "ProjectionExpression": "gameId, playerId, validationCode",
            "ConsistentRead": True,
        }
        if last:
            kwargs["ExclusiveStartKey"] = last
        response = gp_table.query(**kwargs)
        for player in response.get("Items") or []:
            code = player.get("validationCode")
            if code is not None:
                used_codes[str(int(code))] = True
        last = response.get("LastEvaluatedKey")
        if not last:
            break

    try:
        games_table.update_item(
            Key={"gameId": game_id},
            UpdateExpression=(
                "SET validationCodes = :codes, validationCodesInitialized = :ready, "
                "validationCodeCounter = if_not_exists(validationCodeCounter, :zero), "
                "validationCodeOffset = if_not_exists(validationCodeOffset, :offset)"
            ),
            ExpressionAttributeValues={
                ":codes": used_codes,
                ":ready": True,
                ":zero": 0,
                ":offset": secrets.randbelow(9000),
            },
            ConditionExpression="attribute_not_exists(validationCodesInitialized)",
        )
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
            raise
    initialized = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item") or {}
    if not initialized.get("validationCodesInitialized"):
        raise RuntimeError("Validation code registry initialization failed")
    return int(initialized.get("validationCodeOffset", 0))


def _code4(game_id: str) -> int:
    offset = _ensure_validation_code_registry(game_id)
    for _ in range(9000):
        try:
            response = games_table.update_item(
                Key={"gameId": game_id},
                UpdateExpression="SET validationCodeCounter = validationCodeCounter + :one",
                ExpressionAttributeValues={":one": 1},
                ConditionExpression=GAME_MUTABLE_CONDITION,
                ReturnValues="UPDATED_NEW",
            )
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise RuntimeError("Game unavailable while allocating validation code") from e
            raise

        counter = int(response["Attributes"]["validationCodeCounter"])
        candidate = 1000 + ((offset + counter - 1) % 9000)
        try:
            games_table.update_item(
                Key={"gameId": game_id},
                UpdateExpression="SET #codes.#code = :used",
                ExpressionAttributeNames={"#codes": "validationCodes", "#code": str(candidate)},
                ExpressionAttributeValues={":used": True},
                ConditionExpression="attribute_exists(gameId) AND attribute_not_exists(#codes.#code)",
            )
            return candidate
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
                raise
    raise ValidationCodeExhausted


def _release_validation_code(game_id: str, code: int) -> None:
    games_table.update_item(
        Key={"gameId": game_id},
        UpdateExpression="REMOVE #codes.#code",
        ExpressionAttributeNames={"#codes": "validationCodes", "#code": str(code)},
        ConditionExpression="attribute_exists(#codes.#code)",
    )

def _get_game_meta(game_id: str) -> dict | None:
    resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
    return kivly_registration.apply_account_settings(dynamo_r, resp.get("Item"))

def _ensure_game_counters(game_id: str):
    """
    Inicializa counters si no existen. Idempotente (compat con games antiguos).
    """
    games_table.update_item(
        Key={"gameId": game_id},
        UpdateExpression=(
            "SET playersCount = if_not_exists(playersCount, :z), "
            "validatedCount = if_not_exists(validatedCount, :z)"
        ),
        ExpressionAttributeValues={":z": 0},
        ConditionExpression=GAME_MUTABLE_CONDITION,
    )

def _reserve_player_slot(game_id: str, max_players: int, now_iso: str) -> bool:
    """
    Incrementa playersCount de forma atómica SOLO si no excede maxPlayers.
    Devuelve True si reserva OK, False si límite alcanzado.
    """
    try:
        games_table.update_item(
            Key={"gameId": game_id},
            UpdateExpression="ADD playersCount :one SET lastJoinAt = :now, updatedAt = :now",
            ConditionExpression=GAME_MUTABLE_CONDITION + " AND (attribute_not_exists(playersCount) OR playersCount < :max)",
            ExpressionAttributeValues={":one": 1, ":now": now_iso, ":max": int(max_players)},
        )
        return True
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return False
        raise

def _rollback_player_slot(game_id: str, now_iso: str):
    """
    Rollback best-effort del contador si algo falla tras reservar plaza.
    """
    games_table.update_item(
        Key={"gameId": game_id},
        UpdateExpression="ADD playersCount :neg SET updatedAt = :now",
        ExpressionAttributeValues={":neg": -1, ":now": now_iso},
        ConditionExpression=GAME_MUTABLE_CONDITION,
    )


def _get_last_player_id(game_id: str) -> int:
    """
    Query the highest existing ID and retain the high-water mark after removals.
    """
    resp = gp_table.query(
        KeyConditionExpression=Key("gameId").eq(game_id),
        ProjectionExpression="playerId",
        ScanIndexForward=False,
        Limit=1,
        ConsistentRead=True,
    )
    items = resp.get("Items") or []
    latest_id = int(items[0]["playerId"]) if items else 0
    game = games_table.get_item(
        Key={"gameId": game_id},
        ProjectionExpression="lastPlayerId",
        ConsistentRead=True,
    ).get("Item") or {}
    return max(latest_id, int(game.get("lastPlayerId", 0)))


def _put_player(item: dict) -> None:
    # Conditional protects races on playerId within same partition
    gp_table.put_item(
        Item=item,
        ConditionExpression="attribute_not_exists(playerId)",
    )




# ========= Assigners registry =========
# Import here (not top) to avoid circular imports
from assigners.empareja2 import assign_empareja2
from assigners.generic import assign_generic
from assigners.l3tras import assign_l3tras

ASSIGNERS = {
    "EMPAREJA2": assign_empareja2,
    "L3TRAS": assign_l3tras,
}


def _find_existing_player_by_email(game_id: str, email: str) -> dict | None:
    return find_existing_player_by_email(gp_table, game_id, email, Key)


WEB_ASSIGN_GAME_TYPES = frozenset(game_access.GAME_ACCESS_CAPABILITIES)


def _empareja2_web_assignment(player: dict) -> dict:
    from assigners.empareja2 import _character_image_url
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


def _t1mer_web_assignment(player: dict) -> dict:
    code = player.get("validationCode")
    display = (player.get("username") or "").strip()
    if not display:
        email = (player.get("email") or "").strip()
        display = email.split("@", 1)[0] if email else f"Jugador {player.get('playerId', '')}"
    blob = (player.get("type") or {}).get("T1MER") or {}
    score_raw = blob.get("score")
    timer_raw = blob.get("timer")
    out = {
        "playerId": player.get("playerId"),
        "displayName": display,
        "validationCode": int(code) if isinstance(code, Decimal) else code,
        "validated": bool(player.get("validated")),
    }
    if score_raw is not None:
        out["score"] = int(score_raw) if not isinstance(score_raw, Decimal) else int(score_raw)
    if timer_raw is not None:
        out["timer"] = float(timer_raw) if not isinstance(timer_raw, Decimal) else float(timer_raw)
    return out


def _web_assignment(game_type: str, player: dict) -> dict:
    if game_type == "RULETA":
        from stand_common.ruleta_gameplay import public_assignment
        return public_assignment(player, _t1mer_web_assignment(player)["displayName"])
    if game_type == "EMPAREJA2":
        return _empareja2_web_assignment(player)
    if game_type == "STACK":
        from stand_common.stack import public_assignment
        return public_assignment(player, gp_table)
    if game_type == "BASKET":
        from stand_common.basket import public_assignment
        return public_assignment(player, gp_table)
    if game_type == "DRIVE":
        from stand_common.drive import public_assignment
        return public_assignment(player, gp_table)
    return _t1mer_web_assignment(player)


def _web_player_token(player: dict, game_id: str) -> str:
    pid = player.get("playerId")
    return issue_player_token(game_id, int(pid) if not isinstance(pid, Decimal) else int(pid), PLAYER_TOKEN_SECRET)


def _verified_email(event, game_id, values):
    receipt = event.get("email_verification")
    if not isinstance(receipt, str):
        raise VerificationError("VerificationRequired", 403)
    table = verification_table(dynamo_r)
    record = require_verified_registration(table, PLAYER_TOKEN_SECRET, game_id, values, receipt)
    return table, record


def _find_verified_player(table, game_id, email):
    return find_verified_player(
        table, gp_table, PLAYER_TOKEN_SECRET, game_id, email, Key,
        legacy_lookup=lambda: _find_existing_player_by_email(game_id, email),
    )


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
    """Commit identity, player and capacity together; a lost response is safely recoverable."""
    game_id = player["gameId"]
    challenge_id = record["id"].split(":", 1)[1]
    transactions = [
        {"Update": {
            "TableName": games_table.name, "Key": {"gameId": game_id},
            "UpdateExpression": "SET lastJoinAt = :now, updatedAt = :now ADD playersCount :one",
            "ConditionExpression": (
                "attribute_exists(gameId) AND (attribute_not_exists(playersCount) OR playersCount < :max) "
                "AND (attribute_not_exists(isActive) OR isActive = :active)"
            ),
            "ExpressionAttributeValues": {":now": now, ":one": 1, ":max": max_players, ":active": True},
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
    except Exception as exc:
        response = getattr(exc, "response", {})
        if response.get("Error", {}).get("Code") == "TransactionCanceledException":
            reasons = response.get("CancellationReasons") or []
            failed = {index for index, reason in enumerate(reasons) if reason.get("Code") == "ConditionalCheckFailed"}
            if 3 in failed:
                raise VerificationError("VerificationSuperseded", 409) from exc
            if 4 in failed:
                raise VerificationError("VerificationExpired", 410) from exc
            if 2 in failed:
                return "exists"
            if 5 in failed:
                return "identity_exists"
            if 0 in failed:
                current = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
                if not current:
                    raise VerificationError("GameNotFound", 404) from exc
                if not current.get("isActive", True):
                    raise VerificationError("GameInactive", 403) from exc
                return "full"
            if 1 in failed:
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
    if game_type not in WEB_ASSIGN_GAME_TYPES:
        return {"ok": False, "reason": "unsupported_game_type", "gameType": game_type}
    try:
        values = registration_values(meta, event)
    except RegistrationError as exc:
        return {"ok": False, "reason": str(exc)}
    email = values.get("email", "")
    phone = values.get("phone")
    username = values.get("username")

    verified_table, verified_record = _verified_email(event, game_id, values) if email else (None, None)
    existing = _find_verified_player(verified_table, game_id, email) if email else None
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
    if not existing and int(meta.get("playersCount", 0)) >= max_players:
        return {"ok": False, "reason": "player_limit_reached", "maxPlayers": max_players}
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
    if not email:
        try:
            _ensure_game_counters(game_id)
        except Exception as e:
            log("assign_ensure_counters_failed", {"error": repr(e), "gameId": game_id})
        if not _reserve_player_slot(game_id, max_players, now):
            return {"ok": False, "reason": "player_limit_reached", "maxPlayers": max_players}

    for _ in range(6):
        new_pid = int(_get_last_player_id(game_id)) + 1
        try:
            code = _code4(game_id)
        except ValidationCodeExhausted:
            if not email:
                _rollback_player_slot(game_id, now)
            return {"ok": False, "reason": "validation_code_limit_reached"}
        base_item = {
            "gameId": game_id,
            "playerId": new_pid,
            "joinedAt": now,
            "validated": False,
            "validationCode": code,
        }
        if email:
            base_item["email"] = email
            base_item["verifiedAt"] = datetime.fromtimestamp(
                int(verified_record["verifiedAt"]), timezone.utc,
            ).isoformat().replace("+00:00", "Z")
            base_item["verificationMethod"] = "email-code"
        if phone:
            base_item["phone"] = phone
        if username:
            base_item["username"] = username
        for field in OPTIONAL_PARTICIPANT_FIELDS:
            if field in values:
                base_item[field] = values[field]
        if membership:
            base_item["kivly"] = {"membership": membership}

        assigner = ASSIGNERS.get(game_type, assign_generic)
        try:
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
        except RuntimeError:
            _release_validation_code(game_id, code)
            if not email:
                try:
                    _rollback_player_slot(game_id, now)
                except Exception as re:
                    log("assign_playersCount_rollback_failed", {"error": repr(re), "gameId": game_id})
            raise
        if patch:
            base_item.update(patch)
        t = base_item.get("type") or {}
        for blob in t.values():
            if isinstance(blob, dict):
                blob["raffleEligible"] = False

        try:
            if email:
                outcome = _put_verified_player(verified_table, verified_record, base_item, max_players, now)
                if outcome == "collision":
                    _release_validation_code(game_id, code)
                    continue
                if outcome == "full":
                    _release_validation_code(game_id, code)
                    return {"ok": False, "reason": "player_limit_reached", "maxPlayers": max_players}
                if outcome in ("exists", "identity_exists"):
                    _release_validation_code(game_id, code)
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
                    if membership:
                        kivly_participation.bind_existing_player(dynamo_r, winner, membership)
                        kivly_participation.require_unique_player(
                            dynamo_r, {**winner, "kivly": {**(winner.get("kivly") or {}), "membership": membership}},
                        )
                    _complete_required_fields(meta, winner, values, verified_record)
                    return _existing_web_response(
                        verified_table, verified_record, game_id, game_type, winner, meta["ownerUserId"],
                    )
                client_index.index_player(
                    dynamo_r, meta["ownerUserId"], game_id, base_item, PLAYER_TOKEN_SECRET,
                )
                complete_registration(verified_table, verified_record, new_pid)
            else:
                _put_player(base_item)
            log("assign_web_ok", {"gameId": game_id, "playerId": new_pid, "gameType": game_type})
            return _json_sanitize({
                "ok": True,
                "created_new": True,
                "gameId": game_id,
                "gameType": game_type,
                "playerToken": _web_player_token(base_item, game_id),
                "assignment": _web_assignment(game_type, base_item),
            })
        except ClientError as e:
            if email:
                raise
            if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
                _release_validation_code(game_id, code)
                continue
            if not email:
                try:
                    _rollback_player_slot(game_id, now)
                except Exception as re:
                    log("assign_playersCount_rollback_failed", {"error": repr(re), "gameId": game_id})
            return {"ok": False, "reason": "put_failed", "detail": str(e)}

    if not email:
        try:
            _rollback_player_slot(game_id, now)
        except Exception as re:
            log("assign_playersCount_rollback_failed", {"error": repr(re), "gameId": game_id})
    return {"ok": False, "reason": "race_condition_retry_exhausted"}


def lambda_handler(event, context):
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
        return {"ok": False, "reason": "internal_error", "detail": repr(e)}
