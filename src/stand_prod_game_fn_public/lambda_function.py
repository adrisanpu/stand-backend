import os
import json
import re
import uuid
import base64
from decimal import Decimal

import boto3
from stand_common.stack import (
    game_config as stack_game_config,
    public_assignment as stack_public_assignment,
    response_status as stack_response_status,
    get_ranking as stack_ranking,
)
from stand_common import basket as basket_rules
from stand_common import drive as drive_rules
from botocore.exceptions import BotoCoreError, ClientError
from boto3.dynamodb.conditions import Key
from stand_common.utils import (
    GAME_MUTABLE_CONDITION,
    log,
    _resp,
    _read_json_body,
    _json_sanitize,
    _get_http_method,
    _iso_now,
    verify_player_token,
    issue_prize_token,
    verify_prize_token,
    mask_email,
    web_participant_fields,
    effective_participant_fields,
    is_valid_join_code,
    issue_player_token,
    get_game_type_blob,
    is_valid_email,
    is_valid_phone,
    normalize_email,
    OPTIONAL_PARTICIPANT_FIELDS,
)
from stand_common import game_access
from stand_common.game_access import resolve_game_access
from stand_common.email_verification import (
    VerificationError, RegistrationError, registration_values, verification_table,
    request_code, confirm_code, find_verified_player, resume_requirements,
)
from stand_common.prizes import serialize_prize_catalog
from stand_common.ruleta import game_config as ruleta_game_config, public_config as ruleta_public_config
from stand_common.ruleta_gameplay import (
    RuletaSpinError,
    public_assignment as ruleta_assignment,
    spin as ruleta_spin,
)
from stand_common import kivly_registration, kivly_rewards, stack_auto_close, stack_prizes, wallet_passes
from stand_common import client_index, empareja2_catalog, game_forms, game_lifecycle, mobile_gameplay
from stand_common.letras_word import letras_public_config

GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-game-table")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-gameplayer-table")
CATALOG_TABLE = os.environ.get("CATALOG_TABLE", "stand-prod-catalog-table")
EMPAREJA2_CATALOG_ID = os.environ.get("EMPAREJA2_CATALOG_ID", "EMPAREJA2#CHARACTERS#v1")
EMPAREJA2_PUBLIC_CATALOG_MAX_LIMIT = 12
EMPAREJA2_PUBLIC_CATALOG_DEFAULT_LIMIT = 6
ASSIGN_LAMBDA = os.environ.get("ASSIGN_LAMBDA", "")
VALIDATE_LAMBDA = os.environ.get("VALIDATE_LAMBDA", "")
SCORE_LAMBDA = os.environ.get("SCORE_LAMBDA", "")
PLAYER_TOKEN_SECRET = os.environ.get("PLAYER_TOKEN_SECRET", "stand-dev-player-token-v1")
PARTICIPANT_PHOTO_MAX_SIZE = 5 * 1024 * 1024
PARTICIPANT_PHOTO_TYPES = {
    "image/jpeg": ("jpg", b"\xff\xd8\xff"),
    "image/png": ("png", b"\x89PNG\r\n\x1a\n"),
    "image/webp": ("webp", b"RIFF"),
}

dynamo_r = boto3.resource("dynamodb")
lambda_client = boto3.client("lambda")
games_table = dynamo_r.Table(GAMES_TABLE)
gp_table = dynamo_r.Table(GAMEPLAYER_TABLE)
catalog_table = dynamo_r.Table(CATALOG_TABLE)


def _get_path(event):
    return (
        event.get("rawPath")
        or event.get("path")
        or event.get("requestContext", {}).get("http", {}).get("path")
        or ""
    )


def _as_int(x) -> int:
    if isinstance(x, Decimal):
        return int(x)
    try:
        return int(x)
    except Exception:
        return 0


def _player_display_label(player: dict) -> str:
    username = (player.get("username") or "").strip()
    if username:
        return username
    email = (player.get("email") or "").strip()
    if email:
        return mask_email(email)
    return f"Jugador {player.get('playerId', '')}"


def _player_profile_pic_url(player: dict) -> str | None:
    photo_key = player.get("participantPhotoKey")
    if photo_key:
        bucket = os.environ.get("USER_MEDIA_BUCKET")
        if not bucket:
            raise RuntimeError("Missing USER_MEDIA_BUCKET for participant photo")
        return boto3.client("s3").generate_presigned_url(
            "get_object", Params={"Bucket": bucket, "Key": photo_key}, ExpiresIn=3600,
        )
    return None


def _get_game(game_id: str) -> dict | None:
    resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
    item = resp.get("Item")
    if item and (item.get("deletedAt") or item.get("deletionStartedAt")):
        return None
    return kivly_registration.apply_account_settings(dynamo_r, item)


def _public_prize_catalog(meta: dict):
    if "prizeCatalog" not in meta:
        return None
    catalog = meta["prizeCatalog"]
    shared_catalog = []
    if isinstance(catalog, dict) and meta.get("ownerUserId") and any(
        isinstance(prize, dict) and prize.get("sharedPrizeId")
        for prize in catalog.values()
    ):
        user = dynamo_r.Table(os.environ["USERS_TABLE"]).get_item(
            Key={"userId": meta["ownerUserId"]}, ProjectionExpression="sharedPrizeCatalog",
        ).get("Item") or {}
        shared_catalog = user.get("sharedPrizeCatalog") or []
    return serialize_prize_catalog(
        catalog,
        meta.get("ownerUserId") or "",
        meta.get("gameId") or "",
        os.environ.get("USER_MEDIA_BUCKET", ""),
        boto3.client("s3").generate_presigned_url,
        shared_catalog=shared_catalog,
    )


def _is_mobile_play(meta: dict) -> bool:
    return resolve_game_access(meta)["playMode"] == "mobile"


def _public_join_url(game_id: str, join_channel: str) -> str:
    """QR/link target for supported games."""
    return f"/play/{game_id}"


def _as_float(x) -> float | None:
    if isinstance(x, Decimal):
        return float(x)
    try:
        return float(x)
    except Exception:
        return None


def _t1mer_ranking(game_id: str, limit: int = 10) -> list[dict]:
    """Inline ranking for public display (same rules as games.t1mer.get_ranking)."""
    if limit <= 0:
        limit = 10
    if limit > 100:
        limit = 100
    items = []
    last = None
    while True:
        kwargs = {"KeyConditionExpression": Key("gameId").eq(game_id)}
        if last:
            kwargs["ExclusiveStartKey"] = last
        resp = gp_table.query(**kwargs)
        items.extend(resp.get("Items") or [])
        last = resp.get("LastEvaluatedKey")
        if not last:
            break
    ranking = []
    for it in items:
        pid = _as_int(it.get("playerId"))
        if pid <= 0:
            continue
        tb = (it.get("type") or {}).get("T1MER") or {}
        score_f = _as_float(tb.get("score"))
        timer_f = _as_float(tb.get("timer"))
        if score_f is None or timer_f is None:
            continue
        ranking.append({
            "playerId": pid,
            "username": _player_display_label(it),
            "profilePicUrl": _player_profile_pic_url(it),
            "timer": timer_f,
            "score": score_f,
        })
    ranking.sort(key=lambda x: x["score"])
    ranking = ranking[:limit]
    for idx, entry in enumerate(ranking, start=1):
        entry["rank"] = idx
    return ranking


def _client_appearance(game: dict) -> dict:
    result = {"clientLogoUrl": None, "appearance": {"colors": None, "themeMode": "dark"}}
    owner = game.get("ownerUserId")
    bucket = os.environ.get("USER_MEDIA_BUCKET")
    if not owner:
        return result
    user = dynamo_r.Table(os.environ["USERS_TABLE"]).get_item(
        Key={"userId": owner}, ProjectionExpression="media",
    ).get("Item") or {}
    media = user.get("media") or {}
    result["appearance"] = media.get("appearance") or result["appearance"]
    logo = media.get("logo") or {}
    selected = logo.get("selectedId")
    if not selected:
        return result
    item = next((item for item in logo.get("items", []) if item.get("id") == selected), None)
    key = item.get("key") if item else None
    if not key or not key.startswith(f"users/{owner}/logos/"):
        log("public_client_logo_invalid", {"gameId": game.get("gameId")})
        return result
    if not bucket:
        raise ValueError("Missing USER_MEDIA_BUCKET for selected client logo")
    result["clientLogoUrl"] = boto3.client("s3").generate_presigned_url(
        "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600,
    )
    return result


def _handle_get_game(event):
    params = event.get("queryStringParameters") or {}
    game_id = (params.get("gameId") or "").strip()
    if not game_id or not is_valid_join_code(game_id):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})

    item = _get_game(game_id)
    if not item:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    closed_stack = (item.get("gameType") in ("STACK", "DRIVE") and "stackPrizeProgram" in item
                    and item.get("stackPrizeState") in ("closing", "closed"))
    if not item.get("isActive", True) and not closed_stack and not item.get("lifecycleState"):
        return _resp(403, {"ok": False, "error": "GameInactive"})

    game_type = (item.get("gameType") or "").upper()
    try:
        configured_fields = effective_participant_fields(item)
    except ValueError:
        return _resp(400, {"ok": False, "error": "InvalidParticipantFields"})
    pf = {name: value for name, value in configured_fields.items() if name != "instagram"}
    recent = item.get("recentPairs") or []
    if not isinstance(recent, list):
        recent = []
    access = resolve_game_access(item)

    payload = {
        "ok": True,
        "gameId": game_id,
        "gameName": item.get("gameName"),
        "gameType": item.get("gameType"),
        "isActive": bool(item.get("isActive", True)),
        **({"lifecycleState": item["lifecycleState"]} if item.get("lifecycleState") else {}),
        "playMode": access["playMode"],
        "joinChannel": access["joinChannel"],
        "participantFields": pf,
        "playerCount": _as_int(item.get("playersCount")),
        "validatedCount": _as_int(item.get("validatedCount")),
        "recentPairs": recent[-10:],
        "joinUrl": _public_join_url(game_id, access["joinChannel"]),
        **game_forms.public_config(item),
    }
    try:
        loyalty = kivly_registration.game_settings(item)
    except (kivly_registration.RegistrationError, kivly_registration.KivlyError) as exc:
        status, error = kivly_registration.error_response(exc)
        return _resp(status, error)
    if loyalty["enabled"]:
        payload["loyalty"] = {key: loyalty[key] for key in (
            "clubName", "privacyUrl", "termsUrl", "consentVersion",
        )}
    if "prizeCatalog" in item:
        payload["prizeCatalog"] = _public_prize_catalog(item)
    if game_type == "T1MER":
        payload["ranking"] = _t1mer_ranking(game_id, 10)
    elif game_type in ("STACK", "BASKET", "DRIVE"):
        if game_type == "STACK":
            try:
                payload["stackConfig"] = stack_game_config(item)
            except ValueError:
                return _resp(400, {"ok": False, "error": "InvalidStackConfig"})
        elif game_type == "BASKET":
            try:
                payload["basketConfig"] = basket_rules.game_config(item)
            except ValueError:
                return _resp(400, {"ok": False, "error": "InvalidBasketConfig"})
            payload["basketStartSnapshot"] = True
            payload["basketFinishSupported"] = True
        else:
            try:
                payload["driveConfig"] = drive_rules.game_config(item)
            except ValueError:
                return _resp(400, {"ok": False, "error": "InvalidDriveConfig"})
            payload["driveStartSnapshot"] = True
            payload["driveFinishSupported"] = True
        payload["ranking"] = stack_ranking(
            game_id, gp_table, 10, profile_pic_url_fn=_player_profile_pic_url, game_type=game_type,
        )["results"]
        if game_type == "STACK":
            payload["stackStartSnapshot"] = True
            payload["stackFinishSupported"] = True
        if "stackPrizeProgram" in item:
            payload["prizeCatalog"] = {}
            payload["stackPrizeState"] = item.get("stackPrizeState", "open")
            payload["stackPrizeRules"] = stack_prizes.promotional_rules(item)
            closes_at = stack_auto_close.scheduled_at(item)
            if closes_at is not None:
                payload["stackAutoCloseAt"] = closes_at
            from stand_common import instagram
            ig_promo = instagram.public_game_instagram(item)
            if ig_promo:
                payload["instagram"] = ig_promo
        reward = item.get("kivlyReward")
        if reward and item.get("ownerUserId"):
            reward = kivly_rewards.configured_reward(
                item, kivly_registration.connection(dynamo_r, item["ownerUserId"]),
            )
        if loyalty["enabled"] and reward:
            payload["kivlyReward"] = {"name": reward["name"]}
    if game_type == "RULETA":
        try:
            payload["ruletaConfig"] = ruleta_public_config(ruleta_game_config(item))
        except ValueError:
            return _resp(400, {"ok": False, "error": "InvalidRuletaConfig"})
    if game_type == "LETRAS":
        payload["letrasConfig"] = letras_public_config(item)
    if game_type in {"EMPAREJA2", "T1MER", "STACK", "RULETA", "DRIVE", "LETRAS"}:
        payload.update(_client_appearance(item))

    return _resp(200, _json_sanitize(payload))


def _invoke_assign_web(game_id: str, email: str | None, phone: str | None = None,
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
    resp = lambda_client.invoke(
        FunctionName=ASSIGN_LAMBDA,
        InvocationType="RequestResponse",
        Payload=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
    )
    if resp.get("FunctionError"):
        raise RuntimeError("Assignment Lambda failed")
    raw = resp.get("Payload").read().decode("utf-8")
    result = json.loads(raw) if raw else None
    if not isinstance(result, dict) or not isinstance(result.get("ok"), bool):
        raise RuntimeError("Invalid assignment response")
    return result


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
    meta = _get_game(game_id)
    if not meta:
        raise VerificationError("GameNotFound", 404)
    if not meta.get("isActive", True) or stack_auto_close.starts_closed(meta):
        raise VerificationError("GameInactive", 403)
    if (meta.get("gameType") or "").upper() not in game_access.GAME_ACCESS_CAPABILITIES:
        raise VerificationError("unsupported_game_type", 400)
    return meta


def _handle_email_request(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    try:
        game_id = body.get("gameId")
        meta = _registration_game(game_id)
        if body.get("mode") == "resume":
            return _handle_email_resume(event, body, game_id, meta)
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
            verification_table(dynamo_r), boto3.client("ses"), PLAYER_TOKEN_SECRET,
            game_id, values, source_ip, language,
        )
        return _resp(200, result)
    except RegistrationError as exc:
        return _resp(400, {"ok": False, "error": str(exc)})
    except VerificationError as exc:
        return _verification_error(exc)


def _handle_email_resume(event, body, game_id, meta):
    raw_email = body.get("email")
    if not isinstance(raw_email, str):
        return _resp(400, {"ok": False, "error": "invalid_email"})
    email = normalize_email(raw_email)
    if len(email) > 254 or not is_valid_email(email):
        return _resp(400, {"ok": False, "error": "invalid_email"})
    language = body.get("language", "es")
    if language not in ("es", "en"):
        return _resp(400, {"ok": False, "error": "InvalidLanguage"})

    table = verification_table(dynamo_r)
    player = find_verified_player(
        table, gp_table, PLAYER_TOKEN_SECRET, game_id, email, Key,
    )
    profile = None
    if player is None:
        try:
            profile = client_index.find_profile(
                dynamo_r, meta.get("ownerUserId"), email, PLAYER_TOKEN_SECRET,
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
        table, boto3.client("ses"), PLAYER_TOKEN_SECRET, game_id, values,
        source_ip, language, resume=resume,
    )
    return _resp(200, result)


def _handle_join(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})

    if not ASSIGN_LAMBDA:
        return _resp(500, {"ok": False, "error": "AssignNotConfigured"})

    try:
        game_id = body.get("gameId")
        meta = _registration_game(game_id)
        record, receipt = confirm_code(
            verification_table(dynamo_r), PLAYER_TOKEN_SECRET, game_id,
            body.get("challengeId"), body.get("code"),
        )
        values = registration_values(meta, record["registration"])
        if values != record["registration"]:
            raise VerificationError("VerificationSuperseded", 409)
        result = _invoke_assign_web(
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
    claims = verify_player_token(player_token, PLAYER_TOKEN_SECRET) if isinstance(player_token, str) else None
    if isinstance(assignment, dict) and claims:
        player = _get_player(claims["gameId"], claims["playerId"])
        if player:
            kivly_registration.require_player(dynamo_r, meta, player)
            if meta.get("gameType") in mobile_gameplay.TYPES:
                assignment = mobile_gameplay.assignment(meta, player)
            assignment["profilePicUrl"] = _player_profile_pic_url(player)
            assignment.setdefault("participantName", _player_display_label(player))

    return _resp(200, _json_sanitize({
        "ok": True,
        "gameId": game_id,
        "gameType": result.get("gameType"),
        "playerToken": result.get("playerToken"),
        "assignment": assignment,
        "alreadyJoined": bool(result.get("already_joined")),
    }))


def _get_player(game_id: str, player_id: int) -> dict | None:
    resp = gp_table.get_item(Key={"gameId": game_id, "playerId": int(player_id)}, ConsistentRead=True)
    return resp.get("Item")


def _invoke_validate(game_id: str, codes: list[str]) -> dict:
    event = {
        "requestContext": {"http": {"method": "POST"}},
        "body": json.dumps({"gameId": game_id, "codes": codes}, ensure_ascii=False),
    }
    resp = lambda_client.invoke(
        FunctionName=VALIDATE_LAMBDA,
        InvocationType="RequestResponse",
        Payload=json.dumps(event, ensure_ascii=False).encode("utf-8"),
    )
    raw = resp.get("Payload").read().decode("utf-8")
    outer = json.loads(raw) if raw else {}
    body = outer.get("body")
    if isinstance(body, str):
        try:
            return json.loads(body)
        except Exception:
            return {"valid": False, "error": "BadValidateResponse"}
    return outer


def _append_recent_pair(game_id: str, players: list[dict], validated_at: str):
  try:
      labels = []
      names = []
      for p in players or []:
          pid = p.get("playerId")
          full = _get_player(game_id, int(pid)) if pid is not None else None
          labels.append(_player_display_label(full or p))
          names.append(p.get("characterName") or "")
      entry = {
          "label": " & ".join(labels) if labels else "Pareja validada",
          "characterNames": names,
          "validatedAt": validated_at,
      }
      games_table.update_item(
          Key={"gameId": game_id},
          UpdateExpression="SET recentPairs = list_append(if_not_exists(recentPairs, :empty), :entry), updatedAt = :now",
          ExpressionAttributeValues={":empty": [], ":entry": [entry], ":now": validated_at},
          ConditionExpression=GAME_MUTABLE_CONDITION,
      )
  except ClientError as e:
      log("public_recent_pair_failed", {"error": str(e), "gameId": game_id})


def _handle_validate(event):
    body = _read_json_body(event)
    if body is None:
        return _resp(400, {"valid": False, "error": "InvalidJson"})

    game_id = (body.get("gameId") or "").strip()
    player_token = (body.get("playerToken") or "").strip()
    codes_raw = body.get("codes") or []
    codes = [str(c).strip() for c in codes_raw if str(c).strip()]

    if not game_id or len(codes) != 2:
        return _resp(400, {"valid": False, "error": "BadRequest"})
    if not player_token or not VALIDATE_LAMBDA:
        return _resp(400, {"valid": False, "error": "MissingPlayerToken"})

    claims = verify_player_token(player_token, PLAYER_TOKEN_SECRET)
    if not claims or claims.get("gameId") != game_id:
        return _resp(403, {"valid": False, "error": "InvalidPlayerToken"})

    meta = _get_game(game_id)
    if not meta:
        return _resp(404, {"valid": False, "error": "GameNotFound"})
    if not meta.get("isActive", True):
        return _resp(403, {"valid": False, "error": "GameInactive"})
    # Participant-side validation is a mobile-only action; operator validation is unaffected.
    if not _is_mobile_play(meta):
        return _resp(403, {"valid": False, "error": "MobilePlayDisabled"})
    if meta.get("gameType") in mobile_gameplay.TYPES:
        return _resp(400, {"valid": False, "error": "UseParticipantPlayAction"})

    player = _get_player(game_id, claims["playerId"])
    if not player:
        return _resp(403, {"valid": False, "error": "PlayerNotFound"})
    game_forms.require(meta, player, "after_registration")

    own_code = str(player.get("validationCode", "")).strip()
    if own_code not in codes:
        return _resp(403, {"valid": False, "error": "MustIncludeOwnCode", "message": "Debes incluir tu propio código."})

    result = _invoke_validate(game_id, codes)
    if result.get("valid"):
        _append_recent_pair(game_id, result.get("players") or [], _iso_now())
    return _resp(200, _json_sanitize(result))


def _empareja2_catalog_items():
    items = []
    kwargs = {
        "KeyConditionExpression": Key("catalogId").eq(EMPAREJA2_CATALOG_ID),
        "ProjectionExpression": "pairId, pairGroupId, pairNumericId, characterId, characterName, imageKey",
        "ConsistentRead": True,
    }
    while True:
        resp = catalog_table.query(**kwargs)
        items.extend(resp.get("Items") or [])
        lek = resp.get("LastEvaluatedKey")
        if not lek:
            break
        kwargs["ExclusiveStartKey"] = lek
    return items


def _parse_bounded_int_param(raw, default: int, minimum: int, maximum: int | None = None) -> int | None:
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return None
    if value < minimum:
        return None
    if maximum is not None and value > maximum:
        return maximum
    return value


def _handle_public_empareja2_catalog(event):
    params = event.get("queryStringParameters") or {}
    game_id = (params.get("gameId") or "").strip()
    if not game_id or not is_valid_join_code(game_id):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})

    offset = _parse_bounded_int_param(params.get("offset"), 0, 0)
    limit = _parse_bounded_int_param(
        params.get("limit"),
        EMPAREJA2_PUBLIC_CATALOG_DEFAULT_LIMIT,
        1,
        EMPAREJA2_PUBLIC_CATALOG_MAX_LIMIT,
    )
    if offset is None or limit is None:
        return _resp(400, {"ok": False, "error": "InvalidPagination"})

    item = _get_game(game_id)
    if not item:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not item.get("isActive", True) and not item.get("lifecycleState"):
        return _resp(403, {"ok": False, "error": "GameInactive"})
    if (item.get("gameType") or "").upper() != "EMPAREJA2":
        return _resp(400, {"ok": False, "error": "InvalidGameType"})

    grouped = [
        items
        for _group, items in empareja2_catalog.group_items(_empareja2_catalog_items())
        if len(items) >= 2
    ]

    empareja2_blob = (item.get("type") or {}).get("EMPAREJA2") or {}
    num_pairs = empareja2_blob.get("numPairs")
    if (
        num_pairs is not None
        and not isinstance(num_pairs, bool)
        and isinstance(num_pairs, (int, Decimal))
        and (not isinstance(num_pairs, Decimal) or num_pairs.is_finite())
        and num_pairs >= 1
        and num_pairs == int(num_pairs)
    ):
        grouped = grouped[:min(int(num_pairs), len(grouped))]

    total = len(grouped)
    window = grouped[offset:offset + limit]
    bucket = os.environ.get("CHAR_BUCKET", "")
    ttl = max(60, min(900, int(os.environ.get("CHAR_URL_TTL", "120"))))
    s3 = boto3.client("s3") if bucket else None

    pairs = []
    for pair_items in window:
        ordered = sorted(
            pair_items,
            key=lambda entry: (empareja2_catalog.character_id(entry) or 0, str(entry.get("characterName") or "")),
        )[:2]
        characters = []
        for entry in ordered:
            name = (entry.get("characterName") or "").strip() or "Personaje"
            key = entry.get("imageKey") or f"{name}.png"
            image_url = None
            if s3 and bucket:
                try:
                    image_url = s3.generate_presigned_url(
                        "get_object",
                        Params={"Bucket": bucket, "Key": key},
                        ExpiresIn=ttl,
                    )
                except (ClientError, BotoCoreError, ValueError) as exc:
                    log("public_catalog_image_url_error", {"error": str(exc)})
            characters.append({"name": name, "imageUrl": image_url})
        pairs.append({"characters": characters})

    return _resp(200, {
        "ok": True,
        "pairs": pairs,
        "total": total,
        "offset": offset,
        "limit": limit,
        "hasMore": offset + len(pairs) < total,
        "expiresIn": ttl,
    })


def _empareja2_assignment_from_player(player: dict) -> dict | None:
    blob = (player.get("type") or {}).get("EMPAREJA2") or {}
    if not blob:
        return None
    cname = blob.get("characterName")
    code = player.get("validationCode")
    images = {}
    bucket = os.environ.get("CHAR_BUCKET", "")
    if bucket:
        s3 = boto3.client("s3")
        for field, name, key in (
            ("character", cname, blob.get("characterImageKey")),
            ("partner", blob.get("partnerCharacterName"), blob.get("partnerCharacterImageKey")),
        ):
            if not name:
                continue
            try:
                images[field] = s3.generate_presigned_url(
                    "get_object",
                    Params={"Bucket": bucket, "Key": key or f"{name}.png"},
                    ExpiresIn=int(os.environ.get("CHAR_URL_TTL", "120")),
                )
            except (ClientError, BotoCoreError, ValueError) as exc:
                log("character_image_url_error", {"error": str(exc)})
    return {
        "playerId": player.get("playerId"),
        "participantName": _player_display_label(player),
        "profilePicUrl": _player_profile_pic_url(player),
        "characterId": blob.get("characterId"),
        "characterName": cname,
        "partnerCharacterName": blob.get("partnerCharacterName"),
        "characterImageUrl": images.get("character"),
        "partnerCharacterImageUrl": images.get("partner"),
        "validationCode": int(code) if isinstance(code, Decimal) else code,
        "validated": bool(player.get("validated")),
    }


def _empareja2_prizes(player: dict, game_id: str, player_id: int) -> list[dict]:
    """Build prize claim entries for EMPAREJA2 (validation and/or raffle)."""
    blob = (player.get("type") or {}).get("EMPAREJA2") or {}
    prizes = []
    if player.get("validated"):
        prizes.append({
            "kind": "validation",
            "token": issue_prize_token(game_id, player_id, "v", PLAYER_TOKEN_SECRET),
            "delivered": bool(blob.get("validationPrizeDelivered")),
        })
    if blob.get("raffleWin"):
        prizes.append({
            "kind": "raffle",
            "token": issue_prize_token(game_id, player_id, "r", PLAYER_TOKEN_SECRET),
            "delivered": bool(blob.get("prizeDelivered")),
        })
    return prizes


def _set_prize_delivered(game_id: str, player_id: int, game_type: str, attr: str) -> None:
    """Ensure type.<gameType>.<attr> = true (three-step Dynamo path like game PUT)."""
    key = {"gameId": game_id, "playerId": int(player_id)}
    meta = _get_game(game_id)
    if meta and not meta.get("lifecycleState"):
        from stand_common import prize_inventory
        if prize_inventory.enabled():
            player = _get_player(game_id, player_id)
            condition = "validation" if attr == "validationPrizeDelivered" else "raffle"
            try:
                award = prize_inventory.legacy_claim(dynamo_r, meta, player, condition)
            except prize_inventory.InventoryError as exc:
                raise stack_prizes.PrizeError(exc.code, exc.status) from None
            if not award:
                raise stack_prizes.PrizeError("InventoryNotAssigned")
            stack_prizes.redeem(dynamo_r, game_id, player_id, award["id"])
            return
    if meta and meta.get("lifecycleState"):
        condition = "validation" if attr == "validationPrizeDelivered" else "raffle"
        award = next((row for row in stack_prizes.records(dynamo_r, game_id)
                      if row.get("playerId") == player_id and row.get("condition") == condition
                      and row.get("id", "").startswith("award_")), None)
        if award:
            stack_prizes.redeem(dynamo_r, game_id, player_id, award["id"])
            return
        raise stack_prizes.PrizeError(
            "NotEligible" if meta["lifecycleState"] == "inactive" else "PrizesCalculating",
        )
    gp_table.update_item(
        Key=key,
        UpdateExpression="SET #type = if_not_exists(#type, :tinit)",
        ExpressionAttributeNames={"#type": "type"},
        ExpressionAttributeValues={":tinit": {}},
    )
    gp_table.update_item(
        Key=key,
        UpdateExpression="SET #type.#g = if_not_exists(#type.#g, :ginit)",
        ExpressionAttributeNames={"#type": "type", "#g": game_type},
        ExpressionAttributeValues={":ginit": {}},
    )
    stack_prizes.transact(dynamo_r, [
        stack_prizes.game_update(meta, ""),
        {"Update": {
            "TableName": os.environ["GAMEPLAYER_TABLE"], "Key": key,
            "UpdateExpression": "SET #type.#g.#a = :d",
            "ConditionExpression": "attribute_not_exists(#type.#g.#a) OR #type.#g.#a = :no",
            "ExpressionAttributeNames": {"#type": "type", "#g": game_type, "#a": attr},
            "ExpressionAttributeValues": {":d": True, ":no": False},
        }},
    ])


def _stack_ranking_prize_eligible(meta: dict, rank) -> bool:
    prize = (meta.get("prizeCatalog") or {}).get("ranking") or {}
    top_x, limit = prize.get("topX"), prize.get("limit")
    return bool(
        rank is not None and top_x is not None and rank >= 1 and rank <= top_x
        and (limit is None or rank <= limit)
        and (prize.get("name") or prize.get("imageKey"))
    )


def _stack_prizes(meta: dict, player: dict, rank) -> list[dict]:
    blob = get_game_type_blob(player, "STACK")
    delivered = bool(blob.get("rankingPrizeDelivered"))
    if not delivered and not _stack_ranking_prize_eligible(meta, rank):
        return []
    return [{
        "kind": "ranking",
        "token": issue_prize_token(player["gameId"], player["playerId"], "k", PLAYER_TOKEN_SECRET),
        "delivered": delivered,
    }]


def _t1mer_prize_outcome(meta: dict, awards: list, check_pending_calcs) -> str:
    """Explicit, verifiable prize outcome for T1MER participants."""
    if awards:
        return "won"
    catalog = meta.get("prizeCatalog") or {}
    active_slots = [
        slot for slot, prize in catalog.items()
        if isinstance(prize, dict) and prize.get("name") and prize.get("limit") != 0
    ]
    if not active_slots:
        return "not_applicable"
    if (
        meta.get("isActive", True) is False
        and meta.get("lifecycleState") == "inactive"
        and meta.get("closeCycle")
        and meta.get("nativeSettledCycle") == meta.get("closeCycle")
    ):
        if "raffle" in active_slots and not meta.get("archivedAt"):
            return "pending"
        try:
            if check_pending_calcs():
                return "pending"
        except Exception:
            return "pending"
        return "lost"
    return "pending"


def _t1mer_assignment_from_player(player: dict) -> dict:
    code = player.get("validationCode")
    blob = (player.get("type") or {}).get("T1MER") or {}
    score_raw = blob.get("score")
    timer_raw = blob.get("timer")
    pic = _player_profile_pic_url(player)
    out = {
        "playerId": player.get("playerId"),
        "displayName": _player_display_label(player),
        "validationCode": int(code) if isinstance(code, Decimal) else code,
        "validated": bool(player.get("validated")),
        "profilePicUrl": pic,
    }
    if score_raw is not None:
        out["score"] = int(score_raw) if not isinstance(score_raw, Decimal) else int(score_raw)
    if timer_raw is not None:
        out["timer"] = float(timer_raw) if not isinstance(timer_raw, Decimal) else float(timer_raw)
    return out


def _invoke_score_store(game_id: str, player_id: int, timer, score, player_token) -> dict:
    return _invoke_score_payload({
        "gameId": game_id,
        "playerId": player_id,
        "timer": timer,
        "score": score,
    }, player_token)


def _invoke_score_payload(payload: dict, player_token) -> dict:
    event = {
        "requestContext": {"http": {"method": "POST"}},
        "body": json.dumps(payload, ensure_ascii=False),
        "playerToken": player_token,
    }
    resp = lambda_client.invoke(
        FunctionName=SCORE_LAMBDA,
        InvocationType="RequestResponse",
        Payload=json.dumps(event, ensure_ascii=False).encode("utf-8"),
    )
    raw = resp.get("Payload").read().decode("utf-8")
    outer = json.loads(raw) if raw else {}
    body = outer.get("body")
    if isinstance(body, str):
        try:
            return json.loads(body)
        except Exception:
            return {"ok": False, "error": "BadScoreResponse"}
    return outer if isinstance(outer, dict) else {"ok": False, "error": "BadScoreResponse"}


def _handle_score(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})

    game_id = body.get("gameId")
    player_token = body.get("playerToken")
    if not isinstance(game_id, str):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})
    game_id = game_id.strip()
    if not isinstance(player_token, str):
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    player_token = player_token.strip()
    timer = body.get("timer")
    score = body.get("score")

    if not game_id or not is_valid_join_code(game_id):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})
    if not player_token:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if body.get("action") is None and (timer is None or score is None):
        return _resp(400, {"ok": False, "error": "MissingFields"})

    claims = verify_player_token(player_token, PLAYER_TOKEN_SECRET)
    if not claims or claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})

    if not SCORE_LAMBDA:
        return _resp(500, {"ok": False, "error": "ScoreNotConfigured"})

    meta = _get_game(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    closing_finish = (meta.get("gameType") in ("STACK", "BASKET", "DRIVE")
                      and meta.get("stackPrizeState") == "closing"
                      and body.get("action") == "finish")
    if not meta.get("isActive", True) and not closing_finish:
        return _resp(403, {"ok": False, "error": "GameInactive"})
    game_type = (meta.get("gameType") or "").upper()
    if game_type not in ("T1MER", "STACK", "BASKET", "DRIVE"):
        return _resp(400, {"ok": False, "error": "UnsupportedGameType"})
    # Participant score/attempts are mobile-only; the operator score endpoint is unaffected.
    if not _is_mobile_play(meta):
        return _resp(403, {"ok": False, "error": "MobilePlayDisabled"})

    player = _get_player(game_id, claims["playerId"])
    if not player:
        return _resp(404 if game_type in ("STACK", "BASKET", "DRIVE") else 403,
                     {"ok": False, "error": "PlayerNotFound"})
    kivly_registration.require_player(dynamo_r, meta, player)

    if game_type in ("STACK", "BASKET", "DRIVE"):
        if body.get("action") != "finish":
            game_forms.require(meta, player, "after_registration")
        allowed = {"gameId", "playerToken", "action", "attemptId"}
        if body.get("action") == "finish":
            if game_type == "DRIVE":
                allowed.update({"distance", "reason"})
            else:
                allowed.add("shots" if game_type == "BASKET" else "placements")
        if set(body) - allowed:
            return _resp(400, {"ok": False, "error": "InvalidDriveFields" if game_type == "DRIVE" else "InvalidStackFields"})
        payload = {
            "gameId": game_id,
            "playerId": claims["playerId"],
            "action": body.get("action"),
            "attemptId": body.get("attemptId"),
        }
        if body.get("action") == "finish":
            if game_type == "DRIVE":
                payload["distance"] = body.get("distance")
                if "reason" in body:
                    payload["reason"] = body.get("reason")
            else:
                replay_field = "shots" if game_type == "BASKET" else "placements"
                payload[replay_field] = body.get(replay_field)
        result = _invoke_score_payload(payload, player_token)
        return _resp(stack_response_status(result), _json_sanitize(result))
    if timer is None or score is None:
        return _resp(400, {"ok": False, "error": "MissingFields"})
    game_forms.require(meta, player, "after_registration")
    result = _invoke_score_store(game_id, claims["playerId"], timer, score, player_token)
    status = 200 if result.get("ok") else 400
    return _resp(status, _json_sanitize(result))


def _has_ruleta_panel_prizes(meta: dict) -> bool:
    ruleta_cfg = (meta.get("type") or {}).get("RULETA")
    if not isinstance(ruleta_cfg, dict):
        return False
    return any(isinstance(p, dict) and p.get("sharedPrizeId") for p in (ruleta_cfg.get("panels") or []))


def _letras_prize_outcome(
    meta: dict,
    player: dict,
    awards: list,
    prize_unavailable: list,
    check_pending_calcs,
) -> str:
    """Explicit, verifiable prize outcome for LETRAS participants."""
    if awards:
        return "won"
    catalog = meta.get("prizeCatalog") or {}
    active_slots = [
        slot for slot, prize in catalog.items()
        if isinstance(prize, dict) and prize.get("name") and prize.get("limit") != 0
    ]
    if not active_slots:
        return "not_applicable"
    if player.get("validated") and prize_unavailable and "raffle" not in active_slots:
        return "lost"
    if (
        meta.get("isActive", True) is False
        and meta.get("lifecycleState") == "inactive"
        and meta.get("closeCycle")
        and meta.get("nativeSettledCycle") == meta.get("closeCycle")
    ):
        if "raffle" in active_slots and not meta.get("archivedAt"):
            return "pending"
        try:
            if check_pending_calcs():
                return "pending"
        except Exception:
            return "pending"
        return "lost"
    return "pending"


def _ruleta_prize_outcome(meta: dict, player: dict, awards: list) -> str:
    """Explicit, verifiable prize outcome for RULETA participants."""
    if awards:
        return "won"
    has_panel_prizes = _has_ruleta_panel_prizes(meta)
    catalog = meta.get("prizeCatalog") or {}
    active_slots = [
        slot for slot, prize in catalog.items()
        if isinstance(prize, dict) and prize.get("name") and prize.get("limit") != 0
    ]
    if not has_panel_prizes and not active_slots:
        return "not_applicable"
    spun = get_game_type_blob(player, "RULETA").get("result") is not None
    if not spun:
        return "pending"
    if "raffle" in active_slots and not meta.get("archivedAt"):
        return "pending"
    return "lost"


def _handle_ruleta_spin(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    if set(body) - {"gameId", "playerToken"}:
        return _resp(400, {"ok": False, "error": "InvalidRuletaFields"})
    game_id = body.get("gameId")
    if not isinstance(game_id, str) or not is_valid_join_code(game_id):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})
    token = body.get("playerToken")
    claims = verify_player_token(token, PLAYER_TOKEN_SECRET) if isinstance(token, str) else None
    if not claims or claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    meta = _get_game(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not meta.get("isActive", True):
        return _resp(403, {"ok": False, "error": "GameInactive"})
    if (meta.get("gameType") or "").upper() != "RULETA":
        return _resp(400, {"ok": False, "error": "UnsupportedGameType"})
    player = _get_player(game_id, claims["playerId"])
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    try:
        game_forms.require(meta, player, "after_registration")
        kivly_registration.require_player(dynamo_r, meta, player)
        result = ruleta_spin(meta, player, gp_table, dynamo=dynamo_r)
    except RuletaSpinError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except ValueError:
        return _resp(400, {"ok": False, "error": "InvalidRuletaConfig"})
    return _resp(200, _json_sanitize({
        "ok": True, "gameId": game_id, "playerId": claims["playerId"], "result": result,
    }))


def _handle_kivly_reward(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    game_id, token = body.get("gameId"), body.get("playerToken")
    if not isinstance(game_id, str) or not is_valid_join_code(game_id):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})
    if not isinstance(token, str):
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    claims = verify_player_token(token, PLAYER_TOKEN_SECRET)
    if not claims or claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    meta = _get_game(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not meta.get("isActive", True) or not _is_mobile_play(meta):
        return _resp(403, {"ok": False, "error": "GameInactive"})
    if (meta.get("gameType") or "").upper() != "STACK":
        return _resp(400, {"ok": False, "error": "UnsupportedGameType"})
    player = _get_player(game_id, claims["playerId"])
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    result = ({"status": "none"} if meta.get("lifecycleState") or "prizeProgram" in get_game_type_blob(player, "STACK").get("attempt", {})
              else kivly_rewards.completion_reward(dynamo_r, meta, player))
    return _resp(200, _json_sanitize({
        "ok": True, "gameId": game_id, "playerId": claims["playerId"], "reward": result,
    }))


def _participant_photo_type_is_valid(image_type: str, data: bytes) -> bool:
    if image_type == "image/webp":
        return len(data) >= 12 and data.startswith(b"RIFF") and data[8:12] == b"WEBP"
    signature = PARTICIPANT_PHOTO_TYPES.get(image_type)
    return bool(signature and data.startswith(signature[1]))


def _handle_player_photo(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})

    token = body.get("playerToken")
    claims = verify_player_token(token.strip(), PLAYER_TOKEN_SECRET) if isinstance(token, str) else None
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})

    game_id = claims["gameId"]
    player_id = claims["playerId"]
    player = _get_player(game_id, player_id)
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    meta = _get_game(game_id) or {}
    kivly_registration.require_player(dynamo_r, meta, player)
    if not web_participant_fields(meta.get("gameType") or "", meta.get("participantFields"))["profilePhoto"]["enabled"]:
        return _resp(400, {"ok": False, "error": "ProfilePhotoDisabled"})
    action = body.get("action")
    existing_photo_key = player.get("participantPhotoKey")
    if existing_photo_key:
        if action == "complete" and body.get("photoKey") == existing_photo_key:
            return _resp(200, {
                "ok": True,
                "profilePicUrl": _player_profile_pic_url({"participantPhotoKey": existing_photo_key}),
            })
        return _resp(409, {"ok": False, "error": "PhotoAlreadyUploaded"})

    bucket = os.environ.get("USER_MEDIA_BUCKET")
    if not bucket:
        return _resp(503, {"ok": False, "error": "PhotoStorageUnavailable"})

    s3 = boto3.client("s3")
    if action == "upload-url":
        image_type = body.get("contentType")
        size_bytes = body.get("sizeBytes")
        if image_type not in PARTICIPANT_PHOTO_TYPES:
            return _resp(400, {"ok": False, "error": "UnsupportedPhotoType"})
        if (isinstance(size_bytes, bool) or not isinstance(size_bytes, int)
                or size_bytes <= 0 or size_bytes > PARTICIPANT_PHOTO_MAX_SIZE):
            return _resp(400, {"ok": False, "error": "InvalidPhotoSize"})

        extension = PARTICIPANT_PHOTO_TYPES[image_type][0]
        key = f"players/{game_id}/{int(player_id)}/profile-{uuid.uuid4()}.{extension}"
        upload = s3.generate_presigned_post(
            Bucket=bucket,
            Key=key,
            Fields={"Content-Type": image_type},
            Conditions=[
                {"Content-Type": image_type},
                ["content-length-range", 1, PARTICIPANT_PHOTO_MAX_SIZE],
            ],
            ExpiresIn=300,
        )
        return _resp(200, {
            "ok": True,
            "uploadUrl": upload["url"],
            "uploadFields": upload["fields"],
            "photoKey": key,
        })

    if action != "complete":
        return _resp(400, {"ok": False, "error": "InvalidPhotoAction"})

    photo_key = body.get("photoKey")
    prefix = f"players/{game_id}/{int(player_id)}/profile-"
    match = re.fullmatch(
        re.escape(prefix) + r"([0-9a-f-]{36})\.(jpg|png|webp)",
        photo_key if isinstance(photo_key, str) else "",
    )
    if not match:
        return _resp(400, {"ok": False, "error": "InvalidPhotoKey"})
    try:
        uuid.UUID(match.group(1))
    except ValueError:
        return _resp(400, {"ok": False, "error": "InvalidPhotoKey"})

    try:
        uploaded = s3.head_object(Bucket=bucket, Key=photo_key)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
            return _resp(400, {"ok": False, "error": "PhotoNotUploaded"})
        raise

    image_type = (uploaded.get("ContentType") or "").strip().lower()
    expected_extension = PARTICIPANT_PHOTO_TYPES.get(image_type, (None, None))[0]
    size_bytes = uploaded.get("ContentLength")
    if (expected_extension is None or not photo_key.endswith(f".{expected_extension}")
            or isinstance(size_bytes, bool) or not isinstance(size_bytes, int)
            or size_bytes <= 0 or size_bytes > PARTICIPANT_PHOTO_MAX_SIZE):
        return _resp(400, {"ok": False, "error": "InvalidPhoto"})

    image = s3.get_object(Bucket=bucket, Key=photo_key, Range="bytes=0-11")
    body_stream = image["Body"]
    try:
        image_header = body_stream.read(12)
    finally:
        body_stream.close()
    if not _participant_photo_type_is_valid(image_type, image_header):
        return _resp(400, {"ok": False, "error": "InvalidPhoto"})

    gp_table.update_item(
        Key={"gameId": game_id, "playerId": int(player_id)},
        UpdateExpression="SET participantPhotoKey = :key",
        ConditionExpression="attribute_exists(playerId) AND attribute_not_exists(participantPhotoKey)",
        ExpressionAttributeValues={":key": photo_key},
    )
    return _resp(200, {"ok": True, "profilePicUrl": _player_profile_pic_url({"participantPhotoKey": photo_key})})


def _impostor_assignment_from_player(meta: dict, player: dict, game_id: str) -> dict:
    """Per-player Impostor view: only the requesting player's own role, and the word only for the crew."""
    player_id = _as_int(player.get("playerId"))
    code = player.get("validationCode")
    blob = get_game_type_blob(meta, "IMPOSTOR")
    phase = blob.get("phase") or "lobby"
    turn_order = [_as_int(pid) for pid in (blob.get("turnOrder") or [])]
    in_round = phase != "lobby" and player_id in turn_order
    impostor_id = blob.get("impostorPlayerId")
    is_impostor = in_round and impostor_id is not None and _as_int(impostor_id) == player_id
    role = ("impostor" if is_impostor else "crew") if in_round else None

    current_turn = None
    if phase == "word_round" and turn_order:
        idx = _as_int(blob.get("wordRoundTurnIndex", 0))
        if 0 <= idx < len(turn_order):
            turn_id = turn_order[idx]
            turn_player = player if turn_id == player_id else _get_player(game_id, turn_id)
            current_turn = {
                "isMine": turn_id == player_id,
                "name": _player_display_label(turn_player or {"playerId": turn_id}),
            }

    winner = blob.get("winner") if phase in ("result", "finished") else None
    state = {
        "phase": phase,
        "round": _as_int(blob.get("round", 0)),
        "inRound": in_round,
        "role": role,
        "word": blob.get("selectedWord") if role == "crew" else None,
        "currentTurn": current_turn,
        "winner": winner,
        "won": (winner == "impostor") == is_impostor if winner in ("impostor", "crew") and in_round else None,
    }
    return {
        "playerId": player_id,
        "displayName": _player_display_label(player),
        "validationCode": int(code) if isinstance(code, Decimal) else code,
        "validated": bool(player.get("validated")),
        "impostor": state,
    }


def _drive_prize_outcome(
    meta: dict,
    stack_prizes_payload: dict | None,
    native_awards: list,
    check_pending_calcs,
) -> str:
    """Explicit, verifiable prize outcome for DRIVE participants."""
    if stack_prizes_payload is not None:
        if stack_prizes_payload.get("awards"):
            return "won"
        rules = (meta.get("stackPrizeProgram") or {}).get("rules") or []
        if not rules:
            return "not_applicable"
        if stack_prizes_payload.get("pending"):
            return "pending"
        if meta.get("stackPrizeState") == "closed":
            has_raffle = any(isinstance(r, dict) and r.get("kind") == "raffle" for r in rules)
            if has_raffle and not meta.get("archivedAt") and not (meta.get("raffleWinners") or []):
                return "pending"
            try:
                if check_pending_calcs():
                    return "pending"
            except Exception:
                return "pending"
            return "lost"
        return "pending"
    return _t1mer_prize_outcome(meta, native_awards, check_pending_calcs)


def _player_response(meta: dict, player: dict, game_id: str, player_id: int, token: str):
    """Shared PlayerResponse: {ok, gameId, gameType, playerToken, assignment, prizes}."""
    game_type = (meta.get("gameType") or "").upper()
    managed_result = (game_type in ("STACK", "BASKET", "DRIVE")
                      and ("stackPrizeProgram" in meta
                           or "prizeProgram" in get_game_type_blob(player, game_type).get("attempt", {}))
                      and get_game_type_blob(player, game_type).get("attempt", {}).get("status") == "finished")
    if not managed_result:
        kivly_registration.require_player(dynamo_r, meta, player)
    if game_type == "EMPAREJA2":
        assignment = _empareja2_assignment_from_player(player)
        prizes = _empareja2_prizes(player, game_id, player_id)
    elif game_type == "T1MER":
        assignment = _t1mer_assignment_from_player(player)
        prizes = []
    elif game_type == "IMPOSTOR":
        assignment = _impostor_assignment_from_player(meta, player, game_id)
        prizes = []
    elif game_type == "STACK":
        if not meta.get("isActive", True) and meta.get("stackPrizeState") not in ("closing", "closed"):
            return _resp(403, {"ok": False, "error": "GameInactive"})
        assignment = stack_public_assignment(player, gp_table, _player_profile_pic_url)
        prizes = _stack_prizes(meta, player, assignment.get("rank"))
    elif game_type == "BASKET":
        if not meta.get("isActive", True) and meta.get("stackPrizeState") not in ("closing", "closed"):
            return _resp(403, {"ok": False, "error": "GameInactive"})
        assignment = basket_rules.public_assignment(player, gp_table, _player_profile_pic_url)
        prizes = []
    elif game_type == "DRIVE":
        if not meta.get("isActive", True) and meta.get("stackPrizeState") not in ("closing", "closed") and not meta.get("lifecycleState"):
            return _resp(403, {"ok": False, "error": "GameInactive"})
        assignment = drive_rules.public_assignment(player, gp_table, _player_profile_pic_url)
        prizes = []
    elif game_type == "RULETA":
        assignment = ruleta_assignment(player, _player_display_label(player), _player_profile_pic_url(player))
        prizes = []
    elif game_type in mobile_gameplay.TYPES:
        try:
            game_forms.require(meta, player, "after_registration")
            mobile_gameplay.reconcile_awards(dynamo_r, meta, player)
            assignment = mobile_gameplay.assignment(meta, player)
        except game_forms.FormError:
            assignment = {
                "gameType": game_type, "playerId": player_id,
                "displayName": _player_display_label(player),
                "validationCode": player.get("validationCode"), "validated": bool(player.get("validated")),
                "play": {"revision": 0, "phase": "idle"},
            }
        except mobile_gameplay.PlayError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        prizes = []
    else:
        assignment = _t1mer_assignment_from_player(player)
        prizes = []

    payload = {
        "ok": True,
        "gameId": game_id,
        "gameType": game_type,
        "playerToken": token,
        "assignment": assignment,
        "prizes": prizes,
        "quiz": game_forms.participant_state(meta, player),
    }
    if game_type == "SEMAFORO" and (player.get("mobilePlay") or {}).get("phase") == "quiz":
        payload["quiz"]["finished"] = False
    from stand_common import prize_inventory
    if prize_inventory.enabled() and meta.get("prizeCatalog"):
        payload["prizeUnavailable"] = prize_inventory.native_unavailable(dynamo_r, meta, player)
    if "prizeCatalog" in meta:
        payload["prizeCatalog"] = _public_prize_catalog(meta)
    if game_type in ("STACK", "BASKET", "DRIVE") and "stackPrizeProgram" in meta:
        payload["stackPrizes"] = stack_prizes.public_awards(
            dynamo_r, meta, player,
            lambda aid: issue_prize_token(game_id, player_id, "a", PLAYER_TOKEN_SECRET, award_id=aid),
        )
        if meta.get("lifecycleState") or "prizeProgram" in get_game_type_blob(player, game_type).get("attempt", {}):
            payload["prizes"] = []
        from stand_common import instagram
        ig_state = instagram.public_player_instagram(meta, player)
        if ig_state:
            payload["instagram"] = ig_state
    elif (meta.get("lifecycleState") or prize_inventory.enabled()
          or (game_type in mobile_gameplay.TYPES and meta.get("prizeCatalog"))
          or (game_type == "RULETA" and _has_ruleta_panel_prizes(meta))):
        awards = [row for row in stack_prizes.records(dynamo_r, game_id)
                  if row.get("playerId") == player_id and row.get("id", "").startswith("award_")
                  and row["prize"].get("source") == "stand"]
        from stand_common.prize_models import valid_model_id
        payload["nativePrizes"] = [{
            "id": row["id"], "name": row["prize"]["name"], "condition": row["condition"],
            "source": "stand", "state": row["state"],
            "emailState": stack_prizes.email_delivery_state(row),
            "emailError": row.get("emailError"),
            "imageUrl": stack_prizes.image_url(row["prize"], meta),
            **({"modelId": valid_model_id(row["prize"].get("modelId"))} if valid_model_id(row["prize"].get("modelId")) else {}),
            "token": issue_prize_token(game_id, player_id, "a", PLAYER_TOKEN_SECRET, award_id=row["id"])
            if row["state"] == "available" else None,
        } for row in awards]
        payload["prizes"] = []
    if game_type == "T1MER":
        t1mer_awards = payload.get("nativePrizes") or []
        payload["prizeOutcome"] = _t1mer_prize_outcome(
            meta, t1mer_awards, lambda: game_lifecycle.pending_calculations(dynamo_r, game_id),
        )
    elif game_type == "RULETA":
        ruleta_awards = payload.get("nativePrizes") or []
        payload["prizeOutcome"] = _ruleta_prize_outcome(meta, player, ruleta_awards)
    elif game_type == "DRIVE":
        drive_awards = payload.get("nativePrizes") or []
        payload["prizeOutcome"] = _drive_prize_outcome(
            meta,
            payload.get("stackPrizes"),
            drive_awards,
            lambda: game_lifecycle.pending_calculations(dynamo_r, game_id),
        )
    elif game_type == "LETRAS":
        letras_awards = payload.get("nativePrizes") or []
        payload["prizeOutcome"] = _letras_prize_outcome(
            meta,
            player,
            letras_awards,
            payload.get("prizeUnavailable") or [],
            lambda: game_lifecycle.pending_calculations(dynamo_r, game_id),
        )
    channels = stack_prizes.notification_channels(meta)
    payload["prizeNotification"] = channels
    if not channels["play"]:
        for award in payload.get("nativePrizes", []) + payload.get("stackPrizes", {}).get("awards", []):
            award["token"] = None
    if game_forms.pending(meta, player, "prize"):
        payload["quiz"]["prizePending"] = bool(
            payload.get("nativePrizes") or payload.get("stackPrizes", {}).get("awards") or payload.get("prizes"))
        for award in payload.get("nativePrizes", []) + payload.get("stackPrizes", {}).get("awards", []) + payload.get("prizes", []):
            award["token"] = None
        if payload.get("stackPrizes"):
            payload["stackPrizes"]["walletUrl"] = None
    return _resp(200, _json_sanitize(payload))


def _handle_get_player(event):
    """GET ?gameId&playerToken (legacy) or POST {gameId, playerToken} (keeps the session out of URLs)."""
    if _get_http_method(event) == "POST":
        body = _read_json_body(event)
        if not isinstance(body, dict):
            return _resp(400, {"ok": False, "error": "InvalidJson"})
        params = body
    else:
        params = event.get("queryStringParameters") or {}
    token = params.get("playerToken")
    game_id = params.get("gameId")
    token = token.strip() if isinstance(token, str) else ""
    game_id = game_id.strip() if isinstance(game_id, str) else ""

    claims = verify_player_token(token, PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if game_id and claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "TokenGameMismatch"})

    player = _get_player(claims["gameId"], claims["playerId"])
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})

    meta = _get_game(claims["gameId"]) or {}
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if params.get("action") == "quiz":
        kivly_registration.require_player(dynamo_r, meta, player)
        if game_forms.moment(meta) == "after_game" and (player.get("mobilePlay") or {}).get("phase") == "quiz":
            return _resp(409, {"ok": False, "error": "GameNotFinished"})
        game_forms.submit(dynamo_r, meta, player, params.get("answers"), params.get("revision"))
        player = _get_player(claims["gameId"], claims["playerId"])
    elif params.get("action") == "play":
        if not _is_mobile_play(meta):
            return _resp(403, {"ok": False, "error": "MobilePlayDisabled"})
        try:
            mobile_gameplay.act(dynamo_r, meta, player, params)
        except mobile_gameplay.PlayError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        player = _get_player(claims["gameId"], claims["playerId"])
    return _player_response(meta, player, claims["gameId"], claims["playerId"], token)


def _handle_wallet_pass(event):
    if os.environ.get("STAND_WALLET_PASSES_ENABLED", "false").lower() != "true":
        return _resp(503, {"ok": False, "error": "WalletPassUnavailable"})
    params = event.get("queryStringParameters") or {}
    token = params.get("token", "")
    platform = params.get("platform", "")
    claims = verify_prize_token(token, PLAYER_TOKEN_SECRET, allow_expired=True)
    if not claims:
        return _resp(400, {"ok": False, "error": "InvalidPrizeToken"})
    if platform not in ("apple", "google"):
        return _resp(400, {"ok": False, "error": "InvalidWalletPlatform"})

    meta = _get_game(claims["gameId"])
    player = _get_player(claims["gameId"], claims["playerId"])
    if not meta or not player:
        return _resp(404, {"ok": False, "error": "PrizeNotFound"})
    game_forms.require(meta, player, "prize")

    pass_claims = claims
    if claims["kind"] == "a":
        award = stack_prizes.table(dynamo_r).get_item(
            Key={"gameId": claims["gameId"], "id": claims["awardId"]}, ConsistentRead=True,
        ).get("Item")
        if (not award or award.get("playerId") != claims["playerId"]
                or award.get("state") != "available"
                or (award.get("prize") or {}).get("source") != "stand"):
            return _resp(404, {"ok": False, "error": "PrizeNotFound"})
        prize = award["prize"]
        details = {
            "id": award["id"], "gameId": claims["gameId"], "playerId": claims["playerId"],
            "name": prize["name"], "gameName": meta.get("gameName") or "STAND",
        }
    else:
        prize_key = {"v": "validation", "r": "raffle", "k": "ranking"}[claims["kind"]]
        condition = prize_key
        game_type_blob = get_game_type_blob(player, (meta.get("gameType") or "").upper())
        if meta.get("lifecycleState"):
            award = next((row for row in stack_prizes.records(dynamo_r, claims["gameId"])
                          if row.get("playerId") == claims["playerId"]
                          and row.get("condition") == condition
                          and (row.get("prize") or {}).get("source") == "stand"), None)
            if not award or award.get("state") != "available":
                return _resp(404, {"ok": False, "error": "PrizeNotFound"})
            pass_claims = {
                "gameId": claims["gameId"], "playerId": claims["playerId"],
                "kind": "a", "awardId": award["id"],
            }
            prize = award["prize"]
        else:
            prize = (_public_prize_catalog(meta) or {}).get(prize_key)
            delivered = {
                "validation": game_type_blob.get("validationPrizeDelivered"),
                "raffle": game_type_blob.get("prizeDelivered"),
                "ranking": game_type_blob.get("rankingPrizeDelivered"),
            }[prize_key]
            eligible = {
                "validation": player.get("validated") is True,
                "raffle": bool(game_type_blob.get("raffleWin")),
                "ranking": True,
            }[prize_key]
            if (not prize or not isinstance(prize.get("name"), str) or delivered or not eligible):
                return _resp(404, {"ok": False, "error": "PrizeNotFound"})
        details = {
            "id": claims["kind"], "gameId": claims["gameId"], "playerId": claims["playerId"],
            "name": prize["name"], "gameName": meta.get("gameName") or "STAND",
        }

    secret_name = os.environ.get("WALLET_CREDENTIALS_SECRET_NAME", "")
    if not secret_name:
        return _resp(503, {"ok": False, "error": "WalletPassUnavailable"})
    try:
        secret = boto3.client("secretsmanager").get_secret_value(SecretId=secret_name)
        credentials = json.loads(secret.get("SecretString") or "")
        provider_credentials = credentials.get(platform)
        if not isinstance(provider_credentials, dict):
            raise wallet_passes.WalletPassError("WalletPassUnavailable")
        pass_token = issue_prize_token(
            pass_claims["gameId"], pass_claims["playerId"], pass_claims["kind"],
            PLAYER_TOKEN_SECRET, ttl_seconds=315360000,
            award_id=pass_claims.get("awardId"),
        )
        if platform == "apple":
            content = wallet_passes.build_apple_pass(details, pass_token, provider_credentials)
            return {
                "statusCode": 200,
                "headers": {
                    "Content-Type": "application/vnd.apple.pkpass",
                    "Content-Disposition": 'attachment; filename="stand-award.pkpass"',
                    "Cache-Control": "no-store",
                    "Access-Control-Allow-Origin": "*",
                },
                "isBase64Encoded": True,
                "body": base64.b64encode(content).decode("ascii"),
            }
        save_url = wallet_passes.build_google_save_url(details, pass_token, provider_credentials)
        return {
            "statusCode": 302,
            "headers": {"Location": save_url, "Cache-Control": "no-store"},
            "body": "",
        }
    except wallet_passes.WalletPassError:
        return _resp(503, {"ok": False, "error": "WalletPassUnavailable"})
    except (ClientError, ValueError, TypeError) as exc:
        log("wallet_pass_generation_failed", {"errorType": type(exc).__name__})
        return _resp(503, {"ok": False, "error": "WalletPassUnavailable"})


def _handle_reward_email_retry(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    game_id = body.get("gameId")
    award_id = body.get("awardId")
    claims = verify_player_token(body.get("playerToken", ""), PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if claims["gameId"] != game_id:
        return _resp(403, {"ok": False, "error": "TokenGameMismatch"})
    if not isinstance(award_id, str) or not re.fullmatch(r"award_[0-9a-f]{64}", award_id):
        return _resp(400, {"ok": False, "error": "InvalidAwardId"})

    key = {"gameId": game_id, "id": award_id}
    try:
        stack_prizes.table(dynamo_r).update_item(
            Key=key,
            UpdateExpression="SET emailState = :pending, #w = :pending, dueAt = :now REMOVE emailError",
            ConditionExpression="playerId = :player AND emailState = :failed AND #s IN (:available, :confirmed)",
            ExpressionAttributeNames={"#w": "work", "#s": "state"},
            ExpressionAttributeValues={
                ":pending": "pending", ":now": 0, ":player": claims["playerId"],
                ":failed": "failed", ":available": "available", ":confirmed": "confirmed",
            },
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            return _resp(409, {"ok": False, "error": "EmailNotRetryable"})
        raise
    stack_prizes.enqueue({"gameId": game_id, "id": award_id, "playerId": claims["playerId"]})
    return _resp(200, {"ok": True, "emailState": "pending"})


def _handle_redeem(event):
    body = _read_json_body(event)
    if body is None:
        return _resp(400, {"ok": False, "error": "InvalidJson"})

    prize_token = (body.get("prizeToken") or "").strip()
    claims = verify_prize_token(prize_token, PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(400, {"ok": False, "error": "InvalidPrizeToken"})

    game_id = claims["gameId"]
    player_id = claims["playerId"]
    kind = claims["kind"]
    if body.get("gameId") is not None and body["gameId"] != game_id:
        return _resp(400, {"ok": False, "error": "TokenGameMismatch"})

    meta = _get_game(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    from stand_common import prize_inventory
    inventory_active = prize_inventory.enabled()
    if (not meta.get("isActive", True) and not meta.get("lifecycleState") and not inventory_active
            and not (kind == "a" and meta.get("stackPrizeState") in ("closing", "closed"))):
        return _resp(403, {"ok": False, "error": "GameInactive"})

    game_type = (meta.get("gameType") or "").upper()
    if game_type not in {"EMPAREJA2", "STACK"} and kind != "a":
        return _resp(400, {"ok": False, "error": "UnsupportedGameType"})

    player = _get_player(game_id, player_id)
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})

    game_forms.require(meta, player, "prize")
    if kind != "a":
        kivly_registration.require_player(dynamo_r, meta, player)
    blob = get_game_type_blob(player, game_type)

    if kind == "a":
        try:
            prize = stack_prizes.redeem(dynamo_r, game_id, player_id, claims["awardId"])
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        except game_forms.FormError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        return _resp(200, _json_sanitize({
            "ok": True, "gameId": game_id, "playerId": player_id, "kind": "award",
            "delivered": True, "label": _player_display_label(player), "prize": prize,
        }))

    if game_type == "EMPAREJA2" and meta.get("lifecycleState"):
        condition = {"v": "validation", "r": "raffle"}.get(kind)
        award = next((row for row in stack_prizes.records(dynamo_r, game_id)
                      if row.get("playerId") == player_id and row.get("condition") == condition
                      and row.get("id", "").startswith("award_")), None)
        if award:
            try:
                prize = stack_prizes.redeem(dynamo_r, game_id, player_id, award["id"])
            except stack_prizes.PrizeError as exc:
                return _resp(exc.status, {"ok": False, "error": exc.code})
            return _resp(200, _json_sanitize({
                "ok": True, "gameId": game_id, "playerId": player_id, "kind": condition,
                "delivered": True, "label": _player_display_label(player), "prize": prize,
            }))

    if game_type == "STACK":
        if kind != "k":
            return _resp(400, {"ok": False, "error": "NotEligible"})
        from stand_common import prize_inventory
        if prize_inventory.enabled() and not meta.get("lifecycleState"):
            try:
                award = prize_inventory.legacy_claim(dynamo_r, meta, player, "ranking")
                if not award:
                    return _resp(409, {"ok": False, "error": "InventoryNotAssigned"})
                prize = stack_prizes.redeem(dynamo_r, game_id, player_id, award["id"])
            except (stack_prizes.PrizeError, prize_inventory.InventoryError) as exc:
                return _resp(exc.status, {"ok": False, "error": exc.code})
            return _resp(200, _json_sanitize({
                "ok": True, "gameId": game_id, "playerId": player_id, "kind": "ranking",
                "delivered": True, "label": _player_display_label(player), "prize": prize,
            }))
        if meta.get("lifecycleState"):
            award = next((row for row in stack_prizes.records(dynamo_r, game_id)
                          if row.get("playerId") == player_id
                          and (row.get("prize") or {}).get("id") == "legacy_ranking"), None)
            if not award:
                return _resp(409, {"ok": False, "error": "PrizesCalculating"})
            try:
                prize = stack_prizes.redeem(dynamo_r, game_id, player_id, award["id"])
            except stack_prizes.PrizeError as exc:
                return _resp(exc.status, {"ok": False, "error": exc.code})
            return _resp(200, _json_sanitize({
                "ok": True, "gameId": game_id, "playerId": player_id, "kind": "ranking",
                "delivered": True, "label": _player_display_label(player), "prize": prize,
            }))
        if blob.get("rankingPrizeDelivered"):
            return _resp(409, {"ok": False, "error": "AlreadyDelivered", "kind": "ranking"})
        ranking = stack_ranking(game_id, gp_table, None)["results"]
        rank = next((entry["rank"] for entry in ranking if entry["playerId"] == player_id), None)
        if not _stack_ranking_prize_eligible(meta, rank):
            return _resp(400, {"ok": False, "error": "NotEligible"})
        prize = (_public_prize_catalog(meta) or {}).get("ranking")
        try:
            stack_prizes.transact(dynamo_r, [stack_prizes.game_update(meta, ""), {"Update": {
                "TableName": os.environ["GAMEPLAYER_TABLE"],
                "Key": {"gameId": game_id, "playerId": int(player_id)},
                "UpdateExpression": "SET #type.#g.#delivered = :yes",
                "ConditionExpression": (
                    "attribute_exists(playerId) AND #type.#g.#attempt.#status = :finished "
                    "AND (attribute_not_exists(#type.#g.#delivered) OR #type.#g.#delivered = :no)"
                ),
                "ExpressionAttributeNames": {
                    "#type": "type", "#g": "STACK", "#delivered": "rankingPrizeDelivered",
                    "#attempt": "attempt", "#status": "status",
                },
                "ExpressionAttributeValues": {":yes": True, ":no": False, ":finished": "finished"},
            }}])
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                return _resp(409, {"ok": False, "error": "AlreadyDelivered", "kind": "ranking"})
            log("public_redeem_failed", {"error": str(exc), "gameId": game_id, "playerId": player_id})
            return _resp(500, {"ok": False, "error": "UpdateFailed"})
        return _resp(200, _json_sanitize({
            "ok": True, "gameId": game_id, "playerId": player_id, "kind": "ranking",
            "delivered": True, "label": _player_display_label(player),
            "prize": prize,
        }))

    if kind == "v":
        if not player.get("validated"):
            return _resp(400, {"ok": False, "error": "NotEligible"})
        if blob.get("validationPrizeDelivered"):
            return _resp(409, {"ok": False, "error": "AlreadyDelivered", "kind": "validation"})
        attr = "validationPrizeDelivered"
        kind_out = "validation"
    elif kind == "r":
        if not blob.get("raffleWin"):
            return _resp(400, {"ok": False, "error": "NotEligible"})
        if blob.get("prizeDelivered"):
            return _resp(409, {"ok": False, "error": "AlreadyDelivered", "kind": "raffle"})
        attr = "prizeDelivered"
        kind_out = "raffle"
    else:
        return _resp(400, {"ok": False, "error": "NotEligible"})

    prize = (_public_prize_catalog(meta) or {}).get(kind_out)
    try:
        _set_prize_delivered(game_id, player_id, "EMPAREJA2", attr)
    except stack_prizes.PrizeError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except ClientError as e:
        log("public_redeem_failed", {"error": str(e), "gameId": game_id, "playerId": player_id})
        return _resp(500, {"ok": False, "error": "UpdateFailed"})

    return _resp(200, _json_sanitize({
        "ok": True,
        "gameId": game_id,
        "playerId": player_id,
        "kind": kind_out,
        "delivered": True,
        "label": _player_display_label(player),
        "prize": prize,
    }))


def _handle_instagram_link(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    token = (body.get("playerToken") or "").strip() if isinstance(body.get("playerToken"), str) else ""
    game_id = (body.get("gameId") or "").strip() if isinstance(body.get("gameId"), str) else ""
    claims = verify_player_token(token, PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if game_id and claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "TokenGameMismatch"})
    meta = _get_game(claims["gameId"])
    player = _get_player(claims["gameId"], claims["playerId"])
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    from stand_common import instagram
    return _resp(200, _json_sanitize(instagram.create_participant_link(dynamo_r, meta, player)))


def _handle_instagram_check(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    token = (body.get("playerToken") or "").strip() if isinstance(body.get("playerToken"), str) else ""
    game_id = (body.get("gameId") or "").strip() if isinstance(body.get("gameId"), str) else ""
    claims = verify_player_token(token, PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if game_id and claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "TokenGameMismatch"})
    meta = _get_game(claims["gameId"])
    player = _get_player(claims["gameId"], claims["playerId"])
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    from stand_common import instagram
    if not instagram.public_game_instagram(meta):
        return _resp(400, {"ok": False, "error": "InstagramNotEnabledForGame"})
    instagram.verify_player_follow(dynamo_r, meta, player, force_live=False)
    refreshed = _get_player(claims["gameId"], claims["playerId"]) or player
    return _resp(200, _json_sanitize({
        "ok": True,
        "instagram": instagram.public_player_instagram(meta, refreshed),
    }))


def lambda_handler(event, context):
    try:
        method = _get_http_method(event)
        if method == "OPTIONS":
            return _resp(204, "")

        path = _get_path(event)
        if path.endswith("/game") and method == "GET":
            return _handle_get_game(event)
        if path.endswith("/empareja2/catalog") and method == "GET":
            return _handle_public_empareja2_catalog(event)
        if path.endswith("/join") and method == "POST":
            return _handle_join(event)
        if path.endswith("/email/request") and method == "POST":
            return _handle_email_request(event)
        if path.endswith("/validate") and method == "POST":
            return _handle_validate(event)
        if path.endswith("/player") and method in ("GET", "POST"):
            return _handle_get_player(event)
        if path.endswith("/wallet/pass") and method == "GET":
            return _handle_wallet_pass(event)
        if path.endswith("/reward-email/retry") and method == "POST":
            return _handle_reward_email_retry(event)
        if path.endswith("/player/photo") and method == "POST":
            return _handle_player_photo(event)
        if path.endswith("/redeem") and method == "POST":
            return _handle_redeem(event)
        if path.endswith("/score") and method == "POST":
            return _handle_score(event)
        if path.endswith("/ruleta/spin") and method == "POST":
            return _handle_ruleta_spin(event)
        if path.endswith("/kivly/reward") and method == "POST":
            return _handle_kivly_reward(event)
        if path.endswith("/instagram/link") and method == "POST":
            return _handle_instagram_link(event)
        if path.endswith("/instagram/check") and method == "POST":
            return _handle_instagram_check(event)

        return _resp(404, {"ok": False, "error": "NotFound"})
    except game_forms.FormError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except stack_prizes.PrizeError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except (kivly_registration.RegistrationError, kivly_registration.KivlyError) as exc:
        status, payload = kivly_registration.error_response(exc)
        return _resp(status, payload)
    except Exception as e:
        from stand_common import instagram
        if isinstance(e, instagram.InstagramError):
            return _resp(e.status, {"ok": False, "error": e.code})
        log("public_internal_error", {"errorType": type(e).__name__})
        return _resp(500, {"ok": False, "error": "InternalError"})
