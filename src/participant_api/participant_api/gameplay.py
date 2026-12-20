from botocore.exceptions import ClientError

from stand_common import game_forms, kivly_registration
from stand_common.games.letras import commands as mobile_gameplay
from stand_common.game_access import ATTEMPT_GAMES, DISTANCE_GAMES, RANKING_GAMES
from stand_common.games.ruleta.commands import RuletaSpinError, spin
from stand_common.games.stack.rules import response_status as stack_response_status
from stand_common.utils import (
    GAME_MUTABLE_CONDITION, _iso_now, _json_sanitize, _read_json_body, _resp, is_valid_join_code,
    log, verify_player_token,
)

from stand_common.game_runtime import scoring, validation
from stand_common.game_runtime.registry import GAMES
from participant_api import participants


def _append_recent_pair(game_id: str, players: list[dict], validated_at: str):
    try:
        labels = []
        names = []
        for p in players or []:
            pid = p.get("playerId")
            full = participants.get_player(game_id, int(pid)) if pid is not None else None
            labels.append(participants.player_display_label(full or p))
            names.append(p.get("characterName") or "")
        entry = {
            "label": " & ".join(labels) if labels else "Pareja validada",
            "characterNames": names,
            "validatedAt": validated_at,
        }
        participants.games_table.update_item(
            Key={"gameId": game_id},
            UpdateExpression="SET recentPairs = list_append(if_not_exists(recentPairs, :empty), :entry), updatedAt = :now",
            ExpressionAttributeValues={":empty": [], ":entry": [entry], ":now": validated_at},
            ConditionExpression=GAME_MUTABLE_CONDITION,
        )
    except ClientError as e:
        log("public_recent_pair_failed", {"error": str(e), "gameId": game_id})


def validate(event):
    body = _read_json_body(event)
    if body is None:
        return _resp(400, {"valid": False, "error": "InvalidJson"})

    game_id = (body.get("gameId") or "").strip()
    player_token = (body.get("playerToken") or "").strip()
    codes_raw = body.get("codes") or []
    codes = [str(c).strip() for c in codes_raw if str(c).strip()]

    if not game_id or len(codes) != 2:
        return _resp(400, {"valid": False, "error": "BadRequest"})
    if not player_token:
        return _resp(400, {"valid": False, "error": "MissingPlayerToken"})

    claims = verify_player_token(player_token, participants.PLAYER_TOKEN_SECRET)
    if not claims or claims.get("gameId") != game_id:
        return _resp(403, {"valid": False, "error": "InvalidPlayerToken"})

    meta = participants.get_game(game_id)
    if not meta:
        return _resp(404, {"valid": False, "error": "GameNotFound"})
    if not meta.get("isActive", True):
        return _resp(403, {"valid": False, "error": "GameInactive"})
    # Participant-side validation is a mobile-only action; operator validation is unaffected.
    if not participants.is_mobile_play(meta):
        return _resp(403, {"valid": False, "error": "MobilePlayDisabled"})
    if meta.get("gameType") in mobile_gameplay.TYPES:
        return _resp(400, {"valid": False, "error": "UseParticipantPlayAction"})
    plugin = GAMES.get(meta.get("gameType"))
    if not plugin or "validate" not in plugin.participant:
        return _resp(400, {"valid": False, "error": "UnsupportedAction"})

    player = participants.get_player(game_id, claims["playerId"])
    if not player:
        return _resp(403, {"valid": False, "error": "PlayerNotFound"})
    game_forms.require(meta, player, "after_registration")

    own_code = str(player.get("validationCode", "")).strip()
    if own_code not in codes:
        return _resp(403, {"valid": False, "error": "MustIncludeOwnCode", "message": "Debes incluir tu propio código."})

    result = validation.validate(meta, codes)
    if result.get("valid"):
        _append_recent_pair(game_id, result.get("players") or [], _iso_now())
    return _resp(200, _json_sanitize(result))


def score(event):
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

    claims = verify_player_token(player_token, participants.PLAYER_TOKEN_SECRET)
    if not claims or claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})

    meta = participants.get_game(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    closing_finish = (meta.get("gameType") in ATTEMPT_GAMES
                      and meta.get("rewardState") == "closing"
                      and body.get("action") == "finish")
    if not meta.get("isActive", True) and not closing_finish:
        return _resp(403, {"ok": False, "error": "GameInactive"})
    game_type = (meta.get("gameType") or "").upper()
    if game_type not in RANKING_GAMES:
        return _resp(400, {"ok": False, "error": "UnsupportedGameType"})
    plugin = GAMES[game_type]
    if body.get("action", "score") not in plugin.participant:
        return _resp(400, {"ok": False, "error": "UnsupportedAction"})
    # Participant score/attempts are mobile-only; the operator score endpoint is unaffected.
    if not participants.is_mobile_play(meta):
        return _resp(403, {"ok": False, "error": "MobilePlayDisabled"})

    player = participants.get_player(game_id, claims["playerId"])
    if not player:
        return _resp(404 if game_type in ATTEMPT_GAMES else 403,
                     {"ok": False, "error": "PlayerNotFound"})
    kivly_registration.require_player(participants.dynamo_r, meta, player)

    if game_type in ATTEMPT_GAMES:
        if body.get("action") != "finish":
            game_forms.require(meta, player, "after_registration")
        allowed = {"gameId", "playerToken", "action", "attemptId"}
        fields = plugin.evidence if body.get("action") == "finish" else ()
        if set(body) - allowed - set(fields):
            error = f"Invalid{game_type.title()}Fields" if game_type in DISTANCE_GAMES else "InvalidStackFields"
            return _resp(400, {"ok": False, "error": error})
        payload = {"gameId": game_id, "playerId": claims["playerId"], "action": body.get("action"),
                   "attemptId": body.get("attemptId"), **{key: body[key] for key in fields if key in body}}
        result = scoring.submit(meta, payload, participants.gp_table, participants.dynamo_r)
        return _resp(stack_response_status(result), _json_sanitize(result))
    if timer is None or score is None:
        return _resp(400, {"ok": False, "error": "MissingFields"})
    game_forms.require(meta, player, "after_registration")
    payload = {"gameId": game_id, "playerId": claims["playerId"], "timer": timer, "score": score}
    result = scoring.submit(meta, payload, participants.gp_table, participants.dynamo_r)
    status = 200 if result.get("ok") else 400
    return _resp(status, _json_sanitize(result))


def ruleta_spin(event):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"ok": False, "error": "InvalidJson"})
    if set(body) - {"gameId", "playerToken"}:
        return _resp(400, {"ok": False, "error": "InvalidRuletaFields"})
    game_id = body.get("gameId")
    if not isinstance(game_id, str) or not is_valid_join_code(game_id):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})
    token = body.get("playerToken")
    claims = verify_player_token(token, participants.PLAYER_TOKEN_SECRET) if isinstance(token, str) else None
    if not claims or claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    meta = participants.get_game(game_id)
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not meta.get("isActive", True):
        return _resp(403, {"ok": False, "error": "GameInactive"})
    plugin = GAMES.get(meta.get("gameType"))
    if not plugin or "spin" not in plugin.participant:
        return _resp(400, {"ok": False, "error": "UnsupportedAction"})
    player = participants.get_player(game_id, claims["playerId"])
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})
    try:
        game_forms.require(meta, player, "after_registration")
        kivly_registration.require_player(participants.dynamo_r, meta, player)
        result = spin(meta, player, participants.gp_table, dynamo=participants.dynamo_r)
    except RuletaSpinError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except ValueError:
        return _resp(400, {"ok": False, "error": "InvalidRuletaConfig"})
    return _resp(200, _json_sanitize({
        "ok": True, "gameId": game_id, "playerId": claims["playerId"], "result": result,
    }))
