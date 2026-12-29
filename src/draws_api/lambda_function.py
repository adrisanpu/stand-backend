import os
from stand_common import game_forms
import random
from decimal import Decimal

import boto3
from botocore.exceptions import ClientError
from boto3.dynamodb.conditions import Key
from stand_common.utils import (
    log, _get_http_method, _read_legacy_body, _resp, _iso_now, _parse_iso, _as_int, get_game_type_blob, _get_claims,
)
from stand_common import rewards as stack_prizes, game_lifecycle
from stand_common.game_access import ATTEMPT_GAMES

# ============ ENV VARS ============
GAMES_TABLE = os.environ.get("GAMES_TABLE", "stand-prod-events")
GAMEPLAYER_TABLE = os.environ.get("GAMEPLAYER_TABLE", "stand-prod-players")
# =================================

dynamo_r = boto3.resource("dynamodb")

games_table = dynamo_r.Table(GAMES_TABLE)
gp_table = dynamo_r.Table(GAMEPLAYER_TABLE)


def _parse_event(event):
    """
    Soporta:
      - HTTP API v2 (requestContext.http.method)
      - API Gateway REST (httpMethod)
      - invoke directo
    """
    method = "INVOKE"
    body = {}

    if isinstance(event, dict) and ("httpMethod" in event or "requestContext" in event):
        method = _get_http_method(event) or "POST"

        if method == "OPTIONS":
            return method, None, None, None

        body = _read_legacy_body(event)
        qs = event.get("queryStringParameters") or {}
        # permitimos también querystring
        if not body.get("gameId") and qs.get("gameId"):
            body["gameId"] = qs.get("gameId")
        if body.get("numberOfWinners") is None and qs.get("numberOfWinners") is not None:
            body["numberOfWinners"] = qs.get("numberOfWinners")
        if body.get("applicableOnlyValidated") is None and qs.get("applicableOnlyValidated") is not None:
            body["applicableOnlyValidated"] = qs.get("applicableOnlyValidated")

    else:
        method = "INVOKE"
        body = event or {}

    game_id = (str(body.get("gameId") or "")).strip().upper()

    n_winners = body.get("numberOfWinners")
    try:
        n_winners = int(n_winners)
    except Exception:
        n_winners = None

    only_validated = body.get("applicableOnlyValidated", False)
    # normaliza strings "true"/"false"
    if isinstance(only_validated, str):
        only_validated = only_validated.strip().lower() in ("1", "true", "yes", "y")

    return method, game_id, n_winners, bool(only_validated)


def _player_display_name(it: dict, player_id: int) -> str:
    username = it.get("username")
    if isinstance(username, str) and username.strip():
        return username.strip()
    return f"Jugador {player_id}"


# ----------------- Dynamo helpers -----------------

def _get_game(game_id: str):
    resp = games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
    return resp.get("Item")


def _save_raffle_winners_to_game(game_id: str, winners: list[dict], only_validated: bool, win_ts: str):
    """
    Persiste en games_table:
      raffleWinners: [{playerId, username, validationCode?, wonAt}]
      raffleLastRunAt: ISO
      raffleOnlyValidated: bool
    """
    # read existing raffleWinners and normalize to list
    existing_game = games_table.get_item(Key={"gameId": game_id}).get("Item") or {}
    existing_raw = existing_game.get("raffleWinners")
    if isinstance(existing_raw, list):
        existing_winners = list(existing_raw)
    elif existing_raw:
        existing_winners = [existing_raw]
    else:
        existing_winners = []

    # sanitize new winners
    new_winners = []
    for w in winners:
        pid = _as_int(w.get("playerId"))
        if pid is None:
            continue

        val_code = w.get("validationCode")
        try:
            if isinstance(val_code, Decimal):
                val_code = int(val_code)
            elif val_code is not None:
                val_code = int(val_code)
        except Exception:
            val_code = None

        row = {
            "playerId": pid,
            "username": w.get("username"),
            "wonAt": win_ts,
        }
        if val_code is not None:
            row["validationCode"] = val_code

        new_winners.append(row)

    final_winners = existing_winners + new_winners

    stack_prizes.transact(dynamo_r, [stack_prizes.game_update(
        existing_game, ", raffleWinners = :w, raffleLastRunAt = :t, raffleOnlyValidated = :ov",
        {":w": final_winners, ":t": win_ts, ":ov": bool(only_validated), ":active": True},
        extra=" AND isActive = :active",
    )])


def _query_all_players(game_id: str):
    """
    Query por partición (gameId). Usado para selección de ganadores.
    """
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
    return items


def _is_validated(it: dict) -> bool:
    return bool(it.get("validated", False))


def _requires_validation(game: dict, game_type: str) -> bool:
    """True if game uses validation code for raffle eligibility."""
    blob = get_game_type_blob(game or {}, game_type)
    default = True
    val = blob.get("requiresValidation", default)
    if isinstance(val, str):
        return val.strip().lower() in ("1", "true", "yes")
    return bool(val)


def _is_quiz_completed(it: dict, game_type_upper: str) -> bool:
    """Read type.<gameType>.quizCompleted."""
    gk = (game_type_upper or "").upper()
    t = it.get("type") or {}
    tb = t.get(gk) or {}
    return bool(tb.get("quizCompleted", False))


def _instagram_raffle_candidates(game, players, *, remaining_ms=None):
    """Recheck opted-in or previously verified accounts when this event enables the new flow."""
    enabled_at = game.get("raffleInstagramEnabledAt")
    if not enabled_at or not (game.get("prizeNotification") or {}).get("instagram"):
        return players
    from stand_common import instagram

    activated = _parse_iso(enabled_at)
    if not activated or activated.utcoffset() is None or not instagram.dm_enabled(game):
        raise instagram.InstagramTransientError("InstagramVerificationUnavailable")
    account = (game.get("instagram") or {}).get("igAccountId")
    if not account:
        raise instagram.InstagramTransientError("InstagramVerificationUnavailable")
    eligible = []
    for player in players:
        if not instagram.raffle_enrolled(game, player):
            continue
        if remaining_ms is not None and remaining_ms() < 15000:
            raise instagram.InstagramTransientError("InstagramDrawTimeBudgetExceeded")
        result = instagram.verify_player_follow(dynamo_r, game, player, force_live=True)
        status = result.get("status")
        if (status not in ("following", "not_following", "conflict")
                or (status == "following") != (result.get("eligible") is True)):
            raise instagram.InstagramTransientError("InstagramVerificationUnavailable")
        if result.get("eligible"):
            eligible.append(player)
    return eligible


def _mark_winner(game_id: str, player_id: int, game_type_upper: str, win_ts: str):
    """
    Escribe en type.<g>:
      raffleEligible=false, raffleWin=true, raffleWinAt=...
    Evita solapes en Dynamo UpdateExpression separando paths:
      1) asegura type
      2) asegura type.<g>
      3) set flags
    """
    gk = (game_type_upper or "").upper()
    if not gk:
        raise ValueError("Missing gameType")

    key = {"gameId": game_id, "playerId": int(player_id)}

    # 1) asegurar type (solo [type])
    gp_table.update_item(
        Key=key,
        UpdateExpression="SET #type = if_not_exists(#type, :tinit)",
        ExpressionAttributeNames={"#type": "type"},
        ExpressionAttributeValues={":tinit": {}},
    )

    # 2) asegurar type.<g> (solo [type, <g>])
    gp_table.update_item(
        Key=key,
        UpdateExpression="SET #type.#g = if_not_exists(#type.#g, :ginit)",
        ExpressionAttributeNames={"#type": "type", "#g": gk},
        ExpressionAttributeValues={":ginit": {}},
    )

    # 3) set flags (raffle eligibility + win metadata + prizeDelivered flag)
    gp_table.update_item(
        Key=key,
        UpdateExpression=(
            "SET #type.#g.raffleEligible = :f, "
            "#type.#g.raffleWin = :t, "
            "#type.#g.raffleWinAt = :ts, "
            "#type.#g.prizeDelivered = :pd "
        ),
        ExpressionAttributeNames={"#type": "type", "#g": gk},
        ExpressionAttributeValues={":f": False, ":t": True, ":ts": win_ts, ":pd": False},
    )


# ----------------- business logic -----------------

from stand_common.http_api import RequestError, event_endpoint, once


@event_endpoint
def lambda_handler(event, context):
    if _get_http_method(event) != "POST" or event["queryStringParameters"].keys() - {"gameId"}:
        raise RequestError("InvalidDrawRequest")
    owner = _get_claims(event).get("sub")
    if not owner:
        raise RequestError("Unauthorized", 401)
    game = _get_game(event["body"]["gameId"])
    if not game or game.get("deletedAt"):
        raise RequestError("GameNotFound", 404)
    if game.get("ownerUserId") != owner:
        raise RequestError("Forbidden", 403)
    return once(dynamo_r, event, "draw", lambda: draw(event, context))


def draw(event, context=None):
    try:
        method, game_id, n_winners, only_validated = _parse_event(event)

        if method == "OPTIONS":
            return {"statusCode": 204, "body": ""}

        if not game_id:
            return _resp(400, {"ok": False, "error": "MissingGameId"})

        if not n_winners or n_winners <= 0:
            return _resp(400, {"ok": False, "error": "InvalidNumberOfWinners"})

        game = _get_game(game_id)
        if not game:
            return _resp(404, {"ok": False, "error": "GameNotFound"})
        if method != "INVOKE":
            claims = _get_claims(event) if isinstance(event, dict) else {}
            if not claims.get("sub") or claims["sub"] != game.get("ownerUserId"):
                return _resp(403, {"ok": False, "error": "Forbidden"})

        if not game.get("isActive", True):
            return _resp(403, {"ok": False, "error": "GameInactive"})

        remaining_ms = getattr(context, "get_remaining_time_in_millis", None)
        if not callable(remaining_ms):
            remaining_ms = None
        body = _read_legacy_body(event) if method != "INVOKE" else event
        from stand_common import raffle_async
        if raffle_async.enabled(game) and body.get("manual") is not True:
            return _resp(409, {"ok": False, "error": "ManualDrawRequired"})

        game_type = (game.get("gameType") or "").upper()
        if not game_type:
            return _resp(500, {"ok": False, "error": "MissingGameType"})
        if game_type == "BASKET":
            return _resp(400, {"ok": False, "error": "UnsupportedGameType"})

        if raffle_async.enabled(game):
            task = raffle_async.start(dynamo_r, game, n_winners, only_validated, body.get("eligibilityMode"))
            return _resp(202, {"ok": True, "gameId": game_id, "drawId": task["id"], "state": "running"})

        if game_type in ATTEMPT_GAMES and "rewardProgram" in game:
            if _get_claims(event).get("sub") != game.get("ownerUserId"):
                return _resp(403, {"ok": False, "error": "Forbidden"})
            if game.get("rewardState", "open") != "open":
                return _resp(409, {"ok": False, "error": "StackClosing"})
            if n_winners > 100:
                return _resp(400, {"ok": False, "error": "InvalidNumberOfWinners"})
            previous = game.get("raffleWinners") or []
            won = {int(w["playerId"]) for w in previous}
            pool = [p for p in stack_prizes.players(dynamo_r, game_id)
                    if int(p["playerId"]) not in won
                    and not game_forms.pending(game, p, "raffle")
                    and get_game_type_blob(p, game_type).get("attempt", {}).get("status") not in ("excluded", "expired") and (
                        not only_validated or game_forms.finished(game, p))]
            from stand_common import instagram
            try:
                pool = _instagram_raffle_candidates(game, pool, remaining_ms=remaining_ms)
            except instagram.InstagramError:
                return _resp(503, {"ok": False, "error": "InstagramVerificationUnavailable"})
            program_rules = (game.get("rewardProgram") or {}).get("rules") or []
            raffle_rules = [r for r in program_rules if isinstance(r, dict) and r.get("condition") == "raffle"]
            instagram_raffle = (game.get("raffleInstagramEnabledAt")
                                and (game.get("prizeNotification") or {}).get("instagram"))
            if (not instagram_raffle and raffle_rules
                    and all(r.get("requireInstagramFollow") is True for r in raffle_rules)):
                verified_pool = []
                try:
                    for candidate in pool:
                        check = instagram.verify_player_follow(dynamo_r, game, candidate, force_live=True)
                        if check.get("eligible"):
                            verified_pool.append(candidate)
                except instagram.InstagramTransientError:
                    return _resp(503, {"ok": False, "error": "InstagramVerificationUnavailable"})
                pool = verified_pool
            selected = random.sample(pool, min(len(pool), n_winners))
            winners = [{"playerId": int(p["playerId"]), "username": _player_display_name(p, p["playerId"]),
                        "wonAt": _iso_now()} for p in selected]
            if winners:
                task = stack_prizes.job(game, "raffle", [
                    {"playerId": w["playerId"], "rank": len(previous) + i}
                    for i, w in enumerate(winners, 1)
                ])
                stack_prizes.transact(dynamo_r, [
                    stack_prizes.game_update(game, ", raffleWinners = :w", {":w": previous + winners}),
                    stack_prizes.put(task),
                ])
                stack_prizes.enqueue(task)
            return _resp(200, {"ok": True, "gameId": game_id, "winners": [w["username"] for w in winners]})

        # 1) all players → base set for selección
        all_items = _query_all_players(game_id)

        quiz_configured = bool(game.get("quizOrder"))
        use_validation_filter = _requires_validation(game, game_type)

        # 2) build pool of possible candidates (raffleEligible == true by default)
        base_candidates = []
        for it in all_items:
            pid = _as_int(it.get("playerId"))
            if pid is None or pid <= 0:
                continue
            if game_forms.pending(game, it, "raffle"):
                continue
            # raffleEligible check: read type.<gameType>.raffleEligible; default True if missing
            t = it.get("type") or {}
            tb = t.get(game_type) or {}
            val = tb.get("raffleEligible")
            if val is None:
                ok_raffle_eligible = True
            elif isinstance(val, str):
                ok_raffle_eligible = val.strip().lower() not in ("0", "false", "no", "n")
            else:
                ok_raffle_eligible = bool(val)
            if not ok_raffle_eligible:
                continue
            base_candidates.append({
                "playerId": pid,
                "username": _player_display_name(it, pid),
                "validationCode": it.get("validationCode"),
                "item": it,
            })

        # 3) randomly select winners with post-selection eligibility checks
        def _is_candidate_eligible(candidate: dict) -> bool:
            it = candidate.get("item") or {}
            if not only_validated:
                return True
            if use_validation_filter:
                return _is_validated(it)
            return "formConfig" in game or not quiz_configured or _is_quiz_completed(it, game_type)

        if game.get("raffleInstagramEnabledAt"):
            from stand_common import instagram
            try:
                eligible_players = _instagram_raffle_candidates(
                    game, [candidate["item"] for candidate in base_candidates if _is_candidate_eligible(candidate)],
                    remaining_ms=remaining_ms,
                )
            except instagram.InstagramError:
                return _resp(503, {"ok": False, "error": "InstagramVerificationUnavailable"})
            eligible_ids = {int(player["playerId"]) for player in eligible_players}
            base_candidates = [candidate for candidate in base_candidates if candidate["playerId"] in eligible_ids]

        winners = []
        tried_indices: set[int] = set()
        max_draws = len(base_candidates)

        while len(winners) < n_winners and len(tried_indices) < max_draws and base_candidates:
            idx = random.randrange(0, len(base_candidates))
            if idx in tried_indices:
                continue
            tried_indices.add(idx)
            cand = base_candidates[idx]
            if _is_candidate_eligible(cand):
                winners.append(cand)

        if not winners:
            return _resp(200, {
                "ok": True,
                "gameId": game_id,
                "winners": [],
                "candidates": len(base_candidates),
            })

        winner_usernames = [w["username"] for w in winners]

        win_ts = _iso_now()
        # Persistimos winners a nivel game para polling del frontend
        _save_raffle_winners_to_game(game_id, winners, only_validated, win_ts)

        # 4) persistimos win individual por jugador
        for w in winners:
            pid = int(w["playerId"])
            try:
                _mark_winner(game_id, pid, game_type, win_ts)
                if (game.get("prizeCatalog") or {}).get("raffle", {}).get("name"):
                    player = gp_table.get_item(
                        Key={"gameId": game_id, "playerId": pid}, ConsistentRead=True,
                    ).get("Item")
                    if player:
                        current_meta = game_lifecycle.current(dynamo_r, game_id)
                        game_lifecycle.issue_native_award(
                            dynamo_r, current_meta, player, "raffle",
                        )
            except Exception as e:
                log("raffle_update_error", {"error": repr(e), "gameId": game_id, "playerId": pid})

        k = len(winners)
        candidates_count = len(base_candidates)

        return _resp(200, {
            "ok": True,
            "gameId": game_id,
            "gameType": game_type,
            "onlyValidated": only_validated,
            "requestedWinners": n_winners,
            "selectedWinners": k,
            "winners": winner_usernames,
            "candidatePlayers": candidates_count,
        })

    except stack_prizes.PrizeError as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except ClientError as e:
        log("raffle_dynamo_error", {"error": str(e)})
        return _resp(500, {"ok": False, "error": "DynamoError", "detail": str(e)})
    except Exception as e:
        log("raffle_internal_error", {"error": repr(e)})
        return _resp(500, {"ok": False, "error": "internal_error", "message": "Error interno en el sorteo."})
