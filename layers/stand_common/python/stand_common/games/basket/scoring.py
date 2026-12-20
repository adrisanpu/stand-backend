"""Atomic BASKET attempt lifecycle and server-authoritative replay."""
import os
import re
from datetime import timedelta

import boto3
from botocore.exceptions import ClientError
from stand_common.games.basket import rules as basket_rules
from stand_common import leaderboard, rewards as stack_prizes
from stand_common.games.stack.rules import player_rank
from stand_common.utils import _parse_iso, get_game_type_blob


_ATTEMPT_ID = re.compile(r"[A-Za-z0-9_-]{1,128}", re.ASCII)
_SUBMISSION_GRACE_MS = 120000
_MAX_ATTEMPT_MS = basket_rules.BASKET_CONFIG["durationMs"] + basket_rules.BASKET_CONFIG["flightMs"] + _SUBMISSION_GRACE_MS


def _now():
    from datetime import datetime, timezone
    return datetime.now(timezone.utc)


def _iso(value):
    return value.isoformat().replace("+00:00", "Z")


def _absolute_expiry(started_at):
    started = _parse_iso(started_at)
    if started is None or started.tzinfo is None:
        return None
    return _iso(started + timedelta(milliseconds=_MAX_ATTEMPT_MS))


def _rank(game_id, player_id, player, gp_table):
    blob = get_game_type_blob(player, "BASKET")
    return blob.get("rankAtFinish") if "rankAtFinish" in blob else player_rank(
        game_id, player_id, gp_table, game_type="BASKET",
    )


def _finished_result(game_id, player_id, player, gp_table):
    blob = get_game_type_blob(player, "BASKET")
    attempt = blob["attempt"]
    return {
        "ok": True, "gameId": game_id, "playerId": player_id,
        "attemptId": attempt["attemptId"], "status": "finished",
        "configVersion": attempt["configVersion"], "score": blob["score"],
        "scoreUpdatedAt": blob["scoreUpdatedAt"], "finishedAt": attempt["finishedAt"],
        "rank": _rank(game_id, player_id, player, gp_table),
        "provisional": True,
    }


def _start_result(game_id, player_id, attempt):
    started = _parse_iso(attempt["startedAt"])
    return {
        "ok": True, "gameId": game_id, "playerId": player_id,
        "attemptId": attempt["attemptId"], "status": attempt["status"],
        "configVersion": basket_rules.CONFIG_VERSION, "startedAt": attempt["startedAt"],
        "configSnapshot": basket_rules.BASKET_CONFIG,
        "serverNow": _iso(_now()),
        "expiresAt": _iso(started + timedelta(milliseconds=basket_rules.BASKET_CONFIG["durationMs"])),
    }


def _existing(game_id, player_id, player, attempt_id, gp_table):
    blob = get_game_type_blob(player, "BASKET")
    attempt = blob.get("attempt")
    if attempt and attempt.get("attemptId") == attempt_id:
        if attempt.get("status") == "started":
            return _start_result(game_id, player_id, attempt)
        if attempt.get("status") == "finished":
            return _finished_result(game_id, player_id, player, gp_table)
        if attempt.get("status") == "expired":
            return {"ok": False, "error": "AttemptExpired"}
    if attempt or blob.get("score") is not None:
        return {"ok": False, "error": "AttemptAlreadyStarted"}
    return None


def _start(game_id, player_id, player, gp_table, meta, attempt_id):
    existing = _existing(game_id, player_id, player, attempt_id, gp_table)
    if existing:
        return existing
    try:
        config_snapshot = basket_rules.game_config(meta)
    except ValueError:
        return {"ok": False, "error": "InvalidBasketConfig"}
    now = _now()
    now_iso = _iso(now)
    attempt = {
        "attemptId": attempt_id,
        "status": "started",
        "startedAt": now_iso,
        "configVersion": basket_rules.CONFIG_VERSION,
        "configSnapshot": config_snapshot,
        "absoluteExpiresAt": _iso(now + timedelta(milliseconds=_MAX_ATTEMPT_MS)),
    }
    if "rewardProgram" in meta or os.environ.get("AWARDS_TABLE"):
        try:
            stack_prizes.start(boto3.resource("dynamodb"), meta, player, attempt, game_type="BASKET")
        except stack_prizes.PrizeError as exc:
            return {"ok": False, "error": exc.code}
        return _start_result(game_id, player_id, attempt)

    try:
        gp_table.update_item(
            Key={"gameId": game_id, "playerId": player_id},
            UpdateExpression="SET #type.#g.#attempt = :attempt",
            ConditionExpression=(
                "attribute_exists(gameId) AND attribute_exists(playerId) "
                "AND attribute_not_exists(#type.#g.#attempt) "
                "AND attribute_not_exists(#type.#g.#score)"
            ),
            ExpressionAttributeNames={"#type": "type", "#g": "BASKET", "#attempt": "attempt", "#score": "score"},
            ExpressionAttributeValues={":attempt": attempt},
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
            raise
        current = gp_table.get_item(
            Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True,
        ).get("Item")
        if not current:
            return {"ok": False, "error": "PlayerNotFound"}
        return _existing(game_id, player_id, current, attempt_id, gp_table) or {
            "ok": False, "error": "AttemptAlreadyStarted",
        }
    return _start_result(game_id, player_id, attempt)


def _finish(game_id, player_id, player, gp_table, meta, payload):
    blob = get_game_type_blob(player, "BASKET")
    attempt = blob.get("attempt")
    if not attempt:
        return {"ok": False, "error": "AttemptNotStarted"}
    if attempt.get("attemptId") != payload["attemptId"]:
        return {"ok": False, "error": "AttemptConflict"}
    try:
        score, technical_end_ms, evidence_hash = basket_rules.replay(
            payload.get("shots"), attempt.get("configSnapshot"),
        )
    except ValueError as exc:
        if str(exc) == "InvalidBasketConfig":
            return {"ok": False, "error": "InvalidBasketConfig"}
        if attempt.get("status") == "finished":
            return {"ok": False, "error": "AttemptConflict"}
        return {"ok": False, "error": "InvalidShots"}
    except TypeError:
        return {"ok": False, "error": "InvalidShots"}

    if attempt.get("status") == "finished":
        if attempt.get("evidenceHash") == evidence_hash:
            return _finished_result(game_id, player_id, player, gp_table)
        return {"ok": False, "error": "AttemptConflict"}
    if attempt.get("status") == "expired":
        return {"ok": False, "error": "AttemptExpired"}
    if attempt.get("status") != "started" or blob.get("score") is not None:
        return {"ok": False, "error": "AttemptConflict"}

    now = _now()
    started = _parse_iso(attempt.get("startedAt"))
    if started is None or started.tzinfo is None:
        return {"ok": False, "error": "InvalidAttemptTime"}
    elapsed_ms = (now - started).total_seconds() * 1000
    if elapsed_ms < technical_end_ms:
        return {"ok": False, "error": "AttemptTooEarly"}
    if elapsed_ms > technical_end_ms + _SUBMISSION_GRACE_MS:
        return {"ok": False, "error": "AttemptExpired"}

    finished_at = _iso(now)
    final_attempt = {
        **attempt, "status": "finished", "finishedAt": finished_at,
        "evidenceHash": evidence_hash, "technicalEndMs": technical_end_ms,
    }
    if "rewardProgram" in meta or os.environ.get("AWARDS_TABLE"):
        try:
            rank = stack_prizes.finish(
                boto3.resource("dynamodb"), meta, player, final_attempt, score, game_type="BASKET",
            )
        except stack_prizes.PrizeError as exc:
            return {"ok": False, "error": exc.code}
        return {
            "ok": True, "gameId": game_id, "playerId": player_id,
            "attemptId": attempt["attemptId"], "status": "finished",
            "configVersion": basket_rules.CONFIG_VERSION, "score": score,
            "scoreUpdatedAt": finished_at, "finishedAt": finished_at, "rank": rank,
            "provisional": True,
        }

    key = {"gameId": game_id, "playerId": player_id}
    try:
        gp_table.update_item(
            Key=key,
            UpdateExpression=("SET #type.#g.#attempt = :attempt, #type.#g.#score = :score, "
                              "#type.#g.#updated = :now" + leaderboard.INDEX_UPDATE),
            ConditionExpression=(
                "attribute_exists(gameId) AND attribute_exists(playerId) "
                "AND #type.#g.#attempt.#id = :id AND #type.#g.#attempt.#status = :started "
                "AND attribute_not_exists(#type.#g.#score)"
            ),
            ExpressionAttributeNames={
                "#type": "type", "#g": "BASKET", "#attempt": "attempt",
                "#id": "attemptId", "#status": "status", "#score": "score", "#updated": "scoreUpdatedAt",
            },
            ExpressionAttributeValues={
                ":attempt": final_attempt, ":score": score, ":now": finished_at,
                **leaderboard.score_values("BASKET", game_id, player_id, score, attempt=final_attempt),
                ":id": payload["attemptId"], ":started": "started",
            },
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") != "ConditionalCheckFailedException":
            raise
        current = gp_table.get_item(Key=key, ConsistentRead=True).get("Item")
        if not current:
            return {"ok": False, "error": "PlayerNotFound"}
        winner = get_game_type_blob(current, "BASKET").get("attempt") or {}
        if (winner.get("attemptId") == payload["attemptId"] and winner.get("status") == "finished"
                and winner.get("evidenceHash") == evidence_hash):
            return _finished_result(game_id, player_id, current, gp_table)
        return {"ok": False, "error": "AttemptConflict"}

    final_player = {**player, "type": {**(player.get("type") or {}), "BASKET": {
        **blob, "attempt": final_attempt, "score": score, "scoreUpdatedAt": finished_at,
    }}}
    return _finished_result(game_id, player_id, final_player, gp_table)


def store_score(game_id, gp_table, payload, game_meta):
    if not isinstance(payload, dict) or payload.get("action") not in ("start", "finish"):
        return {"ok": False, "error": "InvalidBasketAction"}
    action = payload["action"]
    attempt_id = payload.get("attemptId")
    if not isinstance(attempt_id, str) or not _ATTEMPT_ID.fullmatch(attempt_id):
        return {"ok": False, "error": "InvalidAttemptId"}
    player_id = payload.get("playerId")
    if isinstance(player_id, bool) or not isinstance(player_id, int) or player_id <= 0:
        return {"ok": False, "error": "InvalidPlayerId"}
    allowed = {"gameId", "playerId", "action", "attemptId"}
    if action == "finish":
        allowed.add("shots")
    if set(payload) - allowed:
        return {"ok": False, "error": "InvalidBasketFields"}
    key = {"gameId": game_id, "playerId": player_id}
    player = gp_table.get_item(Key=key, ConsistentRead=True).get("Item")
    if not player:
        return {"ok": False, "error": "PlayerNotFound"}
    if game_meta.get("gameType") != "BASKET":
        return {"ok": False, "error": "UnsupportedGameType"}
    if action == "finish":
        return _finish(game_id, player_id, player, gp_table, game_meta, payload)
    return _start(game_id, player_id, player, gp_table, game_meta, attempt_id)
