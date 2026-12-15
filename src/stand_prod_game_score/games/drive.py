"""Atomic DRIVE single-attempt lifecycle and idempotent distance submission."""

import hashlib
import json
import os
import re
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from stand_common import drive as drive_rules
from stand_common import stack as stack_common, stack_prizes
from stand_common.utils import get_game_type_blob

_ATTEMPT_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,128}$")
_START_FIELDS = {"action", "gameId", "playerId", "attemptId"}
_FINISH_FIELDS = {"action", "gameId", "playerId", "attemptId", "distance", "reason"}


def _now() -> datetime:
    return datetime.now(timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _err(code: str, message: str, **extra) -> dict:
    return {"ok": False, "error": code, "message": message, **extra}


def _valid_attempt_id(value) -> bool:
    return isinstance(value, str) and bool(_ATTEMPT_ID_RE.match(value))


def _evidence_hash(attempt_id: str, distance: int) -> str:
    raw = json.dumps({"attemptId": attempt_id, "distance": distance}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _finished_result(game_id: str, player_id: int, player: dict, gp_table) -> dict:
    blob = get_game_type_blob(player, "DRIVE")
    attempt = blob.get("attempt") or {}
    score = int(blob["score"])
    score_updated_at = blob.get("scoreUpdatedAt") or attempt.get("finishedAt")
    rank = stack_common.player_rank(
        game_id,
        player_id,
        gp_table,
        game_type="DRIVE",
    )
    return {
        "ok": True,
        "gameId": game_id,
        "playerId": player_id,
        "attemptId": attempt.get("attemptId"),
        "status": "finished",
        "configVersion": attempt.get("configVersion", drive_rules.CONFIG_VERSION),
        "score": score,
        "scoreUpdatedAt": score_updated_at,
        "finishedAt": attempt.get("finishedAt") or score_updated_at,
        "rank": rank,
    }


def _start_result(game_id: str, player_id: int, attempt: dict) -> dict:
    return {
        "ok": True,
        "gameId": game_id,
        "playerId": player_id,
        "attemptId": attempt["attemptId"],
        "status": "started",
        "configVersion": attempt.get("configVersion", drive_rules.CONFIG_VERSION),
        "startedAt": attempt["startedAt"],
        "configSnapshot": attempt.get("configSnapshot", dict(drive_rules.DRIVE_CONFIG)),
    }


def _start_attempt(meta: dict, body: dict, gp_table) -> dict:
    if not set(body.keys()).issubset(_START_FIELDS):
        return _err("InvalidDriveFields", "Unexpected fields in DRIVE start request.")
    attempt_id = body.get("attemptId")
    if not _valid_attempt_id(attempt_id):
        return _err("InvalidAttemptId", "attemptId must be a 1-128 char alphanumeric/_/- string.")

    game_id = meta["gameId"]
    player_id = int(body["playerId"])
    try:
        config = drive_rules.game_config(meta)
    except ValueError as exc:
        return _err("InvalidDriveConfig", str(exc))

    player = gp_table.get_item(
        Key={"gameId": game_id, "playerId": player_id},
        ConsistentRead=True,
    ).get("Item")
    if not player:
        return _err("PlayerNotFound", "Player does not exist in this game.")

    blob = get_game_type_blob(player, "DRIVE")
    existing = blob.get("attempt") if isinstance(blob.get("attempt"), dict) else None
    if existing:
        if existing.get("attemptId") == attempt_id:
            status = existing.get("status")
            if status == "started":
                return _start_result(game_id, player_id, existing)
            if status == "finished" and "score" in blob:
                return _finished_result(game_id, player_id, player, gp_table)
            if status in ("expired", "excluded"):
                return _err("AttemptExpired", "Attempt has already closed.", attemptId=attempt_id)
        return _err("AttemptAlreadyStarted", "Player has already used their DRIVE attempt.")
    if "score" in blob:
        return _err("AttemptAlreadyStarted", "Player already has a recorded DRIVE distance.")

    now = _now()
    attempt = {
        "attemptId": attempt_id,
        "status": "started",
        "startedAt": _iso(now),
        "configVersion": drive_rules.CONFIG_VERSION,
        "configSnapshot": config,
    }

    if "stackPrizeProgram" in meta or os.environ.get("STACK_PRIZES_TABLE"):
        try:
            stack_prizes.start(boto3.resource("dynamodb"), meta, player, attempt, game_type="DRIVE")
            return _start_result(game_id, player_id, attempt)
        except stack_prizes.PrizeError as exc:
            return _err(exc.code, exc.message)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("ConditionalCheckFailedException", "TransactionCanceledException"):
                raise
    else:
        try:
            gp_table.update_item(
                Key={"gameId": game_id, "playerId": player_id},
                UpdateExpression="SET #type.#g.#attempt = :attempt",
                ConditionExpression=(
                    "attribute_exists(gameId) AND attribute_not_exists(#type.#g.#attempt) "
                    "AND attribute_not_exists(#type.#g.#score)"
                ),
                ExpressionAttributeNames={
                    "#type": "type",
                    "#g": "DRIVE",
                    "#attempt": "attempt",
                    "#score": "score",
                },
                ExpressionAttributeValues={":attempt": attempt},
            )
            return _start_result(game_id, player_id, attempt)
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    # Concurrent start conflict recovery
    current = gp_table.get_item(Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True).get("Item") or {}
    c_blob = get_game_type_blob(current, "DRIVE")
    winner = c_blob.get("attempt") if isinstance(c_blob.get("attempt"), dict) else None
    if winner and winner.get("attemptId") == attempt_id:
        if winner.get("status") == "started":
            return _start_result(game_id, player_id, winner)
        if winner.get("status") == "finished" and "score" in c_blob:
            return _finished_result(game_id, player_id, current, gp_table)
    return _err("AttemptAlreadyStarted", "Player has already used their DRIVE attempt.")


def _finish_attempt(meta: dict, body: dict, gp_table) -> dict:
    if not set(body.keys()).issubset(_FINISH_FIELDS):
        return _err("InvalidDriveFields", "Unexpected fields in DRIVE finish request.")
    attempt_id = body.get("attemptId")
    if not _valid_attempt_id(attempt_id):
        return _err("InvalidAttemptId", "attemptId must be a 1-128 char alphanumeric/_/- string.")

    try:
        drive_rules.game_config(meta)
    except ValueError as exc:
        return _err("InvalidDriveConfig", str(exc))

    try:
        distance = drive_rules.validate_distance(body.get("distance"))
    except ValueError as exc:
        return _err("InvalidDistance", str(exc))

    try:
        reason = drive_rules.validate_finish_reason(body.get("reason"))
    except ValueError as exc:
        return _err("InvalidDriveFields", str(exc))

    game_id = meta["gameId"]
    player_id = int(body["playerId"])
    player = gp_table.get_item(Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True).get("Item")
    if not player:
        return _err("PlayerNotFound", "Player does not exist in this game.")

    blob = get_game_type_blob(player, "DRIVE")
    attempt = blob.get("attempt") if isinstance(blob.get("attempt"), dict) else None
    if not attempt:
        return _err("AttemptNotStarted", "Start a DRIVE attempt before submitting a distance.")
    if attempt.get("attemptId") != attempt_id:
        return _err("AttemptConflict", "Submitted attemptId does not match the active DRIVE attempt.")

    ev_hash = _evidence_hash(attempt_id, distance)
    status = attempt.get("status")
    if status == "finished":
        stored_hash = attempt.get("evidenceHash")
        if stored_hash == ev_hash or (stored_hash is None and int(blob.get("score", -1)) == distance):
            return _finished_result(game_id, player_id, player, gp_table)
        return _err("AttemptConflict", "Attempt was already finished with a different distance.")
    if status in ("expired", "excluded"):
        return _err("AttemptExpired", "Attempt has already closed without a confirmed distance.")
    if status != "started":
        return _err("AttemptConflict", "Attempt is not in a finishable state.")

    finished_iso = _iso(_now())
    final_attempt = {
        **attempt,
        "status": "finished",
        "finishedAt": finished_iso,
        "finishReason": reason,
        "evidenceHash": ev_hash,
    }

    if "stackPrizeProgram" in meta or os.environ.get("STACK_PRIZES_TABLE"):
        try:
            stack_prizes.finish(
                boto3.resource("dynamodb"),
                meta,
                player,
                final_attempt,
                distance,
                game_type="DRIVE",
            )
        except stack_prizes.PrizeError as exc:
            return _err(exc.code, exc.message)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("ConditionalCheckFailedException", "TransactionCanceledException"):
                raise
            current = gp_table.get_item(Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True).get("Item") or {}
            c_blob = get_game_type_blob(current, "DRIVE")
            winner = c_blob.get("attempt") or {}
            if winner.get("status") == "finished" and winner.get("evidenceHash") == ev_hash:
                return _finished_result(game_id, player_id, current, gp_table)
            return _err("AttemptConflict", "Attempt state changed concurrently.")
    else:
        try:
            gp_table.update_item(
                Key={"gameId": game_id, "playerId": player_id},
                UpdateExpression="SET #type.#g.#attempt = :attempt, #type.#g.#score = :score, #type.#g.#updated = :updated",
                ConditionExpression=(
                    "#type.#g.#attempt.#status = :started AND "
                    "#type.#g.#attempt.#attemptId = :attemptId AND "
                    "attribute_not_exists(#type.#g.#score)"
                ),
                ExpressionAttributeNames={
                    "#type": "type",
                    "#g": "DRIVE",
                    "#attempt": "attempt",
                    "#score": "score",
                    "#updated": "scoreUpdatedAt",
                    "#status": "status",
                    "#attemptId": "attemptId",
                },
                ExpressionAttributeValues={
                    ":attempt": final_attempt,
                    ":score": distance,
                    ":updated": finished_iso,
                    ":started": "started",
                    ":attemptId": attempt_id,
                },
            )
        except ClientError as exc:
            if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise
            current = gp_table.get_item(Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True).get("Item") or {}
            c_blob = get_game_type_blob(current, "DRIVE")
            winner = c_blob.get("attempt") or {}
            if winner.get("status") == "finished" and winner.get("evidenceHash") == ev_hash:
                return _finished_result(game_id, player_id, current, gp_table)
            return _err("AttemptConflict", "Attempt state changed concurrently.")

    final_player = {
        **player,
        "type": {
            **(player.get("type") or {}),
            "DRIVE": {
                **blob,
                "attempt": final_attempt,
                "score": distance,
                "scoreUpdatedAt": finished_iso,
            },
        },
    }
    return _finished_result(game_id, player_id, final_player, gp_table)


def handle_score(game_meta: dict, body: dict, gp_table) -> dict:
    if (game_meta.get("gameType") or "").upper() != "DRIVE":
        return _err("InvalidGameType", "Game is not DRIVE.")
    action = body.get("action")
    if action == "start":
        return _start_attempt(game_meta, body, gp_table)
    if action == "finish":
        return _finish_attempt(game_meta, body, gp_table)
    return _err("InvalidDriveAction", "DRIVE score requests require action 'start' or 'finish'.")
