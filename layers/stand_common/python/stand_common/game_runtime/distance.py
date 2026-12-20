"""Shared DRIVE/CROSS single-attempt lifecycle and idempotent distance submission."""

import hashlib
import json
import os
import re
from datetime import datetime, timezone

import boto3
from botocore.exceptions import ClientError

from stand_common.games.drive import rules as drive_rules
from stand_common.games.cross import rules as cross_rules
from stand_common import kivly_registration, leaderboard, auto_close as stack_auto_close
from stand_common.game_access import DISTANCE_GAMES, KIVLY_GAMES
from stand_common.games.stack import rules as stack_common
from stand_common import rewards as stack_prizes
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
    return isinstance(value, str) and bool(_ATTEMPT_ID_RE.fullmatch(value))


def _evidence_hash(attempt_id: str, distance: int) -> str:
    raw = json.dumps({"attemptId": attempt_id, "distance": distance}, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _finished_result(game_type, game_id, player_id, player, gp_table):
    blob = get_game_type_blob(player, game_type)
    attempt = blob.get("attempt") or {}
    score = int(blob["score"])
    score_updated_at = blob.get("scoreUpdatedAt") or attempt.get("finishedAt")
    rank = blob["rankAtFinish"] if "rankAtFinish" in blob else stack_common.player_rank(
        game_id,
        player_id,
        gp_table,
        game_type=game_type,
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
        "provisional": True,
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


def _existing_start(game_type, player, attempt_id, gp_table):
    game_id, player_id = player["gameId"], int(player["playerId"])
    blob = get_game_type_blob(player, game_type)
    existing = blob.get("attempt") if isinstance(blob.get("attempt"), dict) else None
    if existing:
        if existing.get("attemptId") == attempt_id:
            status = existing.get("status")
            if status == "started":
                if game_type == "CROSS":
                    try:
                        cross_rules.validate_config(existing.get("configSnapshot"), base={})
                    except ValueError as exc:
                        return _err("InvalidCrossConfig", str(exc))
                return _start_result(game_id, player_id, existing)
            if status == "finished" and "score" in blob:
                return _finished_result(game_type, game_id, player_id, player, gp_table)
            if status in ("expired", "excluded"):
                return _err("AttemptExpired", "Attempt has already closed.", attemptId=attempt_id)
        return _err("AttemptAlreadyStarted", f"Player has already used their {game_type} attempt.")
    if "score" in blob:
        return _err("AttemptAlreadyStarted", f"Player already has a recorded {game_type} distance.")


def _start_attempt(meta, player, attempt_id, gp_table, config):
    game_type, game_id, player_id = meta["gameType"], meta["gameId"], int(player["playerId"])
    existing = _existing_start(game_type, player, attempt_id, gp_table)
    if existing:
        return existing
    if meta.get("rewardState", "open") != "open" or stack_auto_close.starts_closed(meta):
        return _err("StackClosing", "Starts are closed.")

    now = _now()
    attempt = {
        "attemptId": attempt_id,
        "status": "started",
        "startedAt": _iso(now),
        "configVersion": config["configVersion"],
        "configSnapshot": config,
    }

    if "rewardProgram" in meta or os.environ.get("AWARDS_TABLE"):
        try:
            stack_prizes.start(boto3.resource("dynamodb"), meta, player, attempt, game_type=game_type)
            return _start_result(game_id, player_id, attempt)
        except stack_prizes.PrizeError as exc:
            if exc.code != "StackPrizeConflict":
                return _err(exc.code, exc.code)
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
                    "#g": game_type,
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
    if not current:
        return _err("PlayerNotFound", "Player does not exist in this game.")
    return (_existing_start(game_type, current, attempt_id, gp_table)
            or _err("StackPrizeConflict", "Event changed; retry with the same attemptId."))


def _finish_attempt(meta, body, player, gp_table, rules):
    game_type = meta["gameType"]
    attempt_id = body.get("attemptId")

    try:
        distance = drive_rules.validate_distance(body.get("distance"))
    except ValueError as exc:
        return _err("InvalidDistance", str(exc))

    try:
        reason = rules.validate_finish_reason(body.get("reason"))
    except ValueError as exc:
        return _err(f"Invalid{game_type.title()}Fields", str(exc))

    game_id = meta["gameId"]
    player_id = int(body["playerId"])
    blob = get_game_type_blob(player, game_type)
    attempt = blob.get("attempt") if isinstance(blob.get("attempt"), dict) else None
    if not attempt:
        return _err("AttemptNotStarted", f"Start a {game_type} attempt before submitting a distance.")
    if attempt.get("attemptId") != attempt_id:
        return _err("AttemptConflict", f"Submitted attemptId does not match the active {game_type} attempt.")

    ev_hash = _evidence_hash(attempt_id, distance)
    status = attempt.get("status")
    if status == "finished":
        stored_hash = attempt.get("evidenceHash")
        if stored_hash == ev_hash or (stored_hash is None and int(blob.get("score", -1)) == distance):
            return _finished_result(game_type, game_id, player_id, player, gp_table)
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

    deadline = stack_auto_close.finish_deadline(meta)
    if meta.get("rewardState") == "closed" or (deadline is not None and _now().timestamp() >= deadline):
        return _err("StackClosed", "Event has closed.")
    try:
        if "rewardProgram" in meta or os.environ.get("AWARDS_TABLE"):
            rank = stack_prizes.finish(
                boto3.resource("dynamodb"),
                meta,
                player,
                final_attempt,
                distance,
                game_type=game_type,
            )
            blob = {**blob, "rankAtFinish": rank}
        else:
            gp_table.update_item(
                Key={"gameId": game_id, "playerId": player_id},
                UpdateExpression=("SET #type.#g.#attempt = :attempt, #type.#g.#score = :score, "
                                  "#type.#g.#updated = :updated" + leaderboard.INDEX_UPDATE),
                ConditionExpression=(
                    "#type.#g.#attempt.#status = :started AND "
                    "#type.#g.#attempt.#attemptId = :attemptId AND "
                    "attribute_not_exists(#type.#g.#score)"
                ),
                ExpressionAttributeNames={
                    "#type": "type",
                    "#g": game_type,
                    "#attempt": "attempt",
                    "#score": "score",
                    "#updated": "scoreUpdatedAt",
                    "#status": "status",
                    "#attemptId": "attemptId",
                },
                ExpressionAttributeValues={
                    ":attempt": final_attempt,
                    ":score": distance,
                    **leaderboard.score_values(game_type, game_id, player_id, distance, attempt=final_attempt),
                    ":updated": finished_iso,
                    ":started": "started",
                    ":attemptId": attempt_id,
                },
            )
    except (stack_prizes.PrizeError, ClientError) as exc:
        if isinstance(exc, stack_prizes.PrizeError):
            if exc.code != "StackPrizeConflict":
                return _err(exc.code, exc.code)
        elif exc.response["Error"]["Code"] not in ("ConditionalCheckFailedException", "TransactionCanceledException"):
            raise
        current = gp_table.get_item(Key={"gameId": game_id, "playerId": player_id}, ConsistentRead=True).get("Item") or {}
        winner = get_game_type_blob(current, game_type).get("attempt") or {}
        if winner.get("status") == "finished" and winner.get("evidenceHash") == ev_hash:
            return _finished_result(game_type, game_id, player_id, current, gp_table)
        if winner.get("status") == "started" and winner.get("attemptId") == attempt_id:
            return _err("StackPrizeConflict", "Event changed; retry with the same attemptId.")
        return _err("AttemptConflict", "Attempt state changed concurrently.")

    final_player = {
        **player,
        "type": {
            **(player.get("type") or {}),
            game_type: {
                **blob,
                "attempt": final_attempt,
                "score": distance,
                "scoreUpdatedAt": finished_iso,
            },
        },
    }
    return _finished_result(game_type, game_id, player_id, final_player, gp_table)


def handle_score(game_meta: dict, body: dict, gp_table) -> dict:
    game_type = game_meta.get("gameType")
    if game_type not in DISTANCE_GAMES:
        return _err("InvalidGameType", "Expected a distance game.")
    rules = cross_rules if game_type == "CROSS" else drive_rules
    action = body.get("action")
    if action not in ("start", "finish"):
        return _err(f"Invalid{game_type.title()}Action", f"{game_type} requires action 'start' or 'finish'.")
    if set(body) - (_START_FIELDS if action == "start" else _FINISH_FIELDS):
        return _err(f"Invalid{game_type.title()}Fields", f"Unexpected fields in {game_type} {action} request.")
    attempt_id = body.get("attemptId")
    if not _valid_attempt_id(attempt_id):
        return _err("InvalidAttemptId", "attemptId must be a 1-128 char alphanumeric/_/- string.")
    if not game_meta.get("isActive", True) and not (
        action == "finish" and game_meta.get("rewardState") == "closing"
    ):
        return _err("GameInactive", "Event is inactive.")
    try:
        config = rules.game_config(game_meta)
    except ValueError as exc:
        return _err(f"Invalid{game_type.title()}Config", str(exc))
    try:
        player_id = int(body.get("playerId") or 0)
    except (TypeError, ValueError, OverflowError):
        return _err("InvalidPlayerId", "Invalid playerId.")
    if player_id < 1 or isinstance(body.get("playerId"), (bool, float)):
        return _err("InvalidPlayerId", "Invalid playerId.")
    player = gp_table.get_item(
        Key={"gameId": game_meta["gameId"], "playerId": player_id}, ConsistentRead=True,
    ).get("Item")
    if not player:
        return _err("PlayerNotFound", "Player does not exist in this game.")
    if game_type in KIVLY_GAMES:
        try:
            dynamo = boto3.resource("dynamodb")
            resolved = kivly_registration.apply_account_settings(dynamo, game_meta)
            kivly_registration.require_player(dynamo, resolved, player)
        except kivly_registration.ERRORS as exc:
            return kivly_registration.error_response(exc)[1]
    if action == "start":
        return _start_attempt(game_meta, player, attempt_id, gp_table, config)
    return _finish_attempt(game_meta, body, player, gp_table, rules)
