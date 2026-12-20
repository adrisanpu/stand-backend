"""Token-facing, server-authoritative single-phone social games.

The public player POST uses action=play, move, revision and requestId. Moves are
code/reset (LETRAS).
Only the initiating phone advances the pair's quiz; no phone synchronization is
implied. Validation and its awards precede the optional cross quiz, as in the
original game. Public assignments never serialize stored quiz expectations.
"""
import os
import re
import time
from copy import deepcopy

from stand_common import event_runtime, game_forms, kivly_registration, rewards as stack_prizes, game_lifecycle
from stand_common.games.letras.word import letras_word_from_game_meta
from stand_common.utils import _iso_now, get_game_type_blob, mask_email

TYPES = frozenset({"LETRAS"})


class PlayError(Exception):
    def __init__(self, code, status=409):
        self.code, self.status = code, status


def now_ms():
    return int(time.time() * 1000)


def label(player):
    return player.get("username") or mask_email(player.get("email") or "") or "Jugador"


def _state(player):
    return player.get("mobilePlay") or {"revision": 0, "phase": "idle"}


def _eligible(dynamo, meta, player):
    kivly_registration.require_player(dynamo, meta, player)
    game_forms.require(meta, player, "after_registration")
    blob = get_game_type_blob(player, meta["gameType"])
    if "formConfig" not in meta and blob.get("quizRequired") and not blob.get("quizCompleted"):
        raise PlayError("QuizRequired")


def assignment(meta, player):
    gt = meta["gameType"]
    if game_forms.pending(meta, player, "after_registration"):
        return {
            "gameType": gt, "playerId": int(player["playerId"]), "displayName": label(player),
            "validationCode": player.get("validationCode"), "validated": bool(player.get("validated")),
            "play": {"revision": 0, "phase": "idle"},
        }
    blob, state = get_game_type_blob(player, gt), _state(player)
    play = {k: state[k] for k in ("revision", "phase", "expiresAt", "word", "slots", "strikes",
                                 "roundIndex", "result", "participants", "lastCorrect") if k in state}
    play["serverNow"] = now_ms()
    if gt == "LETRAS":
        play.pop("expiresAt", None)
        play.setdefault("word", letras_word_from_game_meta(meta))
        play.setdefault("slots", [None] * len(play["word"]))
        if play.get("phase") == "expired":
            play["phase"] = "collecting" if any(play.get("slots") or []) else "idle"
    result = {
        "gameType": gt, "playerId": int(player["playerId"]), "displayName": label(player),
        "validationCode": player.get("validationCode"), "validated": bool(player.get("validated")),
        "play": play,
    }
    if gt == "LETRAS":
        result["letter"] = blob.get("letter")
    return result


def _persist(dynamo, meta, player, old, state, validated_players):
    values = {":state": state}
    condition = "attribute_exists(playerId)"
    if player.get("mobilePlay") is not None:
        condition += " AND mobilePlay = :previous"
        values[":previous"] = old
    else:
        condition += " AND attribute_not_exists(mobilePlay)"
    update = "SET mobilePlay = :state"
    own_validated = any(p["playerId"] == player["playerId"] for p in validated_players)
    if own_validated:
        update += ", validated = :yes, validatedAt = :now"
        condition += " AND (attribute_not_exists(validated) OR validated = :no)"
        values.update({":yes": True, ":no": False, ":now": _iso_now()})
    ops = [{"Update": {"TableName": os.environ["GAMEPLAYER_TABLE"],
                      "Key": {"gameId": meta["gameId"], "playerId": player["playerId"]},
                      "UpdateExpression": update, "ConditionExpression": condition,
                      "ExpressionAttributeValues": values}}]
    for partner in validated_players:
        if partner["playerId"] == player["playerId"]:
            continue
        ops.append({"Update": {
            "TableName": os.environ["GAMEPLAYER_TABLE"],
            "Key": {"gameId": meta["gameId"], "playerId": partner["playerId"]},
            "UpdateExpression": "SET validated = :yes, validatedAt = :now",
            "ConditionExpression": "attribute_exists(playerId) AND (attribute_not_exists(validated) OR validated = :no)",
            "ExpressionAttributeValues": {":yes": True, ":no": False, ":now": _iso_now()},
        }})
    if validated_players:
        ops.append(event_runtime.validate_action(meta["gameId"], len(validated_players), _iso_now()))
    ops.insert(0, stack_prizes.game_update(
        meta, "", {":yes": True},
        extra=" AND (attribute_not_exists(isActive) OR isActive = :yes)"
              " AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)"
              " AND attribute_not_exists(deletionStartedAt)"))
    try:
        stack_prizes.transact(dynamo, ops)
    except stack_prizes.PrizeError:
        raise PlayError("PlayChanged") from None


def reconcile_awards(dynamo, meta, player):
    """Idempotent award outbox also runs on resume after a lost response."""
    state = _state(player)
    for pid in state.get("validatedIds") or []:
        target = dynamo.Table(os.environ["GAMEPLAYER_TABLE"]).get_item(
            Key={"gameId": meta["gameId"], "playerId": pid}, ConsistentRead=True,
        ).get("Item")
        if target and target.get("validated"):
            game_lifecycle.issue_native_award(dynamo, meta, target, "validation")


def act(dynamo, meta, player, body):
    gt = meta["gameType"]
    if gt not in TYPES:
        raise PlayError("UnsupportedGameType", 400)
    if (not meta.get("isActive", True) or meta.get("lifecycleState", "active") != "active"
            or meta.get("archivedAt")):
        raise PlayError("GameInactive", 403)
    _eligible(dynamo, meta, player)
    if set(body) - {"gameId", "playerToken", "action", "move", "revision", "requestId", "code", "answer"}:
        raise PlayError("InvalidPlayFields", 400)
    request_id = body.get("requestId")
    if not isinstance(request_id, str) or not re.fullmatch(r"[a-zA-Z0-9_-]{8,80}", request_id):
        raise PlayError("InvalidRequestId", 400)
    old = _state(player)
    if old.get("lastRequestId") == request_id:
        reconcile_awards(dynamo, meta, player)
        return
    if type(body.get("revision")) is not int or body["revision"] != old["revision"]:
        raise PlayError("PlayChanged")
    state = deepcopy(old)
    move, clock = body.get("move"), now_ms()
    table = dynamo.Table(os.environ["GAMEPLAYER_TABLE"])
    validated = []
    if gt == "LETRAS":
        if move == "reset":
            if old["phase"] == "finished" or player.get("validated"):
                raise PlayError("AlreadyFinished")
            state = {"phase": "idle"}
        elif move == "code":
            if old["phase"] == "finished" or player.get("validated"):
                raise PlayError("AlreadyFinished")
            word = letras_word_from_game_meta(meta)
            if len(word) > 40:
                raise PlayError("InvalidWord", 400)
            if old["phase"] == "idle" or not isinstance(state.get("slots"), list):
                state = {"phase": "collecting", "word": word, "slots": [None] * len(word),
                         "codes": [], "playerIds": []}
            else:
                state["phase"] = "collecting"
                state.pop("expiresAt", None)
                state.setdefault("word", word)
                state.setdefault("slots", [None] * len(state["word"]))
                state.setdefault("codes", [])
                state.setdefault("playerIds", [])
            code = body.get("code")
            if not isinstance(code, str) or not re.fullmatch(r"[0-9]{4}", code):
                raise PlayError("InvalidCode", 400)
            if code in state["codes"]:
                raise PlayError("CodeAlreadyUsed")
            candidates = event_runtime.players_by_code(dynamo, table, meta["gameId"], code)
            if len(candidates) != 1:
                raise PlayError("CodeNotFound", 400)
            target = candidates[0]
            _eligible(dynamo, meta, target)
            if target.get("validated"):
                raise PlayError("AlreadyValidated")
            letter = get_game_type_blob(target, gt).get("letter")
            index = next((i for i, char in enumerate(state["word"])
                          if char == letter and state["slots"][i] is None), None)
            if index is None:
                raise PlayError("LetterNotNeeded", 400)
            state["slots"][index] = letter
            state["codes"].append(code)
            state["playerIds"].append(int(target["playerId"]))
            if all(state["slots"]):
                if int(player["playerId"]) not in state["playerIds"]:
                    raise PlayError("MustIncludeOwnCode", 403)
                for pid in state["playerIds"]:
                    target = table.get_item(Key={"gameId": meta["gameId"], "playerId": pid},
                                            ConsistentRead=True).get("Item")
                    if not target:
                        raise PlayError("CodeNotFound", 400)
                    _eligible(dynamo, meta, target)
                    validated.append(target)
                state.update({"phase": "finished", "result": "won"})
        else:
            raise PlayError("InvalidMove", 400)
    else:
        raise PlayError("InvalidMove", 400)
    state.update({"revision": int(old["revision"]) + 1, "lastRequestId": request_id})
    if validated:
        state["validatedIds"] = [int(p["playerId"]) for p in validated]
    _persist(dynamo, meta, player, old, state, validated)
    reconcile_awards(dynamo, meta, {**player, "mobilePlay": state})
