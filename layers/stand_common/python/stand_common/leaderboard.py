"""Bounded live standings and immutable, cycle-scoped results for settlement."""
import os
from datetime import timezone
from decimal import Decimal, InvalidOperation

import boto3
from boto3.dynamodb.conditions import Key

from stand_common.game_access import RANKING_GAMES
from stand_common.utils import _iso_now, _parse_iso, get_game_type_blob, log, mask_email


INDEX_UPDATE = ", leaderboardId = :leaderboardId, leaderboardKey = :leaderboardKey"
_PAGE = 98  # One transaction: event guard, page checkpoint and up to 98 positions.


def _number_key(value):
    # DynamoDB numbers have at most 38 significant digits. Avoid float conversion
    # and Decimal arithmetic (which otherwise rounds at the current precision).
    if not value:
        return "1"
    digits = "".join(map(str, value.as_tuple().digits)).rstrip("0")
    magnitude = f"{value.adjusted() + 200:03d}{digits:0<38}"
    if value < 0:
        return "0" + magnitude.translate(str.maketrans("0123456789", "9876543210"))
    return "2" + magnitude


def _order(game_type, player):
    pid = player.get("playerId")
    if (isinstance(pid, bool) or not isinstance(pid, (int, Decimal))
            or not Decimal(pid).is_finite() or pid <= 0 or pid != int(pid)):
        return None
    blob = get_game_type_blob(player, game_type)
    score = blob.get("score")
    if game_type == "T1MER":
        try:
            value = Decimal(str(score))
            if not value.is_finite() or not Decimal(str(blob.get("timer"))).is_finite():
                return None
        except InvalidOperation:
            return None
        return f"{_number_key(value)}#{int(pid):0126d}"
    attempt = blob.get("attempt") or {}
    if (game_type not in RANKING_GAMES or isinstance(score, bool)
            or not isinstance(score, (int, Decimal)) or not Decimal(score).is_finite()
            or score < 0 or score != int(score) or attempt.get("status") != "finished"):
        return None
    finished = _parse_iso(attempt.get("finishedAt"))
    if finished is None or finished.tzinfo is None:
        return None
    timestamp = finished.astimezone(timezone.utc).isoformat(timespec="microseconds")
    return f"{_number_key(Decimal(score).copy_negate())}#{timestamp}#{int(pid):0126d}"


def index_fields(game_type, player):
    """Pure migration/write projection. Unscored and invalid results stay sparse."""
    order = _order(game_type, player)
    return {"leaderboardId": player["gameId"], "leaderboardKey": order} if order else {}


def score_values(game_type, game_id, player_id, score, *, attempt=None, timer=None):
    fields = index_fields(game_type, {
        "gameId": game_id, "playerId": player_id,
        "type": {game_type: {"score": score, "attempt": attempt, "timer": timer}},
    })
    return {":leaderboardId": fields["leaderboardId"], ":leaderboardKey": fields["leaderboardKey"]}


def _players(gp_table, game_id, limit):
    if limit is None:  # Business decisions only; a GSI is never authoritative.
        query = {"KeyConditionExpression": Key("gameId").eq(game_id), "ConsistentRead": True}
    else:
        query = {"IndexName": "leaderboard", "KeyConditionExpression": Key("leaderboardId").eq(game_id),
                 "Limit": limit}
    while True:
        page = gp_table.query(**query)
        rows = page.get("Items") or []
        yield from rows
        if not page.get("LastEvaluatedKey"):
            return
        if limit is not None:
            if not len(rows):
                return
            query["Limit"] -= len(rows)
            if query["Limit"] <= 0:
                return
        query["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def ranked(game_type, players, cutoff=None):
    entries = []
    for player in players:
        order = _order(game_type, player)
        if not order:
            continue
        blob = get_game_type_blob(player, game_type)
        row = {k: player[k] for k in ("playerId", "username", "participantPhotoKey") if k in player}
        row["score"] = blob["score"]
        if game_type == "T1MER":
            if cutoff and blob.get("scoreUpdatedAt", "") > cutoff:
                continue
            row["timer"] = blob["timer"]
            if player.get("email") and not (player.get("username") or "").strip():
                row["email"] = mask_email(player["email"])
        else:
            row["finishedAt"] = blob["attempt"]["finishedAt"]
        entries.append((order, row))
    entries.sort(key=lambda pair: pair[0])
    return [dict(row, rank=i) for i, (_, row) in enumerate(entries, 1)]


def rank_at_finish(gp_table, game_id, game_type, player_id, candidate_key):
    # The enclosing transaction fences this consistent read with the event revision.
    return 1 + sum(
        1 for player in _players(gp_table, game_id, None)
        if player.get("playerId") != player_id
        and (order := _order(game_type, player)) and order < candidate_key
    )


def _read(table, game_id, key):
    return table.get_item(Key={"gameId": game_id, "key": key}, ConsistentRead=True).get("Item")


def _snapshot(meta):
    if not meta or meta.get("isActive", True) or not meta.get("closeCycle"):
        return None, None
    table = boto3.resource("dynamodb").Table(os.environ["LEADERBOARD_TABLE"])
    return table, _read(table, meta["gameId"], meta["closeCycle"])


def _pages(table, manifest, limit):
    rows = []
    for offset in range(0, min(limit, int(manifest["count"])), _PAGE):
        page = _read(table, manifest["gameId"], f"{manifest['prefix']}#page#{offset}")
        rows.extend(page["results"])
    return rows[:limit]


def ranking(game_id, game_type, gp_table, limit, *, label, profile_pic_url_fn, meta=None):
    if limit is not None:
        limit = min(100, limit) if limit > 0 else 10
    table, manifest = _snapshot(meta) if limit is not None else (None, None)
    if manifest:
        rows = _pages(table, manifest, limit)
    else:
        rows = ranked(game_type, _players(gp_table, game_id, limit))[:limit]
    results = []
    for row in rows:
        entry = {
            "playerId": int(row["playerId"]), "rank": int(row["rank"]), "username": label(row),
            "profilePicUrl": profile_pic_url_fn(row) if profile_pic_url_fn else None,
            "score": int(row["score"]) if game_type != "T1MER" or row["score"] == int(row["score"])
            else float(row["score"]),
        }
        if game_type == "T1MER":
            entry["timer"] = float(row["timer"])
        else:
            entry["finishedAt"] = row["finishedAt"]
        results.append(entry)
    return {"ok": True, "results": results, "provisional": not manifest,
            **({"closeCycle": manifest["key"], "finalizedAt": manifest["finalizedAt"]} if manifest else {})}


def position(game_id, game_type, gp_table, player_id, *, meta=None):
    try:
        table, manifest = _snapshot(meta)
        if manifest:
            row = _read(table, game_id, f"{manifest['prefix']}#player#{int(player_id)}")
            return {"rank": int(row["rank"]) if row else None, "provisional": False,
                    "closeCycle": manifest["key"]}
        rows = ranked(game_type, _players(gp_table, game_id, 10))
        rank = next((r["rank"] for r in rows[:10] if r["playerId"] == player_id), None)
    except Exception as exc:
        # A separate display lookup must not turn a committed score into a failed attempt.
        log("leaderboard_position_unavailable", {"error": type(exc).__name__})
        rank = None
    return {"rank": rank, "provisional": True}


def snapshot_pages(prefix, rows):
    for offset in range(0, len(rows), _PAGE):
        page = rows[offset:offset + _PAGE]
        yield f"{prefix}#page#{offset}", page, [
            {"key": f"{prefix}#player#{int(row['playerId'])}", "rank": row["rank"]} for row in page
        ]


def freeze(dynamo, meta, players):
    """After pending attempts drain, atomically publish only a complete, fenced cycle."""
    from stand_common import rewards as prizes

    game_id, cycle = meta["gameId"], meta["closeCycle"]
    table = dynamo.Table(os.environ["LEADERBOARD_TABLE"])
    manifest = _read(table, game_id, cycle)
    if manifest:
        return _pages(table, manifest, int(manifest["count"]))
    revision = meta["rewardRevision"]
    prefix = f"{cycle}#{revision}"
    guard = {"ConditionCheck": {
        "TableName": os.environ["GAMES_TABLE"], "Key": {"gameId": game_id},
        "ConditionExpression": (
            "lifecycleState = :closing AND closeCycle = :cycle AND isActive = :inactive "
            "AND rewardRevision = :revision AND attribute_not_exists(archivedAt) "
            "AND attribute_not_exists(deletionStartedAt) AND attribute_not_exists(deletedAt)"
        ),
        "ExpressionAttributeValues": {":closing": "closing", ":cycle": cycle,
                                      ":inactive": False, ":revision": revision},
    }}

    def put(key, **data):
        return {"Put": {"TableName": os.environ["LEADERBOARD_TABLE"],
                        "Item": {"gameId": game_id, "key": key, **data},
                        "ConditionExpression": "attribute_not_exists(gameId)"}}

    rows = ranked(meta["gameType"], players, meta.get("closingStartedAt"))
    for key, page, positions in snapshot_pages(prefix, rows):
        if _read(table, game_id, key):
            continue
        prizes.transact(dynamo, [guard, put(key, results=page), *(put(**pos) for pos in positions)])
    prizes.transact(dynamo, [guard, put(cycle, prefix=prefix, count=len(rows), finalizedAt=_iso_now())])
    return rows
