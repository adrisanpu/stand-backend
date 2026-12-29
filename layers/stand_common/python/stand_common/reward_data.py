"""Deterministic reward and registration projections shared with offline migration."""
import hashlib
import json
from collections import defaultdict

TASK_KINDS = ("auto_close", "lifecycle", "close", "grant", "instagram_claim", "instagram_raffle", "raffle_notice", "raffle_draw")
POINTER_PREFIX = "PLAYER#"


def player_prefix(player_id):
    return f"{POINTER_PREFIX}{int(player_id):020d}#"


def task_item(row):
    task = dict(row)
    if task.get("work") in ("pending", task["kind"]):
        task["work"] = task["kind"]
        task["dueAt"] = max(task.get("dueAt", 0), task.get("leaseUntil", 0))
    return task


def player_pointers(rows):
    """Group one player's units and ledger to fit even an 80-unit atomic grant."""
    groups = defaultdict(set)
    for row in rows:
        if row["id"].startswith(("award_", "allocation_")) or row.get("kind") == "allocation":
            groups[row["gameId"], int(row["playerId"]), "records"].add(row["id"])
        elif row.get("kind") == "grant" and row.get("work") and not row.get("closure"):
            for winner in row["winners"]:
                groups[row["gameId"], int(winner["playerId"]), "grants"].add(row["id"])
    for (game_id, player_id, field), ids in groups.items():
        ordered = sorted(ids)
        suffix = hashlib.sha256(json.dumps(ordered).encode()).hexdigest()
        yield {"gameId": game_id, "id": player_prefix(player_id) + suffix, field: ordered}


def split_reward(row):
    """Return (award table rows, task table rows), preserving original lookup keys."""
    if row.get("kind") in TASK_KINDS:
        return list(player_pointers([row])), [task_item(row)]
    return [dict(row), *player_pointers([row])], []


def index_registration(row):
    item = dict(row)
    if item.get("kind") == "registration":
        if item.get("state") == "pending":
            item["work"] = "registration"
            item["dueAt"] = max(item.get("dueAt", item.get("queuedAt", 0)), item.get("leaseUntil", 0))
        else:
            item.pop("work", None)
            item.pop("dueAt", None)
    return item
