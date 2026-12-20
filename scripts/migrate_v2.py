"""Reconcile a quiescent Stand v1 dataset. Read-only unless --apply is explicit."""
import argparse
import json
import os
import sys
from collections import Counter
from decimal import Decimal
from pathlib import Path

import boto3
from boto3.dynamodb.conditions import Key

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "layers" / "stand_common" / "python"))

from stand_common import client_index, event_runtime, leaderboard, reward_data
from stand_common.email_verification import identity_id
from stand_common.game_access import RANKING_GAMES
from stand_common.game_runtime.registry import GAMES
from stand_common.utils import normalize_email

KEYS = {
    "events-v2": ("gameId",), "players-v2": ("gameId", "playerId"),
    "awards-v2": ("gameId", "id"), "reward-tasks-v2": ("gameId", "id"),
    "runtime-v2": ("gameId", "key"), "leaderboards-v2": ("gameId", "key"),
    "registrations-v2": ("id",), "email-verification-table": ("id",),
}
RENAMES = {
    "stackPrizeProgram": "rewardProgram", "stackPrizeStock": "rewardStock",
    "stackPrizeRevision": "rewardRevision", "stackPrizeState": "rewardState",
    "stackAutoCloseAt": "autoCloseAt",
}


def pages(table, game_id=None):
    options = {"ConsistentRead": True}
    read = table.scan
    if game_id is not None:
        read = table.query
        options["KeyConditionExpression"] = Key("gameId").eq(game_id)
    while True:
        page = read(**options)
        yield from page["Items"]
        if not page.get("LastEvaluatedKey"):
            return
        options["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def project_event(game, players, secret):
    gid = game["gameId"]
    if game.get("deletedAt"):
        if players:
            raise ValueError(f"Deleted event has participants: {gid}")
        yield "events-v2", game
        return
    kind = game["gameType"]
    if kind not in GAMES or game.get("deletionStartedAt"):
        raise ValueError(f"Unsupported or partially deleted event: {gid}")
    meta = {k: v for k, v in game.items() if k not in event_runtime.RUNTIME_FIELDS}
    for old, new in RENAMES.items():
        if old in meta:
            if new in meta and meta[old] != meta[new]:
                raise ValueError(f"Conflicting {new}: {gid}")
            meta[new] = meta.pop(old)
    for stock in (meta.get("rewardStock") or {}).values():
        if stock["remaining"] < 0 or (stock.get("total") is not None and stock["remaining"] > stock["total"]):
            raise ValueError(f"Invalid stock: {gid}")
    meta.setdefault("configRevision", 0)
    meta.setdefault("gameVersion", GAMES[kind].version)
    for row in event_runtime.migration_rows(game, players):
        yield "runtime-v2", row
    identities = set()
    for player in players:
        email = normalize_email(player.get("email") or "")
        if email:
            key = identity_id(secret, gid, email)
            if key in identities:
                raise ValueError(f"Duplicate identity: {gid}")
            identities.add(key)
            mapping = {"id": key, "playerId": player["playerId"]}
            if not client_index.has_verified_email(player):
                mapping["lookupOnly"] = True
            yield "email-verification-table", mapping
        yield "players-v2", {"gameVersion": meta["gameVersion"], **player, **leaderboard.index_fields(kind, player)}
    if (kind in RANKING_GAMES and game.get("isActive") is False
            and meta.get("lifecycleState") != "closing" and meta.get("rewardState") != "closing"):
        cycle = meta.setdefault("closeCycle", "import-v1")
        rows = leaderboard.ranked(kind, players, meta.get("closingStartedAt"))
        prefix = f"{cycle}#import"
        for key, page, positions in leaderboard.snapshot_pages(prefix, rows):
            yield "leaderboards-v2", {"gameId": gid, "key": key, "results": page}
            for position in positions:
                yield "leaderboards-v2", {"gameId": gid, **position}
        yield "leaderboards-v2", {
            "gameId": gid, "key": cycle, "prefix": prefix, "count": len(rows),
            "finalizedAt": meta.get("closedAt") or meta.get("updatedAt") or meta.get("closingStartedAt"),
        }
    yield "events-v2", meta


def validate_recipients(table, row):
    # Deleting a player retains the ledger and already delivered units, never a new grant.
    recipients = set()
    if row["id"].startswith("award_"):
        retained_uncertain_email = (
            row.get("state") == "available" and row.get("emailState") == "reconciliation_required"
            and not row.get("work")
        )
        if row.get("work") or (row.get("state") not in ("confirmed", "delivered", "reconciliation_required")
                               and not retained_uncertain_email):
            recipients.add(row["playerId"])
    elif row.get("work") and row.get("kind") == "grant":
        recipients.update(winner["playerId"] for winner in row["winners"])
    elif row.get("work") and row.get("kind") == "instagram_claim":
        recipients.add(row["playerId"])
    for player_id in recipients:
        key = {"gameId": row["gameId"], "playerId": player_id}
        if not table("gameplayer-table").get_item(Key=key, ConsistentRead=True).get("Item"):
            raise ValueError(f"Missing reward recipient: {row['gameId']}")


def projections(table, secret):
    game_ids = set()
    for game in pages(table("game-table")):
        game_ids.add(game["gameId"])
        players = list(pages(table("gameplayer-table"), game["gameId"]))
        yield from project_event(game, players, secret)
    for player in pages(table("gameplayer-table")):
        if player["gameId"] not in game_ids:
            yield "players-v2", player
    for row in pages(table("stack-prizes")):
        gid = row["gameId"]
        game = table("game-table").get_item(Key={"gameId": gid}, ConsistentRead=True).get("Item")
        if not game or game.get("deletedAt"):
            raise ValueError(f"Orphaned reward: {gid}")
        if row.get("state") in ("sending", "uncertain") or row.get("emailState") in ("sending", "uncertain"):
            raise ValueError(f"Reconcile external delivery before import: {gid}")
        validate_recipients(table, row)
        if row.get("inventoryMovementKey"):
            movement = table("prize-inventory").get_item(
                Key={"ownerId": game["ownerUserId"], "key": row["inventoryMovementKey"]}, ConsistentRead=True,
            ).get("Item") or {}
            units = movement.get("units", {})
            if (movement.get("gameId") != gid or len(units) != movement.get("quantity")
                    or units.get(row["id"], {}).get("state") != row["state"]):
                raise ValueError(f"Inventory mismatch: {gid}")
        awards, tasks = reward_data.split_reward(row)
        for award in awards:
            yield "awards-v2", award
        for task in tasks:
            yield "reward-tasks-v2", task
    for row in pages(table("kivly-registration-table")):
        if row.get("uncertain"):
            raise ValueError("Reconcile uncertain Kivly requests before import")
        yield "registrations-v2", reward_data.index_registration(row)


def same_item(left, right):
    """DynamoDB numbers ignore scale, sets ignore order, and BOOL is not N."""
    if isinstance(left, dict) and isinstance(right, dict):
        return left.keys() == right.keys() and all(same_item(left[k], right[k]) for k in left)
    if isinstance(left, list) and isinstance(right, list):
        return len(left) == len(right) and all(same_item(a, b) for a, b in zip(left, right))
    if type(left) in (int, Decimal) and type(right) in (int, Decimal):
        return left == right
    return type(left) is type(right) and left == right


def reconcile(dynamo, environment, secret, mode="dry-run", shared_identity_extras=None):
    if mode not in ("dry-run", "apply", "verify") or environment not in ("dev", "prod") or len(secret) < 32:
        raise ValueError("Invalid mode, environment or PLAYER_TOKEN_SECRET")
    extras = shared_identity_extras if shared_identity_extras is not None else {}
    if not isinstance(extras, dict) or any(
        not isinstance(key, str) or not key.startswith("identity:")
        or not isinstance(row, dict) or row.get("id") != key
        for key, row in extras.items()
    ):
        raise ValueError("Invalid shared identity baseline")
    tables = {}

    def table(name):
        if name not in tables:
            tables[name] = dynamo.Table(f"stand-{environment}-{name}")
        return tables[name]

    expected = Counter()
    present = Counter()
    identity_present = set()
    for name, row in projections(table, secret):
        target = table(name)
        key = {k: row[k] for k in KEYS[name]}
        current = target.get_item(Key=key, ConsistentRead=True).get("Item")
        if name == "email-verification-table" and current and "lookupOnly" not in current:
            # An existing verification is independent evidence; never downgrade it.
            row.pop("lookupOnly", None)
        expected[name] += 1
        if current is None and mode == "apply":
            target.put_item(Item=row, ConditionExpression="attribute_not_exists(#pk)",
                            ExpressionAttributeNames={"#pk": KEYS[name][0]})
            current = target.get_item(Key=key, ConsistentRead=True).get("Item")
        if current is None and mode == "dry-run":
            continue
        if not same_item(current, row):
            raise ValueError(f"Missing or divergent record in {name}; do not switch traffic or overwrite data")
        present[name] += 1
        if name == "email-verification-table":
            identity_present.add(key["id"])
    for name in KEYS:
        if name == "email-verification-table":
            identities = {item["id"]: item for item in pages(table(name)) if item["id"].startswith("identity:")}
            valid = (identities.keys() == identity_present | extras.keys()
                     and all(same_item(identities[key], row) for key, row in extras.items()))
        else:
            valid = sum(1 for _ in pages(table(name))) == present[name]
        if not valid:
            raise ValueError(f"Unexpected records in {name}; reconcile the delta and verify the HMAC key")
    return {"mode": mode, "expected": dict(expected), "missing": dict(expected - present)}


def prepare_template(previous):
    """Provision only the seven tables in the existing stack, before the code cutover."""
    source = (ROOT / "template.yaml").read_text(encoding="utf-8")
    tables = source[source.index("  StandEventsV2:"):source.index("  StandPrizeInventoryTable:")]
    if previous.count("\nResources:\n") != 1 or "  StandEventsV2:" in previous or tables.count("AWS::DynamoDB::Table") != 7:
        raise ValueError("Expected the original Stand SAM template and seven v2 tables")
    return previous.replace("\nResources:\n", "\nResources:\n" + tables)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--environment", choices=("dev", "prod"))
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--apply", action="store_true")
    action.add_argument("--verify", action="store_true")
    action.add_argument("--prepare-template", type=Path, metavar="V1_TEMPLATE")
    args = parser.parse_args()
    if args.prepare_template:
        print(prepare_template(args.prepare_template.read_text(encoding="utf-8")))
        return
    if not args.environment or not os.environ.get("PLAYER_TOKEN_SECRET"):
        parser.error("Provide --environment and inject PLAYER_TOKEN_SECRET from the existing environment")
    inputs = boto3.resource("dynamodb"), args.environment, os.environ["PLAYER_TOKEN_SECRET"]
    report = reconcile(*inputs, "verify" if args.verify else "dry-run")
    if args.apply:
        report = reconcile(*inputs, "apply")
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
