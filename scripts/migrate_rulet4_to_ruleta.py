"""Hard-cutover migration from RULET4 to RULETA with full roulette spin reset.

Dry-run by default. Stop writers and workers before running with --apply.
Never reactivates closed games and never resets attempts on other game types.
Idempotent via ruletaMigrationVersion markers so re-running never clears new RULETA spins.
"""
import argparse
from copy import deepcopy
import json
import sys
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "layers" / "stand_common" / "python"))

from stand_common.ruleta import DEFAULT_CONFIG, validate_config  # noqa: E402
from stand_common.utils import _iso_now  # noqa: E402


MIGRATION_VERSION = "rulet4-to-ruleta-v1"
SPIN_RESET_FIELDS = ("result", "spunAt")


class MigrationError(ValueError):
    pass


def transform_game(item: dict, *, now: str | None = None) -> tuple[dict, bool]:
    """Return (transformed_item, changed) for a GAMES_TABLE item."""
    result = deepcopy(item)
    game_type = (result.get("gameType") or "").upper()
    raw_type = result.get("type")
    has_legacy_type_key = isinstance(raw_type, dict) and "RULET4" in raw_type

    if game_type != "RULET4" and not has_legacy_type_key:
        return result, False

    if game_type != "RULET4" and has_legacy_type_key:
        raise MigrationError(
            f"Game {result.get('gameId')} has type.RULET4 with incompatible gameType={result.get('gameType')}."
        )

    if raw_type is not None and not isinstance(raw_type, dict):
        raise MigrationError(f"Game {result.get('gameId')} has invalid non-map type field.")

    type_map = dict(raw_type or {})
    if "RULETA" in type_map and "RULET4" in type_map:
        raise MigrationError(f"Game {result.get('gameId')} has conflicting type.RULET4 and type.RULETA maps.")

    legacy_cfg = type_map.pop("RULET4", None)
    if legacy_cfg is None:
        canonical_cfg = validate_config(DEFAULT_CONFIG)
    else:
        if not isinstance(legacy_cfg, dict):
            raise MigrationError(f"Game {result.get('gameId')} has invalid type.RULET4 config.")
        # Legacy RULET4 panels migrate as text-only panels (no sharedPrizeId).
        canonical_cfg = validate_config(legacy_cfg)

    type_map["RULETA"] = canonical_cfg
    result["gameType"] = "RULETA"
    result["type"] = type_map
    result["ruletaMigrationVersion"] = MIGRATION_VERSION
    result["updatedAt"] = now or _iso_now()
    return result, True


def transform_player(item: dict, *, roulette_game_ids: set[str]) -> tuple[dict, bool]:
    """Return (transformed_item, changed) for a GAMEPLAYER_TABLE item.

    Only touches players belonging to roulette_game_ids or carrying type.RULET4.
    Skips players already marked with MIGRATION_VERSION so new RULETA spins are never erased.
    """
    result = deepcopy(item)
    game_id = result.get("gameId")
    raw_type = result.get("type")
    has_legacy_blob = isinstance(raw_type, dict) and "RULET4" in raw_type
    is_roulette_game = game_id in roulette_game_ids

    if not is_roulette_game and not has_legacy_blob:
        return result, False

    if result.get("ruletaMigrationVersion") == MIGRATION_VERSION:
        if has_legacy_blob:
            raise MigrationError(
                f"Player {game_id}/{result.get('playerId')} is marked migrated but still has type.RULET4."
            )
        return result, False

    if raw_type is not None and not isinstance(raw_type, dict):
        raise MigrationError(f"Player {game_id}/{result.get('playerId')} has invalid non-map type field.")

    type_map = dict(raw_type or {})
    if "RULET4" in type_map and "RULETA" in type_map:
        raise MigrationError(
            f"Player {game_id}/{result.get('playerId')} has conflicting type.RULET4 and type.RULETA blobs."
        )

    blob = type_map.pop("RULET4", None)
    if blob is None:
        blob = type_map.get("RULETA")
    if blob is None:
        blob = {}
    if not isinstance(blob, dict):
        raise MigrationError(f"Player {game_id}/{result.get('playerId')} has invalid roulette blob.")

    cleaned_blob = {k: v for k, v in blob.items() if k not in SPIN_RESET_FIELDS}
    type_map["RULETA"] = cleaned_blob
    result["type"] = type_map
    result["ruletaMigrationVersion"] = MIGRATION_VERSION
    return result, True


def _scan(table):
    options = {"ConsistentRead": True}
    while True:
        page = table.scan(**options)
        yield from page.get("Items", [])
        if not page.get("LastEvaluatedKey"):
            return
        options["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def _put_game_conditional(table, original: dict, updated: dict):
    values = {":oldGameType": original.get("gameType")}
    names = {"#gt": "gameType"}
    conditions = ["attribute_exists(gameId)", "#gt = :oldGameType"]
    if "updatedAt" in original:
        conditions.append("updatedAt = :oldUpdatedAt")
        values[":oldUpdatedAt"] = original["updatedAt"]
    else:
        conditions.append("attribute_not_exists(updatedAt)")
    table.put_item(
        Item=updated,
        ConditionExpression=" AND ".join(conditions),
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
    )


def _put_player_conditional(table, original: dict, updated: dict):
    conditions = [
        "attribute_exists(gameId)",
        "attribute_exists(playerId)",
        "attribute_not_exists(ruletaMigrationVersion)",
    ]
    table.put_item(
        Item=updated,
        ConditionExpression=" AND ".join(conditions),
    )


def run_migration(games_table, players_table, *, apply: bool = False) -> dict:
    """Validate and optionally apply the RULET4 -> RULETA cutover migration."""
    all_games = list(_scan(games_table))
    game_plans = []
    roulette_game_ids = set()

    for game in all_games:
        gt = (game.get("gameType") or "").upper()
        if gt in ("RULET4", "RULETA") or (isinstance(game.get("type"), dict) and "RULET4" in game["type"]):
            roulette_game_ids.add(game["gameId"])
        transformed, changed = transform_game(game)
        if changed:
            game_plans.append((game, transformed))

    all_players = list(_scan(players_table))
    player_plans = []
    for player in all_players:
        transformed, changed = transform_player(player, roulette_game_ids=roulette_game_ids)
        if changed:
            player_plans.append((player, transformed))

    summary = {
        "apply": apply,
        "gamesScanned": len(all_games),
        "gamesToMigrate": len(game_plans),
        "playersScanned": len(all_players),
        "playersToMigrate": len(player_plans),
        "migratedGames": 0,
        "migratedPlayers": 0,
    }

    if not apply:
        return summary

    for original, updated in game_plans:
        try:
            _put_game_conditional(games_table, original, updated)
        except ClientError as exc:
            raise MigrationError(
                f"Game {original.get('gameId')} changed concurrently during migration: {exc}"
            ) from exc
        summary["migratedGames"] += 1

    for original, updated in player_plans:
        try:
            _put_player_conditional(players_table, original, updated)
        except ClientError as exc:
            raise MigrationError(
                f"Player {original.get('gameId')}/{original.get('playerId')} changed concurrently during migration: {exc}"
            ) from exc
        summary["migratedPlayers"] += 1

    # Post-check: assert no canonical RULET4 games or type.RULET4 maps remain.
    remaining_games = [
        g["gameId"] for g in _scan(games_table)
        if (g.get("gameType") or "").upper() == "RULET4"
        or (isinstance(g.get("type"), dict) and "RULET4" in g["type"])
    ]
    remaining_players = [
        (p["gameId"], p["playerId"]) for p in _scan(players_table)
        if isinstance(p.get("type"), dict) and "RULET4" in p["type"]
    ]
    if remaining_games or remaining_players:
        raise MigrationError(
            f"Post-check failed: remaining RULET4 games={remaining_games}, players={remaining_players}"
        )

    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="Migrate RULET4 games and players to RULETA.")
    parser.add_argument("--games-table", required=True, help="DynamoDB GAMES_TABLE name")
    parser.add_argument("--players-table", required=True, help="DynamoDB GAMEPLAYER_TABLE name")
    parser.add_argument("--region", default="us-east-1", help="AWS region")
    parser.add_argument("--profile", default=None, help="Optional AWS CLI profile")
    parser.add_argument("--apply", action="store_true", help="Apply writes (default is dry-run)")
    args = parser.parse_args(argv)

    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    dynamo = session.resource("dynamodb")
    summary = run_migration(
        dynamo.Table(args.games_table),
        dynamo.Table(args.players_table),
        apply=args.apply,
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
