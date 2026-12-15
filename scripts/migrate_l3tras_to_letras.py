"""Hard-cutover migration from L3TRAS to LETRAS (all games, active and inactive).

Features:
- Dry-run by default; pass --apply to persist changes with conditional writes.
- Safe cutover window for active games:
  - Fails closed if active L3TRAS games exist during --apply unless --pause-active
    is specified (or --allow-external-pause when writers are already stopped).
  - --pause-active temporarily pauses ONLY active L3TRAS games (marking them with
    `letrasPausedForMigration=True`) and never touches closed/inactive games.
  - --resume-paused restores `isActive=True` ONLY on games paused by this tool.
- --backup-out writes a JSON backup before any mutation; --rollback-from restores it.
- Preserves partial mobilePlay progress (slots, playerIds, revision, validated),
  strips `validationTimeLimitSeconds` and `mobilePlay.expiresAt`, and converts
  legacy `phase="expired"` back to `"collecting"` (when slots exist) or `"idle"`.
- Idempotent via `letrasMigrationVersion` markers and post-migration verification.
"""
import argparse
from copy import deepcopy
from decimal import Decimal
import json
from pathlib import Path
import sys

import boto3
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "layers" / "stand_common" / "python"))

from stand_common.letras_word import DEFAULT_LETRAS_WORD, normalize_letras_hex_color  # noqa: E402
from stand_common.utils import _iso_now  # noqa: E402


MIGRATION_VERSION = "l3tras-to-letras-v1"
PAUSE_MARKER = "letrasPausedForMigration"
REMOVED_GAME_CONFIG_FIELDS = ("validationTimeLimitSeconds", "normalize")


class MigrationError(ValueError):
    pass


def _json_default(obj):
    if isinstance(obj, Decimal):
        return {"__decimal__": str(obj)}
    raise TypeError(f"Object of type {type(obj).__name__} is not JSON serializable")


def _json_object_hook(obj):
    if list(obj.keys()) == ["__decimal__"]:
        return Decimal(obj["__decimal__"])
    return obj


def _normalize_objective_word(raw) -> str:
    if isinstance(raw, str):
        letters = "".join(c for c in raw.strip() if c.isalpha()).upper()
        if 1 <= len(letters) <= 40:
            return letters
    return DEFAULT_LETRAS_WORD


def _clean_letras_game_blob(raw_cfg: dict) -> dict:
    cleaned = {k: v for k, v in raw_cfg.items() if k not in REMOVED_GAME_CONFIG_FIELDS}
    cleaned["objectiveWord"] = _normalize_objective_word(cleaned.get("objectiveWord"))
    for color_key in ("primaryColor", "accentColor"):
        if color_key in cleaned:
            try:
                normalized = normalize_letras_hex_color(cleaned[color_key])
            except ValueError:
                normalized = None
            if normalized is None:
                cleaned.pop(color_key, None)
            else:
                cleaned[color_key] = normalized
    return cleaned


def transform_game(item: dict, *, now: str | None = None) -> tuple[dict, bool]:
    """Return (transformed_item, changed) for a GAMES_TABLE item."""
    result = deepcopy(item)
    game_type = (result.get("gameType") or "").upper()
    raw_type = result.get("type")
    has_legacy_type_key = isinstance(raw_type, dict) and "L3TRAS" in raw_type

    if game_type != "L3TRAS" and not has_legacy_type_key:
        if game_type == "LETRAS" and isinstance(raw_type, dict):
            letras_blob = raw_type.get("LETRAS")
            if isinstance(letras_blob, dict) and any(k in letras_blob for k in REMOVED_GAME_CONFIG_FIELDS):
                type_map = dict(raw_type)
                type_map["LETRAS"] = _clean_letras_game_blob(letras_blob)
                result["type"] = type_map
                result["letrasMigrationVersion"] = MIGRATION_VERSION
                result["updatedAt"] = now or _iso_now()
                return result, True
        return result, False

    if game_type != "L3TRAS" and has_legacy_type_key:
        raise MigrationError(
            f"Game {result.get('gameId')} has type.L3TRAS with incompatible gameType={result.get('gameType')}."
        )

    if raw_type is not None and not isinstance(raw_type, dict):
        raise MigrationError(f"Game {result.get('gameId')} has invalid non-map type field.")

    type_map = dict(raw_type or {})
    if "LETRAS" in type_map and "L3TRAS" in type_map:
        raise MigrationError(f"Game {result.get('gameId')} has conflicting type.L3TRAS and type.LETRAS maps.")

    legacy_cfg = type_map.pop("L3TRAS", None)
    if legacy_cfg is None:
        canonical_cfg = {"objectiveWord": DEFAULT_LETRAS_WORD}
    else:
        if not isinstance(legacy_cfg, dict):
            raise MigrationError(f"Game {result.get('gameId')} has invalid type.L3TRAS config.")
        canonical_cfg = _clean_letras_game_blob(legacy_cfg)

    type_map["LETRAS"] = canonical_cfg
    result["gameType"] = "LETRAS"
    result["type"] = type_map
    result["letrasMigrationVersion"] = MIGRATION_VERSION
    result["updatedAt"] = now or _iso_now()
    return result, True


def _clean_mobile_play(play: dict) -> tuple[dict, bool]:
    if not isinstance(play, dict):
        return play, False
    updated = deepcopy(play)
    changed = False
    if "expiresAt" in updated:
        updated.pop("expiresAt", None)
        changed = True
    if updated.get("phase") == "expired":
        slots = updated.get("slots")
        has_collected = isinstance(slots, list) and any(s is not None for s in slots)
        updated["phase"] = "collecting" if has_collected else "idle"
        changed = True
    return updated, changed


def transform_player(item: dict, *, letras_game_ids: set[str]) -> tuple[dict, bool]:
    """Return (transformed_item, changed) for a GAMEPLAYER_TABLE item."""
    result = deepcopy(item)
    game_id = result.get("gameId")
    raw_type = result.get("type")
    has_legacy_blob = isinstance(raw_type, dict) and "L3TRAS" in raw_type
    is_letras_game = game_id in letras_game_ids

    if not is_letras_game and not has_legacy_blob:
        return result, False

    play = result.get("mobilePlay")
    cleaned_play, play_changed = _clean_mobile_play(play) if isinstance(play, dict) else (play, False)

    if result.get("letrasMigrationVersion") == MIGRATION_VERSION:
        if has_legacy_blob:
            raise MigrationError(
                f"Player {game_id}/{result.get('playerId')} is marked migrated but still has type.L3TRAS."
            )
        if play_changed:
            raise MigrationError(
                f"Player {game_id}/{result.get('playerId')} is marked migrated but still has legacy mobilePlay timer state."
            )
        return result, False

    if raw_type is not None and not isinstance(raw_type, dict):
        raise MigrationError(f"Player {game_id}/{result.get('playerId')} has invalid non-map type field.")

    type_map = dict(raw_type or {})
    if "L3TRAS" in type_map and "LETRAS" in type_map:
        raise MigrationError(
            f"Player {game_id}/{result.get('playerId')} has conflicting type.L3TRAS and type.LETRAS blobs."
        )

    changed = False
    if "L3TRAS" in type_map:
        blob = type_map.pop("L3TRAS")
        if not isinstance(blob, dict):
            raise MigrationError(f"Player {game_id}/{result.get('playerId')} has invalid L3TRAS blob.")
        type_map["LETRAS"] = blob
        result["type"] = type_map
        changed = True
    elif is_letras_game and "LETRAS" not in type_map:
        type_map["LETRAS"] = {}
        result["type"] = type_map
        changed = True

    if play_changed:
        result["mobilePlay"] = cleaned_play
        changed = True

    if changed or result.get("letrasMigrationVersion") != MIGRATION_VERSION:
        result["letrasMigrationVersion"] = MIGRATION_VERSION
        changed = True

    return result, changed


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
        "attribute_not_exists(letrasMigrationVersion)",
    ]
    table.put_item(
        Item=updated,
        ConditionExpression=" AND ".join(conditions),
    )


def pause_active_l3tras_games(games_table, *, now: str | None = None) -> list[str]:
    """Temporarily pause only active L3TRAS games and mark them for safe resume."""
    paused_ids = []
    ts = now or _iso_now()
    for game in _scan(games_table):
        if (game.get("gameType") or "").upper() != "L3TRAS":
            continue
        if not game.get("isActive", False) or game.get("deletedAt"):
            continue
        updated = deepcopy(game)
        updated["isActive"] = False
        updated[PAUSE_MARKER] = True
        updated["updatedAt"] = ts
        try:
            _put_game_conditional(games_table, game, updated)
        except ClientError as exc:
            raise MigrationError(
                f"Active game {game.get('gameId')} changed concurrently while pausing: {exc}"
            ) from exc
        paused_ids.append(game["gameId"])
    return paused_ids


def resume_paused_letras_games(games_table, *, now: str | None = None) -> list[str]:
    """Resume ONLY games previously paused by this migration script."""
    resumed_ids = []
    ts = now or _iso_now()
    for game in _scan(games_table):
        if not game.get(PAUSE_MARKER):
            continue
        updated = deepcopy(game)
        updated.pop(PAUSE_MARKER, None)
        updated["isActive"] = True
        updated["updatedAt"] = ts
        try:
            _put_game_conditional(games_table, game, updated)
        except ClientError as exc:
            raise MigrationError(
                f"Paused game {game.get('gameId')} changed concurrently while resuming: {exc}"
            ) from exc
        resumed_ids.append(game["gameId"])
    return resumed_ids


def verify_migration(games_table, players_table) -> dict:
    """Assert zero L3TRAS identifiers or legacy timer state remain."""
    all_games = list(_scan(games_table))
    letras_game_ids = set()
    remaining_games = []
    remaining_game_timers = []

    for g in all_games:
        gt = (g.get("gameType") or "").upper()
        raw_type = g.get("type")
        if gt == "LETRAS":
            letras_game_ids.add(g["gameId"])
            letras_blob = raw_type.get("LETRAS") if isinstance(raw_type, dict) else None
            if isinstance(letras_blob, dict) and any(k in letras_blob for k in REMOVED_GAME_CONFIG_FIELDS):
                remaining_game_timers.append(g["gameId"])
        if gt == "L3TRAS" or (isinstance(raw_type, dict) and "L3TRAS" in raw_type):
            remaining_games.append(g["gameId"])

    remaining_players = []
    remaining_player_timers = []
    for p in _scan(players_table):
        raw_type = p.get("type")
        if isinstance(raw_type, dict) and "L3TRAS" in raw_type:
            remaining_players.append((p["gameId"], p["playerId"]))
        if p.get("gameId") in letras_game_ids:
            play = p.get("mobilePlay")
            if isinstance(play, dict) and ("expiresAt" in play or play.get("phase") == "expired"):
                remaining_player_timers.append((p["gameId"], p["playerId"]))

    ok = not (remaining_games or remaining_game_timers or remaining_players or remaining_player_timers)
    report = {
        "ok": ok,
        "letrasGames": len(letras_game_ids),
        "remainingL3trasGames": remaining_games,
        "remainingGameTimers": remaining_game_timers,
        "remainingL3trasPlayers": remaining_players,
        "remainingPlayerTimers": remaining_player_timers,
    }
    if not ok:
        raise MigrationError(f"Post-check failed: {json.dumps(report)}")
    return report


def write_backup(backup_path: Path, games: list[dict], players: list[dict]) -> None:
    payload = {
        "version": MIGRATION_VERSION,
        "createdAt": _iso_now(),
        "games": games,
        "players": players,
    }
    backup_path.parent.mkdir(parents=True, exist_ok=True)
    backup_path.write_text(json.dumps(payload, indent=2, default=_json_default), encoding="utf-8")


def rollback_from_backup(games_table, players_table, backup_path: Path) -> dict:
    """Restore games and players from a backup JSON produced by --backup-out."""
    data = json.loads(backup_path.read_text(encoding="utf-8"), object_hook=_json_object_hook)
    if data.get("version") != MIGRATION_VERSION:
        raise MigrationError(f"Incompatible backup version: {data.get('version')}")
    games = data.get("games", [])
    players = data.get("players", [])
    if not isinstance(games, list) or not isinstance(players, list):
        raise MigrationError("Malformed backup payload.")

    for game in games:
        games_table.put_item(Item=game)
    for player in players:
        players_table.put_item(Item=player)

    return {
        "rolledBackGames": len(games),
        "rolledBackPlayers": len(players),
    }


def run_migration(
    games_table,
    players_table,
    *,
    apply: bool = False,
    pause_active: bool = False,
    resume_paused: bool = False,
    allow_external_pause: bool = False,
    backup_out: Path | None = None,
) -> dict:
    """Validate and optionally apply the L3TRAS -> LETRAS cutover migration."""
    paused_ids: list[str] = []
    if apply and pause_active:
        paused_ids = pause_active_l3tras_games(games_table)

    all_games = list(_scan(games_table))
    active_l3tras_ids = [
        g["gameId"]
        for g in all_games
        if (g.get("gameType") or "").upper() == "L3TRAS" and g.get("isActive", False) and not g.get("deletedAt")
    ]
    if apply and active_l3tras_ids and not allow_external_pause:
        raise MigrationError(
            f"Refusing to migrate active L3TRAS games without pause: {active_l3tras_ids}. "
            "Use --pause-active (recommended) or stop writers and pass --allow-external-pause."
        )

    game_plans = []
    letras_game_ids = set()
    for game in all_games:
        gt = (game.get("gameType") or "").upper()
        if gt in ("L3TRAS", "LETRAS") or (isinstance(game.get("type"), dict) and "L3TRAS" in game["type"]):
            letras_game_ids.add(game["gameId"])
        transformed, changed = transform_game(game)
        if changed:
            game_plans.append((game, transformed))

    all_players = list(_scan(players_table))
    player_plans = []
    for player in all_players:
        transformed, changed = transform_player(player, letras_game_ids=letras_game_ids)
        if changed:
            player_plans.append((player, transformed))

    summary = {
        "apply": apply,
        "gamesScanned": len(all_games),
        "activeL3trasGames": active_l3tras_ids,
        "pausedGames": paused_ids,
        "resumedGames": [],
        "gamesToMigrate": len(game_plans),
        "playersScanned": len(all_players),
        "playersToMigrate": len(player_plans),
        "migratedGames": 0,
        "migratedPlayers": 0,
        "backupPath": str(backup_out) if backup_out else None,
    }

    if backup_out and (game_plans or player_plans):
        write_backup(
            backup_out,
            [orig for orig, _ in game_plans],
            [orig for orig, _ in player_plans],
        )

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

    summary["verification"] = verify_migration(games_table, players_table)

    if resume_paused:
        summary["resumedGames"] = resume_paused_letras_games(games_table)

    return summary


def main(argv=None):
    parser = argparse.ArgumentParser(description="Migrate L3TRAS games and players to LETRAS.")
    parser.add_argument("--games-table", required=True, help="DynamoDB GAMES_TABLE name")
    parser.add_argument("--players-table", required=True, help="DynamoDB GAMEPLAYER_TABLE name")
    parser.add_argument("--region", default="us-east-1", help="AWS region")
    parser.add_argument("--profile", default=None, help="Optional AWS CLI profile")
    parser.add_argument("--apply", action="store_true", help="Apply writes (default is dry-run)")
    parser.add_argument("--pause-active", action="store_true", help="Pause active L3TRAS games before applying")
    parser.add_argument("--resume-paused", action="store_true", help="Resume games paused by --pause-active")
    parser.add_argument("--allow-external-pause", action="store_true", help="Allow --apply when active games are paused externally")
    parser.add_argument("--backup-out", type=Path, default=None, help="Write pre-migration JSON backup to this path")
    parser.add_argument("--rollback-from", type=Path, default=None, help="Restore items from a JSON backup file")
    parser.add_argument("--verify-only", action="store_true", help="Only run post-migration verification checks")
    args = parser.parse_args(argv)

    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    dynamo = session.resource("dynamodb")
    games_table = dynamo.Table(args.games_table)
    players_table = dynamo.Table(args.players_table)

    if args.rollback_from:
        summary = rollback_from_backup(games_table, players_table, args.rollback_from)
    elif args.verify_only:
        summary = verify_migration(games_table, players_table)
    else:
        summary = run_migration(
            games_table,
            players_table,
            apply=args.apply,
            pause_active=args.pause_active,
            resume_paused=args.resume_paused,
            allow_external_pause=args.allow_external_pause,
            backup_out=args.backup_out,
        )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
