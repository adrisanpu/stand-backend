"""Tests for scripts/migrate_l3tras_to_letras.py."""
from copy import deepcopy
from decimal import Decimal
import sys
from pathlib import Path

import pytest

SCRIPTS_DIR = Path(__file__).resolve().parent.parent / "scripts"
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import migrate_l3tras_to_letras as mig  # noqa: E402


class FakeTable:
    def __init__(self, key_fields, items):
        self.key_fields = key_fields
        self.items = {self._key(i): deepcopy(i) for i in items}

    def _key(self, item):
        return tuple(item[k] for k in self.key_fields)

    def scan(self, **_kwargs):
        return {"Items": [deepcopy(i) for i in self.items.values()]}

    def put_item(self, Item, **_kwargs):
        self.items[self._key(Item)] = deepcopy(Item)


def _sample_games():
    return [
        {
            "gameId": "ACTIVE1",
            "gameType": "L3TRAS",
            "isActive": True,
            "updatedAt": "2026-01-01T00:00:00Z",
            "type": {"L3TRAS": {"objectiveWord": "fútbol", "validationTimeLimitSeconds": 45}},
        },
        {
            "gameId": "CLOSED1",
            "gameType": "L3TRAS",
            "isActive": False,
            "lifecycleState": "inactive",
            "updatedAt": "2026-01-01T00:00:00Z",
            "type": {"L3TRAS": {"objectiveWord": "STAND", "validationTimeLimitSeconds": 30}},
        },
        {
            "gameId": "OTHER1",
            "gameType": "T1MER",
            "isActive": True,
            "updatedAt": "2026-01-01T00:00:00Z",
            "type": {"T1MER": {"targetSeconds": 10}},
        },
    ]


def _sample_players():
    return [
        # Active collecting player with legacy timer
        {
            "gameId": "ACTIVE1",
            "playerId": Decimal("1"),
            "validated": False,
            "type": {"L3TRAS": {"letter": "F"}},
            "mobilePlay": {
                "revision": 2,
                "phase": "collecting",
                "slots": ["F", None, None, None, None, None],
                "playerIds": [1, None, None, None, None, None],
                "expiresAt": 1700000000000,
                "lastRequestId": "req-1",
            },
        },
        # Previously expired player with partial progress -> must become collecting without expiresAt
        {
            "gameId": "ACTIVE1",
            "playerId": Decimal("2"),
            "validated": False,
            "type": {"L3TRAS": {"letter": "U"}},
            "mobilePlay": {
                "revision": 3,
                "phase": "expired",
                "slots": ["F", "Ú", None, None, None, None],
                "playerIds": [1, 2, None, None, None, None],
                "expiresAt": 1600000000000,
            },
        },
        # Finished validated player -> preserved completely
        {
            "gameId": "CLOSED1",
            "playerId": Decimal("3"),
            "validated": True,
            "type": {"L3TRAS": {"letter": "S"}},
            "mobilePlay": {
                "revision": 5,
                "phase": "finished",
                "slots": ["S", "T", "A", "N", "D"],
                "playerIds": [3, 4, 5, 6, 7],
            },
        },
        # Unrelated game player -> untouched
        {
            "gameId": "OTHER1",
            "playerId": Decimal("9"),
            "type": {"T1MER": {"bestMs": 9900}},
        },
    ]


def test_dry_run_does_not_mutate_tables():
    games = FakeTable(["gameId"], _sample_games())
    players = FakeTable(["gameId", "playerId"], _sample_players())

    summary = mig.run_migration(games, players, apply=False)
    assert summary["apply"] is False
    assert summary["gamesToMigrate"] == 2
    assert summary["playersToMigrate"] == 3
    assert summary["activeL3trasGames"] == ["ACTIVE1"]
    assert games.items[("ACTIVE1",)]["gameType"] == "L3TRAS"
    assert "L3TRAS" in players.items[("ACTIVE1", Decimal("1"))]["type"]


def test_apply_refuses_active_games_without_pause():
    games = FakeTable(["gameId"], _sample_games())
    players = FakeTable(["gameId", "playerId"], _sample_players())

    with pytest.raises(mig.MigrationError, match="Refusing to migrate active L3TRAS games"):
        mig.run_migration(games, players, apply=True)


def test_apply_with_pause_backup_resume_preserves_progress_and_never_reactivates_closed(tmp_path):
    games = FakeTable(["gameId"], _sample_games())
    players = FakeTable(["gameId", "playerId"], _sample_players())
    backup_file = tmp_path / "backup.json"

    summary = mig.run_migration(
        games,
        players,
        apply=True,
        pause_active=True,
        resume_paused=True,
        backup_out=backup_file,
    )
    assert summary["pausedGames"] == ["ACTIVE1"]
    assert summary["resumedGames"] == ["ACTIVE1"]
    assert summary["migratedGames"] == 2
    assert summary["migratedPlayers"] == 3
    assert summary["verification"]["ok"] is True
    assert backup_file.exists()

    # Active game migrated and resumed, timer stripped
    active = games.items[("ACTIVE1",)]
    assert active["gameType"] == "LETRAS"
    assert active["isActive"] is True
    assert mig.PAUSE_MARKER not in active
    assert "L3TRAS" not in active["type"]
    assert active["type"]["LETRAS"] == {"objectiveWord": "FÚTBOL"}

    # Closed game migrated and NEVER reactivated
    closed = games.items[("CLOSED1",)]
    assert closed["gameType"] == "LETRAS"
    assert closed["isActive"] is False
    assert "validationTimeLimitSeconds" not in closed["type"]["LETRAS"]

    # Other game untouched
    assert games.items[("OTHER1",)]["gameType"] == "T1MER"

    # Collecting player keeps slots & strips expiresAt
    p1 = players.items[("ACTIVE1", Decimal("1"))]
    assert p1["type"] == {"LETRAS": {"letter": "F"}}
    assert p1["mobilePlay"]["phase"] == "collecting"
    assert p1["mobilePlay"]["slots"] == ["F", None, None, None, None, None]
    assert "expiresAt" not in p1["mobilePlay"]

    # Expired player converts to collecting & keeps partial slots
    p2 = players.items[("ACTIVE1", Decimal("2"))]
    assert p2["mobilePlay"]["phase"] == "collecting"
    assert p2["mobilePlay"]["slots"] == ["F", "Ú", None, None, None, None]
    assert "expiresAt" not in p2["mobilePlay"]

    # Finished player preserved
    p3 = players.items[("CLOSED1", Decimal("3"))]
    assert p3["validated"] is True
    assert p3["mobilePlay"]["phase"] == "finished"

    # Idempotent re-run makes zero changes
    second = mig.run_migration(games, players, apply=True)
    assert second["gamesToMigrate"] == 0
    assert second["playersToMigrate"] == 0

    # Rollback restores exact pre-migration state
    rb = mig.rollback_from_backup(games, players, backup_file)
    assert rb == {"rolledBackGames": 2, "rolledBackPlayers": 3}
    assert games.items[("ACTIVE1",)]["gameType"] == "L3TRAS"
    assert "L3TRAS" in players.items[("ACTIVE1", Decimal("2"))]["type"]
    assert players.items[("ACTIVE1", Decimal("2"))]["mobilePlay"]["phase"] == "expired"


def test_detects_conflicting_type_maps():
    with pytest.raises(mig.MigrationError, match="conflicting"):
        mig.transform_game({
            "gameId": "CONFLICT",
            "gameType": "L3TRAS",
            "type": {"L3TRAS": {"objectiveWord": "A"}, "LETRAS": {"objectiveWord": "B"}},
        })
    with pytest.raises(mig.MigrationError, match="conflicting"):
        mig.transform_player({
            "gameId": "G1",
            "playerId": 1,
            "type": {"L3TRAS": {"letter": "A"}, "LETRAS": {"letter": "B"}},
        }, letras_game_ids={"G1"})
