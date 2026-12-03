"""Tests for the idempotent RULET4 -> RULETA hard-cutover migration script."""
from copy import deepcopy
import importlib.util
from pathlib import Path

ROOT = Path(__file__).parent.parent
spec = importlib.util.spec_from_file_location(
    "migrate_rulet4_to_ruleta", ROOT / "scripts" / "migrate_rulet4_to_ruleta.py",
)
migration = importlib.util.module_from_spec(spec)
spec.loader.exec_module(migration)


class MemoryTable:
    def __init__(self, items, key_fields):
        self.items = {self._key(it, key_fields): deepcopy(it) for it in items}
        self.key_fields = key_fields
        self.puts = 0

    @staticmethod
    def _key(item, key_fields):
        return tuple(item[k] for k in key_fields)

    def scan(self, **kwargs):
        return {"Items": [deepcopy(it) for it in self.items.values()]}

    def query(self, **kwargs):
        # Tests pass KeyConditionExpression=Key("gameId").eq(game_id); extract value cleanly.
        cond = kwargs["KeyConditionExpression"]
        gid = cond._values[1]
        return {"Items": [deepcopy(it) for it in self.items.values() if it["gameId"] == gid]}

    def put_item(self, **kwargs):
        item = deepcopy(kwargs["Item"])
        self.items[self._key(item, self.key_fields)] = item
        self.puts += 1


def _seed():
    games = [
        {
            "gameId": "ACT111", "gameType": "RULET4", "isActive": True, "lifecycleState": "active",
            "type": {"RULET4": {"panels": [{"id": "p1", "label": "Premio", "color": "#DC2626", "count": 2}]}},
        },
        {
            "gameId": "CLS222", "gameType": "RULET4", "isActive": False, "lifecycleState": "inactive",
            "archivedAt": "2026-01-10T00:00:00Z",
            "type": {"RULET4": {"panels": [{"id": "p1", "label": "Viejo", "color": "#112233", "count": 1}]}},
        },
        {
            "gameId": "TMR333", "gameType": "T1MER", "isActive": True,
        },
    ]
    players = [
        {
            "gameId": "ACT111", "playerId": 1, "username": "Ana", "validated": True,
            "quizAnswers": {"q1": "yes"},
            "type": {"RULET4": {"raffleEligible": False, "result": {"index": 0}, "spunAt": "2026-01-01T00:00:00Z"}},
        },
        {
            "gameId": "CLS222", "playerId": 1, "username": "Luis", "validated": False,
            "type": {"RULET4": {"raffleEligible": True, "result": {"index": 0}}},
        },
        {
            "gameId": "TMR333", "playerId": 1, "username": "TimerUser",
            "type": {"T1MER": {"score": 999}},
        },
    ]
    return MemoryTable(games, ("gameId",)), MemoryTable(players, ("gameId", "playerId"))


def test_dry_run_makes_no_writes_and_reports_plan():
    games_table, players_table = _seed()
    summary = migration.run_migration(games_table, players_table, apply=False)
    assert summary["apply"] is False
    assert summary["gamesToMigrate"] == 2
    assert summary["playersToMigrate"] == 2
    assert summary["migratedGames"] == 0
    assert summary["migratedPlayers"] == 0
    assert games_table.puts == 0
    assert players_table.puts == 0
    assert games_table.items[("ACT111",)]["gameType"] == "RULET4"


def test_apply_migrates_games_resets_attempts_preserves_closed_state_and_is_idempotent():
    games_table, players_table = _seed()
    first = migration.run_migration(games_table, players_table, apply=True)
    assert first["apply"] is True
    assert first["migratedGames"] == 2
    assert first["migratedPlayers"] == 2

    # Active & closed roulette games migrated without reactivating closed event
    assert games_table.items[("ACT111",)]["gameType"] == "RULETA"
    assert "RULETA" in games_table.items[("ACT111",)]["type"]
    assert "RULET4" not in games_table.items[("ACT111",)]["type"]
    assert games_table.items[("CLS222",)]["gameType"] == "RULETA"
    assert games_table.items[("CLS222",)]["isActive"] is False
    assert games_table.items[("CLS222",)]["lifecycleState"] == "inactive"
    assert games_table.items[("CLS222",)]["archivedAt"] == "2026-01-10T00:00:00Z"

    # Non-roulette game untouched
    assert games_table.items[("TMR333",)]["gameType"] == "T1MER"
    assert players_table.items[("TMR333", 1)]["type"]["T1MER"]["score"] == 999

    # Roulette players reset while preserving identity, validation, quiz, raffleEligible
    p_act = players_table.items[("ACT111", 1)]
    assert p_act["username"] == "Ana"
    assert p_act["validated"] is True
    assert p_act["quizAnswers"] == {"q1": "yes"}
    assert "RULET4" not in p_act["type"]
    assert p_act["type"]["RULETA"] == {"raffleEligible": False}
    assert p_act["ruletaMigrationVersion"] == migration.MIGRATION_VERSION

    p_cls = players_table.items[("CLS222", 1)]
    assert p_cls["type"]["RULETA"] == {"raffleEligible": True}

    # Re-running apply is a clean idempotent no-op
    puts_before = (games_table.puts, players_table.puts)
    second = migration.run_migration(games_table, players_table, apply=True)
    assert second["migratedGames"] == 0
    assert second["migratedPlayers"] == 0
    assert (games_table.puts, players_table.puts) == puts_before


def test_conflict_detected_when_both_rulet4_and_ruleta_exist():
    import pytest
    games_table = MemoryTable([{
        "gameId": "CNF999", "gameType": "RULET4",
        "type": {"RULET4": {"panels": []}, "RULETA": {"panels": []}},
    }], ("gameId",))
    players_table = MemoryTable([], ("gameId", "playerId"))
    with pytest.raises(migration.MigrationError):
        migration.run_migration(games_table, players_table, apply=True)
    assert games_table.puts == 0
