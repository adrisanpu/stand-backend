from copy import deepcopy
from decimal import Decimal
from pathlib import Path
import re

import pytest

from scripts import migrate_v2
from stand_common import client_index, email_verification
from tests.stack_prize_fake import Condition, PrizeDynamo

SECRET = "migration-test-only-not-a-real-secret"
GID = "ABC123"


def test_legacy_tables_are_retained_in_production():
    template = (Path(__file__).resolve().parents[1] / "template.yaml").read_text(encoding="utf-8")
    assert 'LegacyTablesRequired: !Equals [!Ref Environment, prod]' in template
    for logical_id in (
        "StandProdGameTable", "StandProdGameplayerTable",
        "StandStackPrizesTable", "StandKivlyRegistrationTable",
    ):
        block = re.split(r"\n  (?=\S)", template.split(f"  {logical_id}:\n", 1)[1], maxsplit=1)[0]
        assert "Condition: LegacyTablesRequired" in block
        assert "DeletionPolicy: Retain" in block


@pytest.fixture
def db(monkeypatch):
    monkeypatch.setattr(migrate_v2, "Key", Condition)
    monkeypatch.setenv("EMAIL_VERIFICATION_TABLE", "stand-dev-email-verification-table")
    dynamo = PrizeDynamo()
    dynamo.Table("stand-dev-game-table").put_item(Item={
        "gameId": GID, "gameType": "T1MER", "isActive": False, "lastPlayerId": 18,
        "ownerUserId": "owner", "playersCount": 2, "validationCodes": {"1002": 2},
        "stackPrizeRevision": 9, "updatedAt": "2026-01-01T00:00:00Z",
    })
    for pid in (10, 2):
        dynamo.Table("stand-dev-gameplayer-table").put_item(Item={
            "gameId": GID, "playerId": pid, "validationCode": 1000 + pid,
            "email": f"Player{pid}@example.test", "validated": pid == 2,
            "type": {"T1MER": {"timer": 42, "score": Decimal("0.000000000000000000000000003")}},
        })
    for item in ({"id": "award_a", "state": "confirmed", "playerId": 2, "externalId": "ext"},
                 {"id": "job_a", "kind": "grant", "work": "pending", "leaseUntil": 12, "dueAt": 8,
                  "winners": [{"playerId": 10}]}):
        dynamo.Table("stand-dev-stack-prizes").put_item(Item={"gameId": GID, **item})
    dynamo.Table("stand-dev-kivly-registration-table").put_item(Item={
        "id": "signup", "kind": "registration", "state": "pending", "queuedAt": 12,
    })
    return dynamo


def test_resume_replay_and_cutover_guard(db, monkeypatch):
    sources = {name: deepcopy(table.rows) for name, table in db.tables.items()}
    assert migrate_v2.reconcile(db, "dev", SECRET)["missing"]["players-v2"] == 2
    target = db.Table("stand-dev-players-v2")
    assert not target.rows
    with monkeypatch.context() as patch:
        patch.setattr(target, "put_item", interrupted)
        with pytest.raises(TimeoutError):
            migrate_v2.reconcile(db, "dev", SECRET, "apply")
    runtime = db.Table("stand-dev-runtime-v2")
    assert runtime.rows[GID, "RUNTIME"]["lastPlayerId"] == 18
    assert runtime.rows[GID, "CODE#1002"]["playerId"] == 2
    for mode in ("apply", "apply", "verify"):
        assert not migrate_v2.reconcile(db, "dev", SECRET, mode)["missing"]
    assert all(db.Table(name).rows == original for name, original in sources.items())
    game = db.Table("stand-dev-events-v2").rows[GID,]
    assert game["rewardRevision"] == 9 and "validationCodes" not in game
    page = db.Table("stand-dev-leaderboards-v2").rows[GID, "import-v1#import#page#0"]
    assert [row["playerId"] for row in page["results"]] == [2, 10]
    assert page["results"][0]["score"] == Decimal("3E-27")
    assert db.Table("stand-dev-reward-tasks-v2").rows["job_a",]["dueAt"] == 12
    assert db.Table("stand-dev-registrations-v2").rows["signup",]["work"] == "registration"
    award = db.Table("stand-dev-awards-v2").rows["award_a",]
    assert "work" not in award and award["externalId"] == "ext"
    player = email_verification.find_verified_player(
        db.Table("stand-dev-email-verification-table"), target, SECRET, GID, "player2@example.test",
    )
    assert player["playerId"] == 2 and not client_index.has_verified_email_mapping(db, GID, player, SECRET)
    game["configRevision"] += 1
    for mode in ("verify", "apply"):
        with pytest.raises(ValueError, match="divergent"):
            migrate_v2.reconcile(db, "dev", SECRET, mode)
    assert game["configRevision"] == 1


def interrupted(**_):
    raise TimeoutError


def test_preflight_rejects_duplicate_identity_and_uncertain_delivery(db):
    player = db.Table("stand-dev-gameplayer-table").rows[GID, 10]
    player["email"] = " PLAYER2@EXAMPLE.TEST "
    with pytest.raises(ValueError, match="Duplicate identity"):
        migrate_v2.reconcile(db, "dev", SECRET)
    del player["email"]
    db.Table("stand-dev-stack-prizes").rows["award_a",]["emailState"] = "sending"
    with pytest.raises(ValueError, match="Reconcile external"):
        migrate_v2.reconcile(db, "dev", SECRET)
    assert not db.Table("stand-dev-players-v2").rows


def test_provisioning_does_not_switch_consumers():
    previous = "Parameters:\n  Environment:\n    Type: String\nResources:\n  Original:\n    Type: AWS::S3::Bucket\n"
    prepared = migrate_v2.prepare_template(previous)
    assert prepared.endswith("  Original:\n    Type: AWS::S3::Bucket\n")
    assert prepared.count("AWS::DynamoDB::Table") == 7 and "AWS::Serverless::Function" not in prepared
    for table, predecessor in (
        ("StandPlayersV2", "StandEventsV2"), ("StandAwardsV2", "StandPlayersV2"),
        ("StandRewardTasksV2", "StandAwardsV2"), ("StandRegistrationsV2", "StandRewardTasksV2"),
    ):
        assert f"  {table}:\n    Type: AWS::DynamoDB::Table\n    DependsOn: {predecessor}\n" in prepared


def test_shared_historical_identities_require_an_exact_baseline(db):
    shared = db.Table("stand-dev-email-verification-table")
    historical = {"id": "identity:historical", "playerId": 99}
    shared.put_item(Item=historical)
    with pytest.raises(ValueError, match="Unexpected records in email-verification-table"):
        migrate_v2.reconcile(db, "dev", SECRET)
    for mode in ("dry-run", "apply", "verify"):
        migrate_v2.reconcile(db, "dev", SECRET, mode, {historical["id"]: historical})
    assert shared.rows[historical["id"],] == historical
    with pytest.raises(ValueError, match="Unexpected records in email-verification-table"):
        migrate_v2.reconcile(db, "dev", SECRET, "verify", {"identity:other": {"id": "identity:other"}})
    with pytest.raises(ValueError, match="Invalid shared identity baseline"):
        migrate_v2.reconcile(db, "dev", SECRET, "verify", {"invalid": {"id": "invalid"}})
    with pytest.raises(ValueError, match="Unexpected records in email-verification-table"):
        migrate_v2.reconcile(db, "dev", SECRET, "verify", {historical["id"]: {**historical, "playerId": 42}})


def test_deleted_recipient_retains_history_but_cannot_receive_pending_work(db):
    source = db.Table("stand-dev-stack-prizes")
    source.rows["award_a",]["playerId"] = 9
    source.rows["job_a",]["winners"] = [{"playerId": 9}]
    with pytest.raises(ValueError, match="Missing reward recipient"):
        migrate_v2.reconcile(db, "dev", SECRET)
    del source.rows["job_a",]["work"]
    migrate_v2.reconcile(db, "dev", SECRET, "apply")
    assert db.Table("stand-dev-awards-v2").rows["award_a",]["externalId"] == "ext"
    assert "work" not in db.Table("stand-dev-reward-tasks-v2").rows["job_a",]


def test_inactive_duplicate_codes_and_uncertain_orphan_award_are_preserved(db, monkeypatch):
    from stand_common import event_runtime
    from stand_common.http_api import RequestError

    monkeypatch.setenv("EVENT_RUNTIME_TABLE", "stand-dev-runtime-v2")
    players = db.Table("stand-dev-gameplayer-table")
    players.rows[GID, 10]["validationCode"] = 1002
    award = db.Table("stand-dev-stack-prizes").rows["award_a",]
    award.update(playerId=9, state="available", emailState="reconciliation_required")
    migrate_v2.reconcile(db, "dev", SECRET, "apply")
    migrate_v2.reconcile(db, "dev", SECRET, "verify")
    assert db.Table("stand-dev-runtime-v2").rows[GID, "CODE#1002"]["playerIds"] == [2, 10]
    assert db.Table("stand-dev-awards-v2").rows["award_a",] == award
    with pytest.raises(RequestError, match="AmbiguousValidationCode"):
        event_runtime.players_by_code(db, db.Table("stand-dev-players-v2"), GID, 1002)
    with pytest.raises(RequestError, match="AmbiguousValidationCode"):
        event_runtime.removal_actions(db, players.rows[GID, 2])
    award["work"] = "pending"
    with pytest.raises(ValueError, match="Missing reward recipient"):
        migrate_v2.reconcile(db, "dev", SECRET)


def test_orphan_participant_is_copied_without_reconstructing_event(db):
    orphan = {"gameId": "ORPHAN", "playerId": 4, "email": "orphan@example.test",
              "type": {"STACK": {"score": 17}}}
    db.Table("stand-dev-gameplayer-table").put_item(Item=orphan)
    migrate_v2.reconcile(db, "dev", SECRET, "apply")
    migrate_v2.reconcile(db, "dev", SECRET, "verify")
    assert db.Table("stand-dev-players-v2").rows["ORPHAN", 4] == orphan
    assert ("ORPHAN",) not in db.Table("stand-dev-events-v2").rows
    assert not any(row["gameId"] == "ORPHAN" for row in db.Table("stand-dev-runtime-v2").rows.values())


def test_verification_accepts_equivalent_decimals_but_not_boolean_as_number(db):
    migrate_v2.reconcile(db, "dev", SECRET, "apply")
    player = db.Table("stand-dev-players-v2").rows[GID, 2]
    player["type"]["T1MER"]["score"] = Decimal("3.00E-27")
    migrate_v2.reconcile(db, "dev", SECRET, "verify")
    player["validated"] = Decimal(1)
    with pytest.raises(ValueError, match="divergent"):
        migrate_v2.reconcile(db, "dev", SECRET, "verify")
