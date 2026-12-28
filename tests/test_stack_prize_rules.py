import importlib.util
import json
from copy import deepcopy
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from stand_common import rewards as prizes
from stand_common.utils import issue_prize_token, verify_prize_token
from tests.email_fake import FakeDynamoError
from tests.stack_prize_fake import PrizeDynamo, Condition

from operator_api import event_read, event_update, resources
from participant_api import overview, participants, player_api

LEGACY_PROGRAM = {"version": 1, "storefrontUrl": "https://example.kivly.store", "catalog": [
    {"id": "pizza", "source": "stand", "name": "Pizza", "imageKey": None, "limit": None},
    {"id": "coffee", "source": "kivly", "name": "Coffee", "rewardId": "r1", "locationId": "loc"},
], "rules": [
    {"id": "done", "condition": "completed", "prizeIds": ["pizza", "coffee"]},
    {"id": "top", "condition": "top_finish", "topX": 2, "prizeIds": ["pizza", "coffee"]},
    {"id": "final", "condition": "top_final", "topX": 1, "prizeIds": ["coffee"]},
    {"id": "draw", "condition": "raffle", "prizeIds": ["pizza"]},
]}
PROGRAM = prizes.upgrade_program(LEGACY_PROGRAM)
META = {"gameId": "ABC123", "ownerUserId": "owner", "gameType": "STACK", "isActive": True,
        "rewardProgram": PROGRAM, "prizeNotification": {"play": True, "email": True}}
PLAYER = {"gameId": "ABC123", "playerId": 1, "username": "Player",
          "kivly": {"membership": {"locationId": "loc", "customerId": "customer"}},
          "type": {"STACK": {}}}
ATTEMPT = {"attemptId": "a1", "status": "started", "startedAt": "2026-10-26T12:00:00Z",
           "configVersion": "1"}


@pytest.fixture
def rig(monkeypatch):
    for key, value in {
        "GAMES_TABLE": "games", "USERS_TABLE": "users",
        "GAMEPLAYER_TABLE": "players", "AWARDS_TABLE": "prizes",
    }.items():
        monkeypatch.setenv(key, value)
    dynamo = PrizeDynamo()
    from stand_common import leaderboard
    monkeypatch.setattr(leaderboard.boto3, "resource", lambda _: dynamo)
    dynamo.Table("games").put_item(Item=deepcopy(META))
    dynamo.Table("players").put_item(Item=deepcopy(PLAYER))
    monkeypatch.setattr(prizes, "ClientError", FakeDynamoError)
    monkeypatch.setattr(prizes, "BotoCoreError", FakeDynamoError)
    monkeypatch.setattr(prizes, "Key", Condition)
    return dynamo


def meta(dynamo):
    return dynamo.Table("games").get_item(Key={"gameId": "ABC123"})["Item"]


def player(dynamo):
    return dynamo.Table("players").get_item(Key={"gameId": "ABC123", "playerId": 1})["Item"]


def finish(dynamo, score=0):
    current = player(dynamo)
    attempt = current["type"]["STACK"]["attempt"]
    return prizes.finish(dynamo, meta(dynamo), current,
                         {**attempt, "status": "finished", "finishedAt": "2026-10-26T12:01:00Z"}, score)


def test_mixed_rule_validation_keeps_sources_and_rejects_identity_change():
    conn = {"locationId": "loc"}
    result = prizes.validate_program(PROGRAM, META, conn, [{"id": "r1", "name": "Coffee"}], True)
    assert len(result["rules"]) == 4
    changed = deepcopy(PROGRAM)
    changed["rules"][0]["groups"][0]["allocations"] = [{"prizeId": "pizza", "quantity": 1}]
    with pytest.raises(prizes.PrizeError, match="StackRuleIdentityChanged"):
        prizes.validate_program(changed, META, conn, [{"id": "r1", "name": "Coffee"}], True)


def test_score_rule_validation_and_inclusive_range():
    program = deepcopy(PROGRAM)
    program["rules"] = [{
        "id": "score-rule", "condition": "score", "scoreOperator": "between",
        "scoreValue": 10, "scoreMaxValue": 20,
        "groups": [{"allocations": [{"prizeId": "pizza", "quantity": 1}]}],
    }]
    validated = prizes.validate_program(program, META, {"locationId": "loc"},
                                         [{"id": "r1", "name": "Coffee"}], True)
    assert validated["rules"][0]["scoreMaxValue"] == 20
    rule = validated["rules"][0]
    assert all(prizes.score_matches(rule, score) for score in (10, 15, 20))
    assert not prizes.score_matches(rule, 9)
    assert not prizes.score_matches(rule, 21)


@pytest.mark.parametrize("operator,value,maximum,expected", [
    (">", 10, None, [False, False, True]),
    (">=", 10, None, [False, True, True]),
    ("=", 10, None, [False, True, False]),
    ("<=", 10, None, [True, True, False]),
    ("<", 10, None, [True, False, False]),
    ("between", 10, 20, [False, True, False]),
])
def test_score_comparison_operators(operator, value, maximum, expected):
    rule = {"scoreOperator": operator, "scoreValue": value}
    if maximum is not None:
        rule["scoreMaxValue"] = maximum
    assert [prizes.score_matches(rule, score) for score in (9, 10, 21)] == expected


@pytest.mark.parametrize("changes", [
    {"scoreOperator": "between", "scoreValue": 20, "scoreMaxValue": 10},
    {"scoreOperator": "between", "scoreValue": 0},
    {"scoreOperator": ">=", "scoreValue": True},
    {"scoreOperator": "!=", "scoreValue": 10},
    {"scoreOperator": ">=", "scoreValue": -1},
    {"scoreOperator": ">=", "scoreValue": 10, "scoreMaxValue": 20},
])
def test_score_rule_validation_rejects_invalid_values(changes):
    program = deepcopy(PROGRAM)
    program["rules"] = [{
        "id": "score-rule", "condition": "score",
        **changes, "groups": [{"allocations": [{"prizeId": "pizza", "quantity": 1}]}],
    }]
    with pytest.raises(prizes.PrizeError, match="InvalidStackPrizeScore"):
        prizes.validate_program(program, META, {"locationId": "loc"},
                                [{"id": "r1", "name": "Coffee"}], True)


def v2_program(mode="all"):
    return {**deepcopy(PROGRAM), "version": 2, "rules": [{
        "id": r["id"], "condition": r["condition"],
        **({"topX": r["topX"]} if "topX" in r else {}),
        "mode": mode, "allocations": deepcopy(r["groups"][0]["allocations"]),
    } for r in PROGRAM["rules"]]}


@pytest.mark.parametrize("old", [LEGACY_PROGRAM, v2_program(), v2_program("random_one")])
def test_old_program_save_normalizes_without_rule_identity_changes(old):
    normalized = prizes.upgrade_program(old)
    old_meta = {**META, "rewardProgram": old}
    result = prizes.validate_program(normalized, old_meta, {"locationId": "loc"},
                                     [{"id": "r1", "name": "Coffee"}], True)
    assert result["version"] == 3
    assert result["rules"] == normalized["rules"]
    assert [r["id"] for r in result["rules"]] == [r["id"] for r in old["rules"]]
    assert all("mode" not in r and "allocations" not in r for r in result["rules"])
    assert prizes.upgrade_program(old)["rules"] == normalized["rules"]
    if old["version"] == 2 and old["rules"][0]["mode"] == "random_one":
        assert len(result["rules"][0]["groups"]) == 2
        assert all(len(g["allocations"]) == 1 for g in result["rules"][0]["groups"])


@pytest.mark.parametrize("groups", [
    [], [{}], [{"allocations": []}], [{"allocations": "pizza"}],
    [{"allocations": [{"prizeId": "missing", "quantity": 1}]}],
    [{"allocations": [{"prizeId": "pizza", "quantity": True}]}],
    [{"allocations": [{"prizeId": "pizza", "quantity": 0}]}],
    [{"allocations": [{"prizeId": "pizza", "quantity": 11}]}],
    [{"allocations": [{"prizeId": "pizza", "quantity": 1}] * 2}],
    [{"allocations": [{"prizeId": "pizza", "quantity": 1}]}] * 9,
    [{"allocations": [{"prizeId": "pizza", "quantity": 1}] * 9}],
])
def test_v3_rejects_invalid_groups(groups):
    program = deepcopy(PROGRAM)
    program["rules"] = [{"id": "new-rule", "condition": "completed", "groups": groups}]
    with pytest.raises(prizes.PrizeError, match="InvalidStackRulePrizes"):
        prizes.validate_program(program, META, {"locationId": "loc"},
                                [{"id": "r1", "name": "Coffee"}], True)


def test_v3_allows_same_prize_across_groups_but_rejects_old_rule_fields():
    program = deepcopy(PROGRAM)
    group = {"allocations": [{"prizeId": "pizza", "quantity": 10}]}
    program["rules"] = [{"id": "new-rule", "condition": "completed", "groups": [group] * 8}]
    assert len(prizes.validate_program(program, META, {"locationId": "loc"},
                                      [{"id": "r1", "name": "Coffee"}], True)["rules"][0]["groups"]) == 8
    program["rules"][0]["mode"] = "all"
    with pytest.raises(prizes.PrizeError, match="InvalidStackPrizeRule"):
        prizes.validate_program(program, META, {"locationId": "loc"},
                                [{"id": "r1", "name": "Coffee"}], True)


def test_or_selection_is_uniform_by_group_not_stock_or_group_size(rig, monkeypatch):
    program = deepcopy(PROGRAM)
    program["catalog"] = [
        {"id": pid, "source": "stand", "name": pid, "stockTotal": 1000}
        for pid in ("pizza", "coffee", "empty")
    ]
    program["rules"] = [{"id": "packages", "condition": "completed", "groups": [
        {"allocations": [{"prizeId": "pizza", "quantity": 10},
                         {"prizeId": "coffee", "quantity": 10}]},
        {"allocations": [{"prizeId": "coffee", "quantity": 1}]},
        {"allocations": [{"prizeId": "empty", "quantity": 1}]},
    ]}]
    game = {**meta(rig), "rewardProgram": program, "rewardStock": {
        "pizza": {"total": 1000, "remaining": 1},
        "coffee": {"total": 1000, "remaining": 500},
        "empty": {"total": 1000, "remaining": 0},
    }}
    rig.Table("games").put_item(Item=game)
    calls = []
    def choose(options):
        calls.append(deepcopy(options))
        assert options == [g["allocations"] for g in program["rules"][0]["groups"][:2]]
        return options[0]
    monkeypatch.setattr(prizes.secrets, "choice", choose)
    prizes.allocate_rule(rig, game, PLAYER, program, program["rules"][0], "package-job")
    first_stock = meta(rig)["rewardStock"]
    prizes.allocate_rule(rig, game, PLAYER, program, program["rules"][0], "package-job")
    assert len(calls) == 1
    assert first_stock == meta(rig)["rewardStock"]
    assert first_stock["pizza"]["remaining"] == 0
    assert first_stock["coffee"]["remaining"] == 490
    awards = [r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]
    assert len(awards) == 11


@pytest.mark.parametrize("limited,remaining,expected", [(True, 5, "not_eligible"),
                                                       (False, 0, "out_of_stock")])
def test_unavailable_groups_never_draw_or_award(rig, monkeypatch, limited, remaining, expected):
    program = deepcopy(PROGRAM)
    program["catalog"] = [{**program["catalog"][0], "limit": 1 if limited else None}]
    program["rules"] = [{"id": "empty", "condition": "completed", "groups": [
        {"allocations": [{"prizeId": "pizza", "quantity": 3}]},
    ]}]
    game = {**meta(rig), "rewardProgram": program,
            "rewardStock": {"pizza": {"total": 5, "remaining": remaining}}}
    rig.Table("games").put_item(Item=game)
    choice = MagicMock()
    monkeypatch.setattr(prizes.secrets, "choice", choice)
    prizes.allocate_rule(rig, game, PLAYER, program, program["rules"][0], "empty-job", rank=2)
    prizes.allocate_rule(rig, game, PLAYER, program, program["rules"][0], "empty-job", rank=2)
    choice.assert_not_called()
    rows = prizes.records(rig, "ABC123")
    assert len(rows) == 1 and rows[0]["state"] == expected


@pytest.mark.parametrize("old", [LEGACY_PROGRAM, v2_program("random_one")])
def test_legacy_awards_survive_conversion_without_reaward(rig, old):
    game = {**meta(rig), "rewardProgram": old}
    previous_awards = prizes.award_rows(game, PLAYER, old, {"completed"}, rank=1)
    for row in previous_awards:
        for item in prizes.reward_data.split_reward(row)[0]:
            rig.Table("prizes").put_item(Item=item)
    program = prizes.upgrade_program(old)
    game.update(rewardProgram=program, rewardStock=prizes.initial_stock(program, previous_awards))
    rig.Table("games").put_item(Item=game)
    prizes.allocate_rule(rig, game, PLAYER, program, program["rules"][0], "new-format-job", rank=1)
    assert len([r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]) == len(previous_awards)
    assert meta(rig)["rewardStock"] == game["rewardStock"]


def test_old_v2_job_still_delivers_and_retries_idempotently(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    task = prizes.job(meta(rig), "completed", [{"playerId": 1, "rank": 1}])
    task["program"] = v2_program("random_one")
    prizes.task_table(rig).put_item(Item=task)
    monkeypatch.setattr(prizes.secrets, "choice", lambda options: options[0])
    worker.grant(task)
    worker.grant(task)
    awards = [r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]
    assert len(awards) == 1 and awards[0]["prize"]["id"] == "pizza"


def test_group_stock_revision_conflict_rolls_back_units_and_ledger(rig, monkeypatch):
    game = meta(rig)
    original_stock = prizes.initial_stock(PROGRAM)
    game["rewardStock"] = original_stock
    rig.Table("games").put_item(Item=game)
    real_transact = prizes.transact
    def conflicting_transact(dynamo, operations):
        real_transact(dynamo, [prizes.game_update(meta(dynamo), "")])
        real_transact(dynamo, operations)
    monkeypatch.setattr(prizes, "transact", conflicting_transact)
    with pytest.raises(prizes.PrizeError, match="StackPrizeConflict"):
        prizes.allocate_rule(rig, game, PLAYER, PROGRAM, PROGRAM["rules"][0], "racing-job")
    assert prizes.records(rig, "ABC123") == []
    assert meta(rig)["rewardStock"] == original_stock
    monkeypatch.setattr(prizes, "transact", real_transact)
    prizes.allocate_rule(rig, meta(rig), PLAYER, PROGRAM, PROGRAM["rules"][0], "racing-job")
    prizes.allocate_rule(rig, meta(rig), PLAYER, PROGRAM, PROGRAM["rules"][0], "racing-job")
    rows = prizes.records(rig, "ABC123")
    assert len(rows) == 3
    assert meta(rig)["rewardStock"]["pizza"]["remaining"] == 999


def test_kivly_prize_image_is_taken_only_from_verified_catalog_not_save_payload():
    program = deepcopy(PROGRAM)
    program["catalog"][1]["imageUrl"] = "https://spoofed.test/image.png"
    result = prizes.validate_program(program, META, {"locationId": "loc"}, [{
        "id": "r1", "name": "Coffee", "imageUrl": "https://cdn.kivly.store/verified.png",
    }], True)
    assert result["catalog"][1]["imageUrl"] == "https://cdn.kivly.store/verified.png"
    no_image = prizes.validate_program(program, META, {"locationId": "loc"},
                                       [{"id": "r1", "name": "Coffee"}], True)
    assert "imageUrl" not in no_image["catalog"][1]


def test_kivly_prize_can_use_an_owned_uploaded_image_and_clear_it(monkeypatch):
    s3 = MagicMock()
    s3.generate_presigned_url.return_value = "https://signed.test/image.png"
    monkeypatch.setattr(prizes.boto3, "client", lambda _: s3)
    monkeypatch.setenv("USER_MEDIA_BUCKET", "media")
    key = "games/owner/ABC123/ranking/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.png"
    program = deepcopy(PROGRAM)
    program["catalog"][1]["imageKey"] = key
    result = prizes.validate_program(program, META, {"locationId": "loc"}, [{
        "id": "r1", "name": "Coffee", "imageUrl": "https://cdn.kivly.store/verified.png",
    }], True)
    assert result["catalog"][1]["imageKey"] == key
    assert prizes.program_view(result, META)["catalog"][1]["imageUrl"] == "https://signed.test/image.png"
    assert prizes.image_url(result["catalog"][1], META) == "https://signed.test/image.png"
    program["catalog"][1]["imageKey"] = None
    cleared = prizes.validate_program(program, META, {"locationId": "loc"}, [{
        "id": "r1", "name": "Coffee", "imageUrl": "https://cdn.kivly.store/verified.png",
    }], True)
    assert prizes.program_view(cleared, META)["catalog"][1]["imageUrl"] is None


@pytest.mark.parametrize("key", [
    "games/other/ABC123/ranking/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.png",
    "games/owner/XYZ789/ranking/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.png",
    "games/staged/owner/ABC123/ranking/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.png",
    "https://untrusted.test/image.png", "", 123,
])
def test_kivly_prize_rejects_unverified_image_keys(key):
    program = deepcopy(PROGRAM)
    program["catalog"][1]["imageKey"] = key
    with pytest.raises(prizes.PrizeError, match="InvalidStackPrizeImage"):
        prizes.validate_program(program, META, {"locationId": "loc"}, [{"id": "r1", "name": "Coffee"}], True)


def test_owner_save_promotes_kivly_upload_and_returns_fresh_image(rig, monkeypatch):
    from stand_common import reward_api as stack_prize_api
    conn = {"locationId": "loc", "ownerId": "business"}
    client = MagicMock()
    client.list_rewards.return_value = [{"id": "r1", "name": "Coffee"}]
    monkeypatch.setattr(stack_prize_api.registration, "connection", lambda *_: conn)
    monkeypatch.setattr(stack_prize_api.registration, "account_game_settings", lambda *_: {"enabled": True})
    monkeypatch.setattr(stack_prize_api.registration, "_client", lambda *_: client)
    s3 = MagicMock()
    s3.generate_presigned_url.side_effect = lambda _, **kw: "signed:" + kw["Params"]["Key"]
    monkeypatch.setattr(prizes.boto3, "client", lambda _: s3)
    monkeypatch.setenv("USER_MEDIA_BUCKET", "media")
    staged = "games/staged/owner/ABC123/ranking/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.png"
    program = deepcopy(PROGRAM)
    program["catalog"][1]["imageKey"] = staged
    read_image = MagicMock(return_value=b"verified-png")
    event = {"requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
             "body": json.dumps({"gameId": "ABC123", "program": program})}
    response = stack_prize_api.handle(event, "PUT", rig, lambda _: True, read_image)
    assert response["statusCode"] == 200, response
    saved = meta(rig)["rewardProgram"]["catalog"][1]
    assert saved["imageKey"].startswith("games/owner/ABC123/ranking/")
    read_image.assert_called_once_with(staged)
    s3.put_object.assert_called_once_with(
        Bucket="media", Key=saved["imageKey"], Body=b"verified-png", ContentType="image/png",
    )
    assert json.loads(response["body"])["program"]["catalog"][1]["imageUrl"] == "signed:" + saved["imageKey"]


@pytest.mark.parametrize("url", ["http://example.kivly.store", "https://kivly.store.attacker.test",
                                "https://user:pass@example.kivly.store", "https://example.kivly.store/add-to-wallet",
                                "https://example.kivly.store?customer_id=x", "https://example.kivly.store:444",
                                "https://[invalid"])
def test_storefront_rejects_unsafe_or_customer_specific_urls(url):
    with pytest.raises(prizes.PrizeError):
        prizes.storefront(url)


def test_zero_score_finish_persists_grant_job_atomically(rig, monkeypatch):
    game = meta(rig)
    game["prizeNotification"] = {"play": False, "email": True}
    rig.Table("games").put_item(Item=game)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    assert finish(rig) == 1
    rows = prizes.records(rig, "ABC123")
    assert len(rows) == 1 and rows[0]["kind"] == "grant"
    assert rows[0]["condition"] == "finish"
    process_grants(rig, monkeypatch)
    awards = [r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]
    assert len(awards) == 2
    assert sum(r["state"] == "available" for r in awards) == 1
    assert sum(r.get("work") == "pending" for r in awards) == 2
    assert next(r for r in awards if r["prize"]["source"] == "stand")["emailState"] == "pending"
    assert player(rig)["type"]["STACK"]["rankAtFinish"] == 1


@pytest.mark.parametrize("score,expected_awards", [(9, 0), (10, 1), (20, 1), (21, 0)])
def test_score_prize_is_awarded_only_when_final_score_is_within_range(rig, monkeypatch, score, expected_awards):
    program = deepcopy(PROGRAM)
    program["rules"] = [{
        "id": "score-rule", "condition": "score", "scoreOperator": "between",
        "scoreValue": 10, "scoreMaxValue": 20,
        "groups": [{"allocations": [{"prizeId": "pizza", "quantity": 1}]}],
    }]
    game = meta(rig)
    game["rewardProgram"] = program
    rig.Table("games").put_item(Item=game)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig, score)
    task = next(row for row in prizes.records(rig, "ABC123") if row.get("kind") == "grant")
    assert task["winners"][0]["score"] == score

    worker = delivery_module(monkeypatch, rig)
    worker.grant(task)

    awards = [row for row in prizes.records(rig, "ABC123") if row["id"].startswith("award_")]
    assert len(awards) == expected_awards


def test_retried_finish_does_not_change_score_or_grant_again(rig):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    stale_player, stale_meta = player(rig), meta(rig)
    finish(rig, 3)
    with pytest.raises(prizes.PrizeError, match="StackPrizeConflict"):
        prizes.finish(rig, stale_meta, stale_player, {**ATTEMPT, "status": "finished", "finishedAt": "2026-10-26T12:01:00Z"}, 9)
    assert player(rig)["type"]["STACK"]["score"] == 3
    assert len(prizes.records(rig, "ABC123")) == 1


def test_finish_enqueues_only_after_committing_outbox(rig, monkeypatch):
    queue = MagicMock()
    monkeypatch.setenv("REWARD_WORKER_FUNCTION", "delivery-fn")
    monkeypatch.setattr(prizes.boto3, "client", lambda service: queue)
    def sent(**message):
        key = json.loads(message["Payload"])
        row = prizes.task_table(rig).get_item(Key=key)["Item"]
        assert row["kind"] == "grant" and row["work"] == "grant"
        assert player(rig)["type"]["STACK"]["attempt"]["status"] == "finished"
    queue.invoke.side_effect = sent
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    queue.invoke.assert_called_once()
    assert queue.invoke.call_args.kwargs["FunctionName"] == "delivery-fn"
    assert queue.invoke.call_args.kwargs["InvocationType"] == "Event"


def test_failed_finish_transaction_never_enqueues(rig, monkeypatch):
    enqueue = MagicMock()
    monkeypatch.setattr(prizes, "enqueue", enqueue)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    stale = meta(rig)
    prizes.transact(rig, [prizes.game_update(meta(rig), "")])
    with pytest.raises(prizes.PrizeError):
        prizes.finish(rig, stale, player(rig),
                      {**ATTEMPT, "status": "finished", "finishedAt": "2026-10-26T12:01:00Z"}, 4)
    enqueue.assert_not_called()


def test_enqueue_failure_keeps_successful_finish_and_recoverable_job(rig, monkeypatch):
    queue, logger = MagicMock(), MagicMock()
    queue.invoke.side_effect = FakeDynamoError("ServiceUnavailable")
    monkeypatch.setenv("REWARD_WORKER_FUNCTION", "delivery-fn")
    monkeypatch.setattr(prizes.boto3, "client", lambda service: queue)
    monkeypatch.setattr(prizes, "log", logger)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    assert finish(rig) == 1
    task = prizes.records(rig, "ABC123")[0]
    assert task["work"] == "grant" and task["dueAt"] == 0
    logger.assert_called_once()
    worker = delivery_module(monkeypatch, rig)
    queue.invoke.side_effect = None
    worker.dispatch()
    assert queue.invoke.call_count == 2
    assert prizes.task_table(rig).get_item(Key={"gameId": task["gameId"], "id": task["id"]})["Item"]["dueAt"] == 0


def test_allocation_immediately_enqueues_committed_delivery_and_email_awards(rig, monkeypatch):
    game = meta(rig)
    game["prizeNotification"] = {"play": False, "email": True}
    rig.Table("games").put_item(Item=game)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    sent = []
    def enqueue(row):
        stored = rig.Table("prizes").get_item(Key={"gameId": row["gameId"], "id": row["id"]})["Item"]
        assert stored["state"] in ("queued", "available") and stored["work"] == "pending"
        sent.append(row)
        return True
    monkeypatch.setattr(prizes, "enqueue", enqueue)
    process_grants(rig, monkeypatch)
    assert len(sent) == 2 and {r["prize"]["source"] for r in sent} == {"stand", "kivly"}
    process_grants(rig, monkeypatch)
    assert len(sent) == 2


def test_enqueue_async_invokes_delivery_with_row_key_only(monkeypatch):
    queue, services = MagicMock(), []
    monkeypatch.setenv("REWARD_WORKER_FUNCTION", "delivery-fn")
    monkeypatch.setattr(prizes.boto3, "client", lambda service: services.append(service) or queue)
    row = {"gameId": "ABC123", "id": "award_1", "customerId": "customer"}
    assert prizes.enqueue(row)
    assert services == ["lambda"]
    call = queue.invoke.call_args.kwargs
    assert call["FunctionName"] == "delivery-fn" and call["InvocationType"] == "Event"
    assert json.loads(call["Payload"]) == {"gameId": "ABC123", "id": "award_1"}


def test_missing_queue_configuration_is_logged(monkeypatch):
    monkeypatch.delenv("REWARD_WORKER_FUNCTION", raising=False)
    logger = MagicMock()
    monkeypatch.setattr(prizes, "log", logger)
    assert not prizes.enqueue({"gameId": "ABC123", "id": "job_1"})
    assert logger.call_args.args[1]["code"] == "MissingQueueConfiguration"


def test_finish_without_completion_rules_does_not_enqueue(rig, monkeypatch):
    game = meta(rig)
    game["rewardProgram"]["rules"] = [PROGRAM["rules"][2]]
    rig.Table("games").put_item(Item=game)
    enqueue = MagicMock()
    monkeypatch.setattr(prizes, "enqueue", enqueue)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    assert finish(rig) == 1
    enqueue.assert_not_called()
    assert prizes.records(rig, "ABC123") == []


def test_finish_to_delivery_runs_from_queue_without_scheduler(rig, monkeypatch):
    game = meta(rig)
    game["prizeNotification"] = {"play": False, "email": True}
    rig.Table("games").put_item(Item=game)
    worker = delivery_module(monkeypatch, rig)
    queue, client = MagicMock(), MagicMock()
    monkeypatch.setenv("REWARD_WORKER_FUNCTION", "delivery-fn")
    monkeypatch.setattr(prizes.boto3, "client", lambda service: queue)
    messages = []
    queue.invoke.side_effect = lambda **message: messages.append(message["Payload"])
    redemptions = []
    client.customer_rewards.side_effect = lambda *_: deepcopy(redemptions)
    def earn(*_):
        redemptions.append({"id": str(len(redemptions)), "reward_id": "r1"})
        return {"success": True}
    client.earn_reward.side_effect = earn
    client.get_customer.return_value = {"id": "customer", "is_active": True, "phone": "+34123456789"}
    monkeypatch.setattr(worker.registration, "connection", lambda *_: {"locationId": "loc", "ownerId": "owner"})
    monkeypatch.setattr(worker.registration, "_client", lambda *_: client)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    processed = 0
    while messages:
        processed += 1
        assert processed <= 3
        message = messages.pop(0)
        event = {"Records": [{"messageId": str(processed), "body": message}]}
        assert worker.lambda_handler(event, None) == {"batchItemFailures": []}
        assert worker.lambda_handler(event, None) == {"batchItemFailures": []}
    assert processed == 3
    rows = prizes.records(rig, "ABC123")
    assert sum(r.get("state") == "available" for r in rows) == 1
    assert sum(r.get("state") == "confirmed" and r.get("customerId") == "customer" for r in rows) == 1
    pending = [r for r in rows if r.get("work") == "pending"]
    assert len(pending) == 2
    assert all(r["state"] in ("available", "confirmed") and r["emailState"] == "pending" for r in pending)
    assert client.earn_reward.call_count == 1
    client.customer_rewards.assert_not_called()


def test_rule_snapshot_is_taken_at_start(rig, monkeypatch):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    changed = meta(rig)
    changed["rewardProgram"]["rules"] = []
    changed["rewardRevision"] += 1
    rig.Table("games").put_item(Item=changed)
    finish(rig)
    process_grants(rig, monkeypatch)
    assert len([r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]) == 2


def test_concurrent_finish_revision_conflict_rolls_back_score_and_awards(rig):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    stale = meta(rig)
    prizes.transact(rig, [prizes.game_update(meta(rig), "")])
    with pytest.raises(prizes.PrizeError):
        prizes.finish(rig, stale, player(rig),
                      {**ATTEMPT, "status": "finished", "finishedAt": "2026-10-26T12:01:00Z"}, 4)
    assert "score" not in player(rig)["type"]["STACK"]
    assert prizes.records(rig, "ABC123") == []


def test_close_blocks_starts_waits_then_freezes_once(rig):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    with pytest.raises(prizes.PrizeError, match="StackClosingStarted"):
        prizes.close(rig, meta(rig), [])
    assert meta(rig)["rewardState"] == "closing"
    with pytest.raises(prizes.PrizeError, match="StackClosing"):
        prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    prizes.close(rig, meta(rig), [])
    assert meta(rig)["rewardState"] == "closing"
    finish(rig)
    prizes.close(rig, meta(rig), [])
    assert meta(rig)["rewardState"] == "closed"
    tasks = [r for r in prizes.records(rig, "ABC123") if r.get("kind") == "grant"]
    assert len(tasks) == 2 and any(t["winners"] == [{"playerId": 1, "rank": 1, "score": 0}] for t in tasks)
    prizes.close(rig, meta(rig), [])
    assert len([r for r in prizes.records(rig, "ABC123") if r.get("kind") == "grant"]) == 2


def test_excluded_attempt_cannot_finish_or_receive_final_awards(rig):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    with pytest.raises(prizes.PrizeError):
        prizes.close(rig, meta(rig), [])
    prizes.close(rig, meta(rig), [1])
    assert player(rig)["type"]["STACK"]["attempt"]["status"] == "excluded"
    with pytest.raises(prizes.PrizeError, match="StackClosed"):
        finish(rig)
    assert not any(r["id"].startswith("award_") for r in prizes.records(rig, "ABC123"))


def test_individual_qr_can_only_redeem_one_stand_award(rig, monkeypatch):
    saved = meta(rig)
    saved["rewardProgram"]["rules"][0]["groups"][0]["allocations"][0]["quantity"] = 2
    rig.Table("games").put_item(Item=saved)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    process_grants(rig, monkeypatch)
    awards = prizes.records(rig, "ABC123")
    awards = [r for r in awards if r["id"].startswith("award_")]
    stand = [r for r in awards if r["prize"]["source"] == "stand"]
    secret = "s" * 32
    token = issue_prize_token("ABC123", 1, "a", secret, award_id=stand[0]["id"])
    claims = verify_prize_token(token, secret)
    assert claims["awardId"] == stand[0]["id"]
    prizes.redeem(rig, "ABC123", 1, claims["awardId"])
    with pytest.raises(prizes.PrizeError, match="AlreadyDelivered"):
        prizes.redeem(rig, "ABC123", 1, claims["awardId"])
    with pytest.raises(prizes.PrizeError, match="NotEligible"):
        prizes.redeem(rig, "ABC123", 2, stand[1]["id"])
    kivly = next(r for r in awards if r["prize"]["source"] == "kivly")
    with pytest.raises(prizes.PrizeError, match="NotEligible"):
        prizes.redeem(rig, "ABC123", 1, kivly["id"])
    assert rig.Table("prizes").get_item(Key={"gameId": "ABC123", "id": stand[1]["id"]})["Item"]["state"] == "available"


def delivery_module(monkeypatch, rig):
    path = Path(__file__).parents[1] / "src" / "reward_worker" / "lambda_function.py"
    spec = importlib.util.spec_from_file_location("stack_delivery_tests", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(module, "dynamo", rig)
    monkeypatch.setattr(module, "ClientError", FakeDynamoError)
    return module


def test_worker_defers_pending_jobs_for_archived_games(rig, monkeypatch):
    import time

    worker = delivery_module(monkeypatch, rig)
    worker.grant = MagicMock(side_effect=AssertionError("archived work must not be processed"))
    rig.Table("games").update_item(
        Key={"gameId": "ABC123"}, UpdateExpression="SET archivedAt = :now",
        ExpressionAttributeValues={":now": "2026-11-04T00:00:00Z"},
    )
    row = {
        "gameId": "ABC123", "id": "job_archived", "kind": "grant", "work": "grant", "dueAt": 0,
        "program": PROGRAM, "condition": "finish", "winners": [{"playerId": 1, "rank": 1, "score": 0}],
        "ownerUserId": "owner",
    }
    prizes.task_table(rig).put_item(Item=row)

    result = worker.lambda_handler({"Records": [{
        "messageId": "archived-job",
        "body": json.dumps({"gameId": "ABC123", "id": "job_archived"}),
    }]}, None)

    assert result == {"batchItemFailures": []}
    worker.grant.assert_not_called()
    deferred = prizes.task_table(rig).get_item(Key={"gameId": "ABC123", "id": "job_archived"})["Item"]
    assert deferred["work"] == "grant"
    assert deferred["dueAt"] >= int(time.time()) + 299


def process_grants(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    for row in prizes.records(rig, "ABC123"):
        if row.get("kind") == "grant":
            worker.grant(row)


def test_prize_notification_defaults_to_play_only_and_skips_email(rig):
    assert prizes.notification_channels({}) == {"play": True, "email": False}
    assert prizes.notification_channels({"prizeNotification": {"play": False, "email": False}}) == {
        "play": True, "email": False}
    assert prizes.notification_channels({"prizeNotification": {"play": False, "email": True}}) == {
        "play": False, "email": True}
    assert prizes.notification_channels({"prizeNotification": {"play": True, "email": True}}) == {
        "play": True, "email": False}
    assert prizes.validate_notification({"play": False, "email": False, "instagram": True}) == {
        "play": False, "email": False, "instagram": True}
    for bad in ({"play": False, "email": False}, {"play": "yes", "email": True}, {"play": True}, [], None,
                {"play": True, "email": True}, {"play": True, "email": False, "sms": True}):
        with pytest.raises(prizes.PrizeError):
            prizes.validate_notification(bad)
    game = {k: v for k, v in meta(rig).items() if k != "prizeNotification"}
    stand = next(p for p in PROGRAM["catalog"] if p["source"] == "stand")
    row = prizes.award_units(game, player(rig), {"id": "rule", "condition": "completed"}, stand, 1)[0]
    assert row["state"] == "available"
    assert "emailState" not in row and "work" not in row


def test_disabled_email_channel_clears_pending_email_without_sending(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    game = meta(rig)
    game["prizeNotification"] = {"play": True, "email": False}
    rig.Table("games").put_item(Item=game)
    stand = next(p for p in PROGRAM["catalog"] if p["source"] == "stand")
    row = prizes.award_units({**game, "prizeNotification": {"play": True, "email": True}}, player(rig),
                             {"id": "rule", "condition": "completed"}, stand, 1)[0]
    row.pop("deliveryChannels")
    rig.Table("prizes").put_item(Item=row)
    monkeypatch.setattr(worker, "build_reward_message", lambda *_, **__: pytest.fail("email must not be built"))
    worker.notify(row)
    saved = rig.Table("prizes").get_item(Key={"gameId": "ABC123", "id": row["id"]})["Item"]
    assert "emailState" not in saved and "work" not in saved and saved["state"] == "available"


def test_award_channels_survive_game_channel_change(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    game = meta(rig)
    stand = next(p for p in PROGRAM["catalog"] if p["source"] == "stand")
    original = {**game, "prizeNotification": {"play": False, "email": True}}
    row = prizes.award_units(original, player(rig), {"id": "rule", "condition": "completed"}, stand, 1)[0]
    rig.Table("prizes").put_item(Item=row)
    game["prizeNotification"] = {"play": True, "email": False}
    rig.Table("games").put_item(Item=game)
    assert worker._email_disabled(row) is False
    assert prizes.award_notification_channels(game, row) == {"play": False, "email": True}
    legacy = {key: value for key, value in row.items() if key != "deliveryChannels"}
    game["legacyPrizeNotification"] = {"play": False, "email": True}
    assert prizes.award_notification_channels(game, legacy) == {"play": False, "email": True}
    game["legacyPrizeNotification"] = {"play": True, "email": True}
    assert prizes.award_notification_channels(game, legacy) == {"play": True, "email": True}


def test_award_transaction_rejects_stale_channel(rig):
    game = meta(rig)
    operation = prizes.game_update(game, "")
    changed = {**game, "prizeNotification": {"play": False, "email": True}}
    rig.Table("games").put_item(Item=changed)
    with pytest.raises(prizes.PrizeError, match="StackPrizeConflict"):
        prizes.transact(rig, [operation])
    assert meta(rig)["prizeNotification"] == changed["prizeNotification"]


def test_public_awards_use_their_own_channel(rig, monkeypatch):
    monkeypatch.setattr(prizes.registration, "connection", lambda *_: None)
    stand = next(p for p in PROGRAM["catalog"] if p["source"] == "stand")
    rule = {"id": "rule", "condition": "completed"}
    web = prizes.award_units({**meta(rig), "prizeNotification": {"play": True, "email": False}},
                             player(rig), rule, stand, 1, job_id="web")[0]
    email = prizes.award_units({**meta(rig), "prizeNotification": {"play": False, "email": True}},
                               player(rig), rule, stand, 1, job_id="email")[0]
    prizes.transact(rig, [prizes.put(web), prizes.put(email)])
    awards = {a["id"]: a for a in prizes.public_awards(rig, meta(rig), player(rig), lambda _: "token")["awards"]}
    assert awards[web["id"]]["token"] == "token"
    assert awards[email["id"]]["token"] is None


def test_public_awards_report_pending_until_grant_job_is_processed(rig, monkeypatch):
    monkeypatch.setattr(prizes.registration, "connection", lambda *_: None)
    monkeypatch.setattr(prizes, "enqueue", lambda *_: True)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    assert prizes.public_awards(rig, meta(rig), player(rig), lambda _: "t")["pending"] is True
    process_grants(rig, monkeypatch)
    result = prizes.public_awards(rig, meta(rig), player(rig), lambda _: "t")
    assert result["pending"] is any(a["state"] == "queued" for a in result["awards"])


def test_worker_earns_once_without_browser_and_handles_multiple_identical_rewards(rig, monkeypatch):
    saved = meta(rig)
    saved["rewardProgram"]["rules"][0]["groups"][0]["allocations"][1]["quantity"] = 2
    rig.Table("games").put_item(Item=saved)
    worker = delivery_module(monkeypatch, rig)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    task = next(r for r in prizes.records(rig, "ABC123") if r.get("kind") == "grant")
    worker.grant(task)
    client = MagicMock()
    redemptions = []
    client.customer_rewards.side_effect = lambda *_: deepcopy(redemptions)
    def earn(*_):
        redemptions.append({"id": str(len(redemptions)), "reward_id": "r1"})
        return {"success": True}
    client.earn_reward.side_effect = earn
    client.get_customer.return_value = {"id": "customer", "is_active": True, "phone": "+34123456789"}
    monkeypatch.setattr(worker.registration, "connection", lambda *_: {"locationId": "loc", "ownerId": "owner"})
    monkeypatch.setattr(worker.registration, "_client", lambda *_: client)
    for row in prizes.records(rig, "ABC123"):
        if row.get("id", "").startswith("award_") and row["prize"]["source"] == "kivly":
            worker.deliver(row)
            worker.deliver(rig.Table("prizes").get_item(Key={"gameId": "ABC123", "id": row["id"]})["Item"])
    assert client.earn_reward.call_count == 2
    assert len(redemptions) == 2
    assert all(r["state"] == "confirmed" for r in prizes.records(rig, "ABC123")
               if r.get("id", "").startswith("award_") and r["prize"]["source"] == "kivly")
    client.customer_rewards.assert_not_called()


def test_success_ack_confirms_even_when_kivly_redemption_history_is_empty(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    row = next(r for r in prizes.award_rows(META, PLAYER, PROGRAM, {"completed"}, 1)
               if r["prize"]["source"] == "kivly")
    rig.Table("prizes").put_item(Item=row)
    client = MagicMock()
    client.customer_rewards.return_value = []
    client.earn_reward.return_value = {"success": True, "message": "Reward earned"}
    client.get_customer.return_value = {"id": "customer", "is_active": True, "phone": "+34123456789"}
    monkeypatch.setattr(worker.registration, "connection", lambda *_: {"locationId": "loc", "ownerId": "owner"})
    monkeypatch.setattr(worker.registration, "_client", lambda *_: client)

    worker.deliver(row)

    current = rig.Table("prizes").get_item(Key={"gameId": row["gameId"], "id": row["id"]})["Item"]
    assert current["state"] == "confirmed"
    assert "redemptionId" not in current
    assert "work" not in current
    assert current.get("emailState") != "pending"
    client.customer_rewards.assert_not_called()
    assert client.earn_reward.call_count == 1


def test_confirmed_award_is_not_requested_again(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    row = next(r for r in prizes.award_rows(META, PLAYER, PROGRAM, {"completed"}, 1)
               if r["prize"]["source"] == "kivly")
    rig.Table("prizes").put_item(Item=row)
    client = MagicMock()
    client.customer_rewards.return_value = []
    client.earn_reward.return_value = {"success": True}
    client.get_customer.return_value = {"id": "customer", "is_active": True, "phone": "+34123456789"}
    monkeypatch.setattr(worker.registration, "connection", lambda *_: {"locationId": "loc", "ownerId": "owner"})
    monkeypatch.setattr(worker.registration, "_client", lambda *_: client)

    worker.deliver(row)
    current = rig.Table("prizes").get_item(Key={"gameId": row["gameId"], "id": row["id"]})["Item"]

    assert current["state"] == "confirmed"
    client.customer_rewards.assert_not_called()
    worker.deliver(current)
    assert client.earn_reward.call_count == 1


def test_uncertain_earn_is_never_replayed(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    row = next(r for r in prizes.award_rows(META, PLAYER, PROGRAM, {"completed"}, 1) if r["prize"]["source"] == "kivly")
    rig.Table("prizes").put_item(Item=row)
    client = MagicMock()
    client.customer_rewards.return_value = []
    client.earn_reward.side_effect = worker.registration.KivlyError("KivlyUnavailable")
    client.get_customer.return_value = {"id": "customer", "is_active": True, "phone": "+34123456789"}
    monkeypatch.setattr(worker.registration, "connection", lambda *_: {"locationId": "loc", "ownerId": "owner"})
    monkeypatch.setattr(worker.registration, "_client", lambda *_: client)
    worker.deliver(row)
    current = rig.Table("prizes").get_item(Key={"gameId": "ABC123", "id": row["id"]})["Item"]
    assert current["state"] == "reconciliation_required" and "work" not in current
    worker.deliver(current)
    assert client.earn_reward.call_count == 1


def test_interrupted_send_is_not_repeated(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    row = next(r for r in prizes.award_rows(META, PLAYER, PROGRAM, {"completed"}, 1) if r["prize"]["source"] == "kivly")
    row["state"] = "sending"
    rig.Table("prizes").put_item(Item=row)
    worker.deliver(row)
    assert rig.Table("prizes").get_item(Key={"gameId": "ABC123", "id": row["id"]})["Item"]["state"] == "reconciliation_required"


def test_grant_task_retry_is_idempotent(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    task = prizes.job(META, "raffle", [{"playerId": 1}])
    prizes.task_table(rig).put_item(Item=task)
    worker.grant(task)
    worker.grant(task)
    assert len([r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]) == 1


def test_v3_grant_deserialized_from_dynamodb_allocates_once(rig, monkeypatch):
    game = meta(rig)
    game["rewardProgram"] = prizes.upgrade_program(PROGRAM)
    rig.Table("games").put_item(Item=json.loads(json.dumps(game), parse_int=Decimal))
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    task = next(r for r in prizes.records(rig, "ABC123") if r.get("kind") == "grant")
    task = json.loads(json.dumps(task, default=int), parse_int=Decimal)
    assert isinstance(task["program"]["rules"][0]["groups"][0]["allocations"][0]["quantity"], Decimal)
    worker = delivery_module(monkeypatch, rig)
    worker.grant(task)
    worker.grant(task)
    awards = [r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]
    assert len(awards) == 2
    assert sum(r["state"] == "available" for r in awards) == 1
    assert sum(r["state"] == "queued" for r in awards) == 1
    assert meta(rig)["rewardStock"]["pizza"]["remaining"] == 999


@pytest.mark.parametrize("quantity", [True, "1", 1.5, Decimal("1.5"),
                                     Decimal("NaN"), Decimal("Infinity"), -1, 11])
def test_award_units_rejects_invalid_quantities(quantity):
    with pytest.raises(prizes.PrizeError, match="InvalidStackPrizeQuantity"):
        prizes.award_units(META, PLAYER, {"id": "done", "condition": "completed"},
                           PROGRAM["catalog"][0], quantity)


def test_same_reward_is_not_duplicated_across_rules(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    program = prizes.upgrade_program(PROGRAM)
    program["catalog"][0]["stockTotal"] = 5
    program["rules"] = [
        {"id": "first", "condition": "completed",
         "groups": [{"allocations": [{"prizeId": "pizza", "quantity": 3}]}]},
        {"id": "second", "condition": "completed",
         "groups": [{"allocations": [{"prizeId": "pizza", "quantity": 3}]}]},
    ]
    game = meta(rig)
    game["rewardProgram"] = program
    game["rewardStock"] = {"pizza": {"total": 5, "remaining": 5},
                               "coffee": {"total": 1000, "remaining": 1000}}
    rig.Table("games").put_item(Item=game)
    task = prizes.job(game, "completed", [{"playerId": 1, "rank": 1}])
    task["program"] = program
    prizes.task_table(rig).put_item(Item=task)

    worker.grant(task)
    worker.grant(task)

    awards = [r for r in prizes.records(rig, "ABC123") if r.get("id", "").startswith("award_")]
    assert len(awards) == 3
    assert all(r["prize"]["id"] == "pizza" for r in awards)
    assert meta(rig)["rewardStock"]["pizza"] == {"total": 5, "remaining": 2}
    ledgers = [r for r in prizes.records(rig, "ABC123") if r.get("kind") == "allocation"]
    assert len(ledgers) == 2
    assert sorted(sum(p["quantity"] for p in row["awarded"]) for row in ledgers) == [3, 3]


def test_random_one_chooses_only_a_prize_with_stock_and_persists_result(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    program = prizes.upgrade_program(PROGRAM)
    program["rules"] = [{
        "id": "choice", "condition": "completed",
        "groups": [{"allocations": [{"prizeId": "pizza", "quantity": 4}]},
                   {"allocations": [{"prizeId": "coffee", "quantity": 4}]}],
    }]
    game = meta(rig)
    game["rewardProgram"] = program
    game["rewardStock"] = {"pizza": {"total": 5, "remaining": 0},
                               "coffee": {"total": 2, "remaining": 2}}
    rig.Table("games").put_item(Item=game)
    task = prizes.job(game, "completed", [{"playerId": 1, "rank": 1}])
    task["program"] = program
    prizes.task_table(rig).put_item(Item=task)
    choices = []
    monkeypatch.setattr(prizes.secrets, "choice", lambda options: choices.append(options) or options[0])

    worker.grant(task)
    worker.grant(task)

    awards = [r for r in prizes.records(rig, "ABC123") if r.get("id", "").startswith("award_")]
    assert len(awards) == 2
    assert all(r["prize"]["id"] == "coffee" for r in awards)
    assert meta(rig)["rewardStock"]["coffee"]["remaining"] == 0
    assert len([r for r in prizes.records(rig, "ABC123") if r.get("kind") == "allocation"]) == 1
    assert len(choices) == 0


def test_maximum_and_rule_fits_one_dynamodb_transaction(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    catalog = [{"id": f"prize-{i}", "source": "stand", "name": f"Prize {i}", "stockTotal": 10}
               for i in range(8)]
    program = {"version": 3, "storefrontUrl": "", "catalog": catalog, "rules": [{
        "id": "max", "condition": "completed",
        "groups": [{"allocations": [{"prizeId": p["id"], "quantity": 10} for p in catalog]}],
    }]}
    program["rules"][0]["groups"] *= 8
    game = meta(rig)
    game["rewardProgram"] = program
    game["rewardStock"] = {
        p["id"]: {"total": 10, "remaining": 10} for p in catalog
    }
    rig.Table("games").put_item(Item=game)
    task = prizes.job(game, "completed", [{"playerId": 1, "rank": 1}])
    task["program"] = program
    prizes.task_table(rig).put_item(Item=task)

    worker.grant(task)

    assert len([r for r in prizes.records(rig, "ABC123") if r.get("id", "").startswith("award_")]) == 80
    assert len(rig.last_transaction) == 83
    assert len(rig.last_transaction) <= 100


def test_migration_counts_existing_awards_and_old_jobs_do_not_duplicate_them(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    program = prizes.upgrade_program(PROGRAM)
    old_awards = prizes.award_rows(META, PLAYER, PROGRAM, {"completed", "top_finish"}, rank=1)
    for award in old_awards:
        for item in prizes.reward_data.split_reward(award)[0]:
            rig.Table("prizes").put_item(Item=item)
    game = meta(rig)
    game["rewardStock"] = prizes.initial_stock(program, old_awards)
    rig.Table("games").put_item(Item=game)
    task = prizes.job(game, "finish", [{"playerId": 1, "rank": 1}])
    task["program"] = program
    prizes.task_table(rig).put_item(Item=task)

    worker.grant(task)

    awards = [r for r in prizes.records(rig, "ABC123") if r.get("id", "").startswith("award_")]
    assert len(awards) == len(old_awards) == 4
    assert meta(rig)["rewardStock"]["pizza"]["remaining"] == 998
    assert meta(rig)["rewardStock"]["coffee"]["remaining"] == 998
    assert len([r for r in prizes.records(rig, "ABC123") if r.get("kind") == "allocation"]) == 2


def test_unconfirmed_earn_response_requires_reconciliation_and_is_not_replayed(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    row = next(r for r in prizes.award_rows(META, PLAYER, PROGRAM, {"completed"}, 1)
               if r["prize"]["source"] == "kivly")
    rig.Table("prizes").put_item(Item=row)
    client = MagicMock()
    client.customer_rewards.return_value = []
    client.earn_reward.return_value = {"success": False}
    client.get_customer.return_value = {"id": "customer", "is_active": True, "phone": "+34123456789"}
    monkeypatch.setattr(worker.registration, "connection", lambda *_: {"locationId": "loc", "ownerId": "owner"})
    monkeypatch.setattr(worker.registration, "_client", lambda *_: client)
    event = {"Records": [{"messageId": "message",
                          "body": json.dumps({"gameId": row["gameId"], "id": row["id"]})}]}

    assert worker.lambda_handler(event, None) == {"batchItemFailures": []}

    current = rig.Table("prizes").get_item(Key={"gameId": row["gameId"], "id": row["id"]})["Item"]
    assert current["state"] == "reconciliation_required"
    assert current["lastErrorStage"] == "earn"
    assert current["lastError"] == "KivlyEarnNotConfirmed"
    assert client.earn_reward.call_count == 1
    worker.deliver(current)
    assert client.earn_reward.call_count == 1


def test_read_only_delivery_mode_keeps_award_queued_without_kivly_requests(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    monkeypatch.setenv("KIVLY_EXTERNAL_WRITES_ENABLED", "false")
    row = next(r for r in prizes.award_rows(META, PLAYER, PROGRAM, {"completed"}, 1)
               if r["prize"]["source"] == "kivly")
    rig.Table("prizes").put_item(Item=row)
    client = MagicMock()
    client.customer_rewards.return_value = []
    client.get_customer.return_value = {"id": "customer", "is_active": True, "phone": "+34123456789"}
    monkeypatch.setattr(worker.registration, "connection", lambda *_: {"locationId": "loc", "ownerId": "owner"})
    monkeypatch.setattr(worker.registration, "_client", lambda *_: client)

    worker.deliver(row)

    current = rig.Table("prizes").get_item(Key={"gameId": row["gameId"], "id": row["id"]})["Item"]
    assert current["state"] == "queued" and current["work"] == "pending"
    assert current["dueAt"] > 0
    client.customer_rewards.assert_not_called()
    client.earn_reward.assert_not_called()


def test_wallet_uses_verified_membership_without_earning_a_reward(rig, monkeypatch):
    monkeypatch.setattr(prizes.registration, "connection", lambda *_: {"locationId": "loc"})
    result = prizes.public_awards(rig, META, PLAYER, lambda _: "unused")
    assert result["awards"] == []
    assert result["walletUrl"] == "https://example.kivly.store/add-to-wallet?customer_id=customer&location_id=loc"
    wrong = {**PLAYER, "kivly": {"membership": {"locationId": "other", "customerId": "customer"}}}
    assert prizes.wallet_link(rig, META, wrong) is None


@pytest.mark.parametrize("shared,expected", [
    ({}, "https://example.kivly.store"),
    ({"storefrontUrl": "https://shared.kivly.store"}, "https://shared.kivly.store"),
    ({"storefrontUrl": ""}, ""),
])
def test_wallet_and_program_reads_share_account_storefront_without_promoting_old_urls(rig, monkeypatch, shared, expected):
    from stand_common import reward_api as stack_prize_api
    conn = {"locationId": "loc", "clubSettings": shared}
    monkeypatch.setattr(prizes.registration, "connection", lambda *_: conn)
    original = deepcopy(META)
    for game in (META, {**META, "rewardProgram": {**PROGRAM, "storefrontUrl": "https://other.kivly.store"}}):
        response = stack_prize_api.response(rig, game)
        read = json.loads(response["body"])["program"]
        origin = expected if shared else game["rewardProgram"]["storefrontUrl"]
        assert read["storefrontUrl"] == origin
        wallet = prizes.wallet_link(rig, game, PLAYER)
        assert wallet == (origin + "/add-to-wallet?customer_id=customer&location_id=loc" if origin else None)
    assert META == original
    assert conn["clubSettings"] == shared


def test_promotional_rules_union_groups_deduplicates_and_signs_only_committed_owned_images(monkeypatch):
    s3 = MagicMock()
    s3.generate_presigned_url.side_effect = lambda _, **kw: "signed:" + kw["Params"]["Key"]
    monkeypatch.setattr(prizes.boto3, "client", lambda _: s3)
    monkeypatch.setenv("USER_MEDIA_BUCKET", "media")
    key = "games/owner/ABC123/ranking/aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa.png"
    program = deepcopy(PROGRAM)
    program["catalog"][0]["imageKey"] = key
    program["catalog"][1]["imageUrl"] = "https://cdn.kivly.store/coffee.png"
    program["rules"] = [{"id": "promo", "condition": "top_final", "topX": 5, "groups": [
        {"allocations": [{"prizeId": "pizza", "quantity": 3}]},
        {"allocations": [{"prizeId": "pizza", "quantity": 1}, {"prizeId": "coffee", "quantity": 1}]},
    ]}]
    rules = prizes.promotional_rules({**META, "rewardProgram": program})
    assert rules == [{"condition": "top_final", "topX": 5, "names": ["Pizza", "Coffee"], "prizes": [
        {"id": "pizza", "name": "Pizza", "imageUrl": "signed:" + key},
        {"id": "coffee", "name": "Coffee", "imageUrl": "https://cdn.kivly.store/coffee.png"},
    ]}]
    for unsafe in (key.replace("owner", "someone-else"), key.replace("ABC123", "XYZ789"),
                   "https://evil.test/image.png", "staging/" + key):
        assert prizes.image_url({**program["catalog"][0], "imageKey": unsafe}, META) is None
    assert s3.generate_presigned_url.call_count == 1


def test_score_promotions_include_the_configured_threshold():
    program = deepcopy(PROGRAM)
    program["rules"] = [{
        "id": "score-promo", "condition": "score", "scoreOperator": "between",
        "scoreValue": 10, "scoreMaxValue": 20,
        "groups": [{"allocations": [{"prizeId": "pizza", "quantity": 1}]}],
    }]
    assert prizes.promotional_rules({**META, "rewardProgram": program})[0] == {
        "condition": "score", "scoreOperator": "between", "scoreValue": 10,
        "scoreMaxValue": 20, "names": ["Pizza"],
        "prizes": [{"id": "pizza", "name": "Pizza", "imageUrl": None}],
    }


@pytest.mark.parametrize("old", [LEGACY_PROGRAM, v2_program(), PROGRAM])
def test_owner_and_public_metadata_expose_same_normalized_promotional_rules(rig, monkeypatch, old):
    from tests.test_stack_integration import operator_event
    from stand_common.games.stack.rules import DEFAULT_CONFIG
    saved = {**meta(rig), "rewardProgram": deepcopy(old), "rewardState": "closed",
             "isActive": False, "type": {"STACK": deepcopy(DEFAULT_CONFIG)}}
    rig.Table("games").put_item(Item=saved)
    monkeypatch.setattr(prizes.registration, "connection", lambda *_: {"locationId": "loc",
                        "clubSettings": {"storefrontUrl": "https://shared.kivly.store"}})
    monkeypatch.setattr(resources, "games_table", rig.Table("games"))
    monkeypatch.setattr(resources, "dynamodb", rig)
    owner_result = event_read.get(operator_event({}, gameId="ABC123"))
    assert owner_result["statusCode"] == 200
    owner = json.loads(owner_result["body"])
    assert owner["rewardProgram"]["version"] == 3
    assert owner["rewardProgram"]["storefrontUrl"] == "https://shared.kivly.store"
    assert owner["rewardState"] == "closed" and owner["game"]["isActive"] is False
    monkeypatch.setattr(participants, "get_game", lambda _: saved)
    monkeypatch.setattr(participants, "gp_table", rig.Table("players"))
    monkeypatch.setattr(overview, "_client_appearance", lambda _: {})
    monkeypatch.setattr(participants.kivly_registration, "game_settings", lambda _: {"enabled": False})
    public_result = overview.get_game_info({"queryStringParameters": {"gameId": "ABC123"}})
    assert public_result["statusCode"] == 200
    public = json.loads(public_result["body"])
    assert owner["rewardRules"] == public["rewardRules"]
    assert owner["rewardRules"][0]["prizes"][0] == {"id": "pizza", "name": "Pizza", "imageUrl": None}


def test_close_blocks_participation_but_allows_pending_finish(rig):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    with pytest.raises(prizes.PrizeError, match="StackClosingStarted"):
        prizes.close(rig, meta(rig), [])
    assert meta(rig)["isActive"] is False
    prizes.close(rig, meta(rig), [])
    assert meta(rig)["rewardState"] == "closing" and meta(rig)["isActive"] is False
    finish(rig)
    prizes.close(rig, meta(rig), [])
    assert meta(rig)["rewardState"] == "closed" and meta(rig)["isActive"] is False
    assert len([r for r in prizes.records(rig, "ABC123") if r.get("condition") == "top_final"]) == 1
    prizes.close(rig, meta(rig), [])
    assert len([r for r in prizes.records(rig, "ABC123") if r.get("condition") == "top_final"]) == 1


def test_close_api_supports_stack_without_saved_program(rig, monkeypatch):
    from tests.test_game_players import event, game, response_body
    monkeypatch.setattr(resources, "games_table", rig.Table("games"))
    monkeypatch.setattr(resources, "dynamodb", rig)
    saved = meta(rig)
    saved.pop("rewardProgram")
    rig.Table("games").put_item(Item=saved)
    request = event("POST", "/v2/events/ABC123/close")
    first = game.lambda_handler(request, None)
    assert first["statusCode"] == 202
    assert response_body(first)["status"] == "pending"
    assert meta(rig)["isActive"] is False and meta(rig)["rewardProgram"]["version"] == 3
    cycle = meta(rig)["closeCycle"]
    retry = game.lambda_handler(request, None)
    assert retry["statusCode"] == 202 and response_body(retry)["operationId"] == cycle
    operation = game.lambda_handler(event("GET", f"/v2/events/ABC123/operations/{cycle}"), None)
    assert operation["statusCode"] == 200 and response_body(operation)["status"] == "pending"


def test_finish_without_top_finish_only_queries_live_top(rig, monkeypatch):
    saved = meta(rig)
    saved["rewardProgram"]["rules"] = [r for r in saved["rewardProgram"]["rules"] if r["condition"] != "top_finish"]
    rig.Table("games").put_item(Item=saved)
    prizes.start(rig, saved, player(rig), ATTEMPT)
    players = rig.Table("players")
    query = MagicMock(wraps=players.query)
    monkeypatch.setattr(players, "query", query)
    finish(rig)
    query.assert_called_once()
    assert query.call_args.kwargs["IndexName"] == "leaderboard"
    assert query.call_args.kwargs["Limit"] == 10


def test_generic_stack_deactivation_uses_common_close(rig, monkeypatch):
    from tests.test_stack_integration import operator_event
    monkeypatch.setattr(resources, "games_table", rig.Table("games"))
    monkeypatch.setattr(resources, "dynamodb", rig)
    response = event_update.update(operator_event({"gameId": "ABC123", "isActive": False}))
    assert response["statusCode"] == 202
    assert json.loads(response["body"])["game"]["lifecycleState"] == "closing"
    assert meta(rig)["isActive"] is False


def test_real_sdk_serializes_native_transaction_values_once(rig):
    from tests.test_game_players import _sdk_transaction_payload
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    wire = _sdk_transaction_payload(rig.last_transaction)
    assert wire[0]["Update"]["Key"]["gameId"] == {"S": "ABC123"}
    assert wire[1]["Update"]["ExpressionAttributeValues"][":score"] == {"N": "0"}
    assert wire[2]["Put"]["Item"]["condition"] == {"S": "finish"}
    assert wire[2]["Put"]["Item"]["program"]["M"]["version"] == {"N": "3"}


def test_top_finish_award_survives_a_later_better_score(rig, monkeypatch):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig, 0)
    process_grants(rig, monkeypatch)
    another = deepcopy(PLAYER)
    another["playerId"] = 2
    another["type"]["STACK"] = {"score": 99, "attempt": {
        **ATTEMPT, "status": "finished", "finishedAt": "2026-10-26T12:02:00Z",
    }}
    rig.Table("players").put_item(Item=another)
    assert len([r for r in prizes.records(rig, "ABC123")
                if r.get("condition") == "completed" and r["id"].startswith("award_")]) == 2


def test_final_prizes_are_delivered_by_worker_without_a_player_request(rig, monkeypatch):
    saved = meta(rig)
    saved["rewardProgram"]["rules"] = [saved["rewardProgram"]["rules"][2]]
    rig.Table("games").put_item(Item=saved)
    worker = delivery_module(monkeypatch, rig)
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    with pytest.raises(prizes.PrizeError):
        prizes.close(rig, meta(rig), [])
    worker.finish_close({"gameId": "ABC123", "id": "close"})
    task = next(r for r in prizes.records(rig, "ABC123")
                if r.get("kind") == "grant" and r.get("condition") == "top_final")
    worker.grant(task)
    assert any(r.get("condition") == "top_final" and r.get("work") == "pending" and r["id"].startswith("award_")
               for r in prizes.records(rig, "ABC123"))


def test_finish_after_new_close_revision_rolls_back(rig):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    stale_meta, stale_player = meta(rig), player(rig)
    with pytest.raises(prizes.PrizeError):
        prizes.close(rig, meta(rig), [])
    with pytest.raises(prizes.PrizeError, match="StackPrizeConflict"):
        prizes.finish(rig, stale_meta, stale_player,
                      {**ATTEMPT, "status": "finished", "finishedAt": "2026-10-26T12:01:00Z"}, 1)
    assert "score" not in player(rig)["type"]["STACK"]
    assert finish(rig) == 1


def test_owner_api_rejects_other_owners_and_non_stack_games(rig):
    from stand_common.reward_api import handle
    event = {"requestContext": {"authorizer": {"jwt": {"claims": {"sub": "other"}}}},
             "queryStringParameters": {"gameId": "ABC123"}}
    result = handle(event, "GET", rig, lambda _: True, lambda _: b"")
    assert result["statusCode"] == 403
    event["requestContext"]["authorizer"]["jwt"]["claims"]["sub"] = "owner"
    game = meta(rig)
    game["gameType"] = "T1MER"
    rig.Table("games").put_item(Item=game)
    result = handle(event, "GET", rig, lambda _: True, lambda _: b"")
    assert result["statusCode"] == 400


def test_owner_api_migrates_legacy_program_and_initializes_shared_stock(rig, monkeypatch):
    from stand_common import reward_api as stack_prize_api
    monkeypatch.setattr(stack_prize_api.registration, "connection", lambda *_: None)
    legacy = {"version": 1, "storefrontUrl": "", "catalog": [
        {"id": "pizza", "source": "stand", "name": "Pizza", "limit": None},
    ], "rules": [{"id": "new_done", "condition": "completed", "prizeIds": ["pizza"]}]}
    old_award = prizes.award_rows(META, PLAYER, legacy, {"completed"}, 1)[0]
    rig.Table("prizes").put_item(Item=old_award)
    event = {"requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
             "body": json.dumps({"gameId": "ABC123", "program": legacy})}

    result = stack_prize_api.handle(event, "PUT", rig, lambda _: True, lambda _: b"")

    assert result["statusCode"] == 200, result
    saved = meta(rig)
    assert saved["rewardProgram"]["version"] == 3
    assert saved["rewardProgram"]["rules"][0]["groups"][0]["allocations"][0]["quantity"] == 1
    assert saved["rewardStock"]["pizza"] == {"total": 1000, "remaining": 999}


def test_legacy_adapter_preserves_limits_images_and_rule_conditions():
    legacy = {"prizeCatalog": {"ranking": {"name": "Pizza", "topX": 10, "limit": 3, "imageKey": None}},
              "kivlyReward": {"id": "r1", "name": "Coffee", "locationId": "loc"}}
    program = prizes.legacy_program(legacy)
    assert program["catalog"][0]["limit"] == 3
    assert program["rules"][0]["topX"] == 10
    assert program["rules"][1]["condition"] == "completed"
    assert len(prizes.award_rows(META, PLAYER, program, {"top_finish"}, rank=4)) == 0


def test_managed_score_handler_start_finish_and_retry_preserve_one_set_of_awards(rig, monkeypatch):
    from tests.test_stack_score import stack, DEFAULT_CONFIG, HISTORY
    game = meta(rig)
    game["type"] = {"STACK": deepcopy(DEFAULT_CONFIG)}
    rig.Table("games").put_item(Item=game)
    monkeypatch.setattr(stack.boto3, "resource", lambda _: rig)
    timestamps = iter(["2026-10-26T12:00:00Z", "2026-10-26T12:01:00Z"])
    monkeypatch.setattr(stack, "_iso_now", lambda: next(timestamps))
    payload = {"gameId": "ABC123", "playerId": 1, "attemptId": "real-attempt", "action": "start"}
    started = stack.store_score("ABC123", rig.Table("players"), payload, game)
    assert started["ok"] and started["status"] == "started"
    payload.update(action="finish", placements=HISTORY)
    result = stack.store_score("ABC123", rig.Table("players"), payload, game)
    assert result["ok"] and result["score"] == 1 and result["rank"] == 1
    assert stack.store_score("ABC123", rig.Table("players"), payload, game) == result
    process_grants(rig, monkeypatch)
    assert len([r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]) == 2


def test_worker_defers_pre_earn_failures_with_visible_error_and_recovers(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    row = next(r for r in prizes.award_rows(META, PLAYER, PROGRAM, {"completed"}, 1) if r["prize"]["source"] == "kivly")
    rig.Table("prizes").put_item(Item=row)
    monkeypatch.setattr(worker.registration, "connection", lambda *_: None)
    event = {"Records": [{"messageId": "message", "body": json.dumps({"gameId": row["gameId"], "id": row["id"]})}]}
    assert worker.lambda_handler(event, None) == {"batchItemFailures": []}
    current = rig.Table("prizes").get_item(Key={"gameId": row["gameId"], "id": row["id"]})["Item"]
    assert current["state"] == "queued" and current["work"] == "pending"
    assert current["lastError"] == "KivlyConnectionChanged" and current["dueAt"] > 0
    monkeypatch.setattr(worker.time, "time", lambda: current["dueAt"])
    client = MagicMock()
    client.customer_rewards.side_effect = [[], [{"id": "new", "reward_id": "r1"}]]
    client.earn_reward.return_value = {"success": True}
    client.get_customer.return_value = {"id": "customer", "is_active": True, "phone": "+34123456789"}
    monkeypatch.setattr(worker.registration, "connection", lambda *_: {"locationId": "loc", "ownerId": "owner"})
    monkeypatch.setattr(worker.registration, "_client", lambda *_: client)
    assert worker.lambda_handler(event, None) == {"batchItemFailures": []}
    recovered = rig.Table("prizes").get_item(Key={"gameId": row["gameId"], "id": row["id"]})["Item"]
    assert recovered["state"] == "confirmed" and "lastError" not in recovered
    client.earn_reward.assert_called_once()


@pytest.mark.parametrize("catalog", [None, {}, "invalid"])
def test_owner_api_rejects_malformed_program_without_internal_error(rig, monkeypatch, catalog):
    from stand_common import reward_api as stack_prize_api
    monkeypatch.setattr(stack_prize_api.registration, "connection", lambda *_: None)
    event = {"requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
             "body": json.dumps({"gameId": "ABC123", "program": {**PROGRAM, "catalog": catalog}})}
    result = stack_prize_api.handle(event, "PUT", rig, lambda _: True, lambda _: b"")
    assert result["statusCode"] == 400


def test_closed_paused_game_metadata_and_earned_prizes_remain_accessible(rig, monkeypatch):
    from stand_common.games.stack.rules import DEFAULT_CONFIG
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    process_grants(rig, monkeypatch)
    game = {**meta(rig), "isActive": False, "rewardState": "closed",
            "type": {"STACK": deepcopy(DEFAULT_CONFIG)}}
    monkeypatch.setattr(participants, "dynamo_r", rig)
    monkeypatch.setattr(participants, "gp_table", rig.Table("players"))
    monkeypatch.setattr(participants, "get_game", lambda _: game)
    monkeypatch.setattr(overview, "_client_appearance", lambda _: {})
    monkeypatch.setattr(participants.kivly_registration, "game_settings", lambda _: {"enabled": False})
    monkeypatch.setattr(participants.kivly_registration, "connection", lambda *_: {"locationId": "loc"})
    response = overview.get_game_info({"queryStringParameters": {"gameId": "ABC123"}})
    assert response["statusCode"] == 200
    assert json.loads(response["body"])["rewardState"] == "closed"
    response = player_api._player_response(game, player(rig), "ABC123", 1, "player-token")
    assert response["statusCode"] == 200
    result = json.loads(response["body"])
    assert len(result["rewardSummary"]["awards"]) == 2
    assert result["prizes"] == []


def test_raffle_persists_winners_and_award_jobs_without_duplicates(rig, monkeypatch):
    path = Path(__file__).parents[1] / "src" / "draws_api" / "lambda_function.py"
    spec = importlib.util.spec_from_file_location("stack_raffle_tests", path)
    raffle = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(raffle)
    monkeypatch.setattr(raffle, "dynamo_r", rig)
    monkeypatch.setattr(raffle, "games_table", rig.Table("games"))
    excluded = deepcopy(PLAYER)
    excluded["playerId"] = 2
    excluded["type"]["STACK"]["attempt"] = {**ATTEMPT, "status": "excluded"}
    rig.Table("players").put_item(Item=excluded)
    event = {"requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
             "body": json.dumps({"gameId": "ABC123", "numberOfWinners": 5})}
    assert raffle.draw(event)["statusCode"] == 200
    assert meta(rig)["raffleWinners"][0]["playerId"] == 1
    assert len(meta(rig)["raffleWinners"]) == 1
    assert raffle.draw(event)["statusCode"] == 200
    tasks = [r for r in prizes.records(rig, "ABC123") if r.get("kind") == "grant"]
    assert len(tasks) == 1 and tasks[0]["winners"] == [{"playerId": 1, "rank": 1}]
    worker = delivery_module(monkeypatch, rig)
    worker.grant(tasks[0])
    worker.grant(tasks[0])
    assert len([r for r in prizes.records(rig, "ABC123") if r["id"].startswith("award_")]) == 1
