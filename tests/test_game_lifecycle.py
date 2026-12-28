"""Common close/reactivate/archive contract, including durable prize recovery."""
from copy import deepcopy
from unittest.mock import patch

import pytest

from stand_common import game_lifecycle as lifecycle, rewards as prizes
from tests.test_stack_prize_rules import (
    rig, meta, player, finish, ATTEMPT, PLAYER, process_grants,
)
from tests.test_game_players import game, event, response_body

from operator_api import event_read, event_update, events, resources, roster
from participant_api import participants, player_api, reward_api


def task(dynamo):
    return next(row for row in prizes.records(dynamo, "ABC123") if row.get("kind") == "lifecycle"
                and row.get("work") == "lifecycle")


def awards(dynamo):
    return [row for row in prizes.records(dynamo, "ABC123") if row["id"].startswith("award_")]


@pytest.mark.parametrize("game_type", [
    "EMPAREJA2", "T1MER", "RULETA", "LETRAS", "IMPOSTOR",
])
def test_common_lifecycle_preserves_players_and_never_draws_raffles(rig, game_type):
    saved = meta(rig)
    saved["gameType"] = game_type
    saved.pop("rewardProgram")
    rig.Table("games").put_item(Item=saved)
    original = player(rig)
    closing = lifecycle.change_active(rig, saved, False)
    assert closing["isActive"] is False and closing["lifecycleState"] == "closing"
    first_task = task(rig)
    lifecycle.change_active(rig, closing, False)
    assert len(prizes.records(rig, "ABC123")) == 1
    with pytest.raises(prizes.PrizeError, match="GameClosing"):
        lifecycle.change_active(rig, closing, True)
    lifecycle.finish(rig, first_task)
    assert meta(rig)["lifecycleState"] == "inactive"
    lifecycle.change_active(rig, meta(rig), False)
    assert len(prizes.records(rig, "ABC123")) == 1
    lifecycle.change_active(rig, meta(rig), True)
    assert meta(rig)["isActive"] is True
    assert player(rig) == original
    assert awards(rig) == []
    assert not meta(rig).get("raffleWinners")


def test_stack_waits_for_attempts_and_allocation_before_reactivation(rig, monkeypatch):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    lifecycle.change_active(rig, meta(rig), False)
    closing_task = task(rig)
    lifecycle.finish(rig, closing_task)
    assert meta(rig)["rewardState"] == "closing"
    with pytest.raises(prizes.PrizeError, match="StackClosing"):
        prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    finish(rig)
    lifecycle.finish(rig, closing_task)
    assert meta(rig)["rewardState"] == "closed"
    assert meta(rig)["lifecycleState"] == "closing"
    with pytest.raises(prizes.PrizeError, match="GameClosing"):
        lifecycle.change_active(rig, meta(rig), True)
    process_grants(rig, monkeypatch)
    lifecycle.finish(rig, closing_task)
    assert meta(rig)["lifecycleState"] == "inactive"
    snapshot, stock = player(rig), deepcopy(meta(rig)["rewardStock"])
    lifecycle.change_active(rig, meta(rig), True)
    assert meta(rig)["rewardState"] == "open"
    assert player(rig) == snapshot and meta(rig)["rewardStock"] == stock
    with pytest.raises(prizes.PrizeError):
        prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    previous = {row["id"] for row in awards(rig)}
    new = deepcopy(PLAYER)
    new["playerId"] = 2
    rig.Table("players").put_item(Item=new)
    prizes.start(rig, meta(rig), new, {**ATTEMPT, "attemptId": "a2"})
    started = rig.Table("players").get_item(Key={"gameId": "ABC123", "playerId": 2})["Item"]
    prizes.finish(rig, meta(rig), started, {
        **started["type"]["STACK"]["attempt"], "status": "finished",
        "finishedAt": "2026-10-26T12:03:00Z",
    }, 99)
    lifecycle.change_active(rig, meta(rig), False)
    second_task = task(rig)
    assert second_task["id"] != closing_task["id"]
    lifecycle.finish(rig, closing_task)
    assert meta(rig)["lifecycleState"] == "closing"
    lifecycle.finish(rig, second_task)
    process_grants(rig, monkeypatch)
    lifecycle.finish(rig, second_task)
    assert meta(rig)["lifecycleState"] == "inactive"
    assert previous.issubset({row["id"] for row in awards(rig)})
    assert len({(row["playerId"], row["prize"]["id"]) for row in awards(rig)}) == len(awards(rig))
    assert any(row["playerId"] == 2 for row in awards(rig))


def test_archive_is_conditional_and_retains_awards_and_history(rig):
    with pytest.raises(prizes.PrizeError, match="GameMustBeInactive"):
        lifecycle.archive(rig, meta(rig))
    lifecycle.change_active(rig, meta(rig), False)
    saved = meta(rig)
    saved.update(gameType="T1MER")
    rig.Table("games").put_item(Item=saved)
    lifecycle.finish(rig, task(rig))
    with pytest.raises(prizes.PrizeError, match="GameMustBeInactive"):
        lifecycle.archive(rig, {**meta(rig), "isActive": True})
    original = player(rig)
    lifecycle.archive(rig, meta(rig))
    assert meta(rig)["archivedAt"]
    assert player(rig) == original
    with pytest.raises(prizes.PrizeError, match="GameArchived"):
        lifecycle.change_active(rig, meta(rig), True)


def test_archiving_during_close_stops_started_attempts_and_prize_calculation(rig):
    prizes.start(rig, meta(rig), player(rig), ATTEMPT)
    lifecycle.change_active(rig, meta(rig), False)
    closing_task = task(rig)

    lifecycle.archive(rig, meta(rig))
    archived = meta(rig)

    assert archived["archivedAt"]
    assert archived["isActive"] is False
    assert archived["lifecycleState"] == "inactive"
    assert archived["rewardState"] == "closed"
    assert player(rig)["type"]["STACK"]["attempt"]["status"] == "started"
    lifecycle.finish(rig, closing_task)
    assert not awards(rig)
    assert not any(row.get("kind") == "lifecycle" and row.get("work") == "lifecycle"
                   for row in prizes.records(rig, "ABC123"))


def test_native_ranking_keeps_previous_winners_and_consumed_stock(rig):
    saved = meta(rig)
    saved.update(gameType="T1MER", prizeCatalog={"ranking": {"name": "Medal", "topX": 1, "limit": 2}})
    rig.Table("games").put_item(Item=saved)
    first = player(rig)
    first["type"] = {"T1MER": {"score": 50, "timer": 10}}
    rig.Table("players").put_item(Item=first)
    lifecycle.change_active(rig, meta(rig), False)
    lifecycle.finish(rig, task(rig))
    old_award = awards(rig)[0]
    lifecycle.change_active(rig, meta(rig), True)
    better = {**deepcopy(first), "playerId": 2, "type": {"T1MER": {"score": 10, "timer": 10}}}
    rig.Table("players").put_item(Item=better)
    lifecycle.change_active(rig, meta(rig), False)
    lifecycle.finish(rig, task(rig))
    assert {row["playerId"] for row in awards(rig)} == {1, 2}
    assert old_award in awards(rig)
    lifecycle.change_active(rig, meta(rig), True)
    rig.Table("players").put_item(Item={**deepcopy(better), "playerId": 3,
                                      "type": {"T1MER": {"score": 0, "timer": 10}}})
    lifecycle.change_active(rig, meta(rig), False)
    lifecycle.finish(rig, task(rig))
    assert len(awards(rig)) == 2
    lifecycle.archive(rig, meta(rig))
    prizes.redeem(rig, "ABC123", 1, old_award["id"])
    with pytest.raises(prizes.PrizeError, match="AlreadyDelivered"):
        prizes.redeem(rig, "ABC123", 1, old_award["id"])


def test_native_validation_and_manual_raffle_preserve_collected_prizes(rig):
    saved = meta(rig)
    saved.update(gameType="EMPAREJA2", prizeCatalog={
        "validation": {"name": "Pair", "limit": 1}, "raffle": {"name": "Draw", "limit": 1},
    }, raffleWinners=[{"playerId": 1, "wonAt": "2026-01-01T00:00:00Z"}])
    rig.Table("games").put_item(Item=saved)
    first = player(rig)
    first.update(validated=True, validatedAt="2026-01-01T00:00:00Z",
                 type={"EMPAREJA2": {"validationPrizeDelivered": True}})
    rig.Table("players").put_item(Item=first)
    lifecycle.change_active(rig, meta(rig), False)
    lifecycle.finish(rig, task(rig))
    states = {row["condition"]: row["state"] for row in awards(rig)}
    assert states == {"validation": "delivered", "raffle": "available"}


@pytest.mark.parametrize("game_type", [
    "EMPAREJA2", "T1MER", "STACK", "RULETA", "LETRAS",
    "IMPOSTOR",
])
@pytest.mark.parametrize("channel", ["play", "email", "instagram"])
def test_native_confirmed_award_is_durable_and_obeys_configured_limit(rig, monkeypatch, game_type, channel):
    from unittest.mock import MagicMock

    saved = meta(rig)
    notification = {"play": channel == "play", "email": channel == "email"}
    if channel == "instagram":
        notification["instagram"] = True
    saved.update(gameType=game_type, prizeNotification=notification, prizeCatalog={
        "validation": {"name": "Pair", "limit": 1},
    })
    participant = player(rig)
    participant["type"] = {game_type: {}}
    table = MagicMock()
    table.get_item.return_value = {}
    transaction = MagicMock()
    queued = MagicMock(return_value=True)
    monkeypatch.setattr(lifecycle.prizes, "table", lambda _dynamo: table)
    monkeypatch.setattr(lifecycle.prizes, "player_records", lambda *_: [])
    monkeypatch.setattr(lifecycle.prizes, "award_records", lambda *_: [])
    monkeypatch.setattr(lifecycle.prizes, "transact", transaction)
    monkeypatch.setattr(lifecycle.prizes, "enqueue", queued)

    award = lifecycle.issue_native_award(object(), saved, participant, "validation")

    assert award["deliveryChannels"] == notification
    if channel == "instagram":
        assert award["state"] == "instagram_required"
        assert award["instagramDelivery"]["state"] == "available"
    else:
        assert award["state"] == "available"
    if channel == "email":
        assert award["emailState"] == "pending"
        assert award["work"] == "pending"
        assert award["dueAt"] == 0
    transaction.assert_called_once()
    update = transaction.call_args.args[1][0]["Update"]
    assert "nativePrizeClaim_" in update["ExpressionAttributeNames"]["#claim"]
    assert "#claim < :limit" in update["ConditionExpression"]
    if channel == "email":
        queued.assert_called_once_with(award)
    else:
        queued.assert_not_called()

    monkeypatch.setattr(lifecycle.prizes, "award_records", lambda _dynamo, _game_id: [
        {"prize": award["prize"]},
    ])
    transaction.reset_mock()
    assert lifecycle.issue_native_award(object(), saved, {
        **participant, "playerId": 2,
    }, "validation") is None
    transaction.assert_not_called()


def test_owner_api_requires_inactive_before_archive_and_checks_owner(rig):
    with patch.object(resources, "games_table", rig.Table("games")), patch.object(resources, "dynamodb", rig):
        assert events.delete(event("DELETE", "/v2/events", {"gameId": "ABC123"}))["statusCode"] == 409
        assert events.delete(event("DELETE", "/v2/events", {"gameId": "ABC123"}, owner="other"))["statusCode"] == 404
        response = event_update.update(event("PUT", "/v2/events", {"gameId": "ABC123", "isActive": False}))
        assert response["statusCode"] == 202
        assert response_body(response)["game"]["lifecycleState"] == "closing"


def test_stale_reactivation_and_archive_cannot_overwrite_a_new_close(rig):
    saved = meta(rig)
    saved.update(isActive=False, lifecycleState="inactive")
    rig.Table("games").put_item(Item=saved)
    stale = meta(rig)
    lifecycle.change_active(rig, stale, True)
    with pytest.raises(prizes.PrizeError, match="StackPrizeConflict"):
        lifecycle.archive(rig, stale)
    assert meta(rig)["isActive"] is True


def test_archived_events_are_excluded_from_all_owner_list_pages():
    from unittest.mock import MagicMock
    table = MagicMock()
    table.query.side_effect = [
        {"Items": [{"gameId": "A", "archivedAt": "2026-01-01"}], "LastEvaluatedKey": {"gameId": "A"}},
        {"Items": [{"gameId": "B", "gameName": "Visible", "gameType": "T1MER"}]},
    ]
    with patch.object(resources, "games_table", table):
        response = event_read.get(event("GET", "/v2/events"))
        response = event_read.get(event("GET", "/v2/events", query={"cursor": response_body(response)["nextCursor"]}))
    assert response_body(response)["count"] == 1
    assert [row["gameId"] for row in response_body(response)["items"]] == ["B"]


def test_legacy_inactive_event_can_be_archived_immediately(rig):
    saved = meta(rig)
    saved.update(gameType="T1MER", isActive=False)
    rig.Table("games").put_item(Item=saved)

    lifecycle.archive(rig, meta(rig))
    assert meta(rig)["archivedAt"]
    assert meta(rig)["lifecycleState"] == "inactive"
    assert not awards(rig)


@pytest.mark.parametrize("old_state,expected", [("confirmed", "confirmed"), ("pending", "reconciliation_required"), (None, "queued")])
def test_legacy_kivly_rewards_never_replay_confirmed_or_uncertain_writes(rig, monkeypatch, old_state, expected):
    monkeypatch.setenv("KIVLY_REGISTRATION_TABLE", "registrations")
    saved = meta(rig)
    saved.pop("rewardProgram")
    saved["kivlyReward"] = {"id": "r1", "name": "Coffee", "locationId": "loc"}
    rig.Table("games").put_item(Item=saved)
    first = player(rig)
    first["type"]["STACK"] = {"score": 3, "attempt": {
        **ATTEMPT, "status": "finished", "finishedAt": "2026-01-01T00:00:00Z",
    }}
    rig.Table("players").put_item(Item=first)
    if old_state:
        rig.Table("registrations").put_item(Item={
            "id": "reward:ABC123:1", "state": old_state, "rewardId": "r1",
            "locationId": "loc", "customerId": "customer", "name": "Coffee",
        })
    lifecycle.change_active(rig, meta(rig), False)
    lifecycle.finish(rig, task(rig))
    process_grants(rig, monkeypatch)
    assert len(awards(rig)) == 1
    assert awards(rig)[0]["state"] == expected
    assert (awards(rig)[0].get("work") == "pending") == (old_state is None)
    assert rig.Table("registrations").get_item(Key={"id": "reward:ABC123:1"})["Item"]


def test_native_awards_remain_readable_and_redeemable_after_archive(rig, monkeypatch):
    import json
    from tests.test_public_web import SECRET, _redeem_event
    from stand_common.utils import issue_prize_token
    saved = meta(rig)
    saved.update(gameType="T1MER", prizeCatalog={"ranking": {"name": "Medal", "topX": 1, "limit": 1}})
    rig.Table("games").put_item(Item=saved)
    first = player(rig)
    first["type"] = {"T1MER": {"score": 2, "timer": 10}}
    rig.Table("players").put_item(Item=first)
    lifecycle.change_active(rig, meta(rig), False)
    lifecycle.finish(rig, task(rig))
    lifecycle.archive(rig, meta(rig))
    monkeypatch.setattr(participants, "dynamo_r", rig)
    monkeypatch.setattr(participants, "gp_table", rig.Table("players"))
    monkeypatch.setattr(participants, "get_game", lambda _: meta(rig))
    monkeypatch.setattr(participants, "get_player", lambda *_: player(rig))
    result = player_api._player_response(meta(rig), player(rig), "ABC123", 1, "session")
    assert result["statusCode"] == 200
    assert json.loads(result["body"])["nativePrizes"][0]["name"] == "Medal"
    token = issue_prize_token("ABC123", 1, "a", SECRET, award_id=awards(rig)[0]["id"])
    result = reward_api.redeem(_redeem_event(token))
    assert result["statusCode"] == 200
    assert json.loads(result["body"])["delivered"] is True
    assert reward_api.redeem(_redeem_event(token))["statusCode"] == 409


def test_native_close_cannot_overwrite_reactivation_after_a_concurrent_worker_finishes(rig, monkeypatch):
    saved = meta(rig)
    saved["gameType"] = "T1MER"
    rig.Table("games").put_item(Item=saved)
    lifecycle.change_active(rig, meta(rig), False)
    closing_task = task(rig)

    def concurrent_finish_and_reactivate(*_):
        updated = meta(rig)
        updated.update(isActive=True, lifecycleState="active",
                       rewardRevision=updated["rewardRevision"] + 2)
        rig.Table("games").put_item(Item=updated)

    monkeypatch.setattr(lifecycle, "settle_native", concurrent_finish_and_reactivate)
    with pytest.raises(prizes.PrizeError, match="StackPrizeConflict"):
        lifecycle.finish(rig, closing_task)
    assert meta(rig)["isActive"] is True and meta(rig)["lifecycleState"] == "active"


def test_stack_close_cannot_finalize_a_reopened_cycle(rig, monkeypatch):
    lifecycle.change_active(rig, meta(rig), False)
    transact = prizes.transact

    def concurrent_finish_and_reactivate(dynamo, operations):
        transact(dynamo, operations)
        if any(op.get("Put", {}).get("Item", {}).get("closure") for op in operations):
            updated = meta(rig)
            updated.update(isActive=True, lifecycleState="active", rewardState="open",
                           rewardRevision=updated["rewardRevision"] + 2)
            rig.Table("games").put_item(Item=updated)

    monkeypatch.setattr(prizes, "transact", concurrent_finish_and_reactivate)
    prizes.close(rig, meta(rig), [])
    assert meta(rig)["isActive"] is True and meta(rig)["rewardState"] == "open"


def test_closure_jobs_cover_every_finished_player_not_only_top_100(rig):
    for pid in range(1, 202):
        rig.Table("players").put_item(Item={
            **deepcopy(PLAYER), "playerId": pid, "type": {"STACK": {
                "score": pid, "attempt": {**ATTEMPT, "status": "finished",
                                        "finishedAt": "2026-01-01T00:00:00Z"},
            }},
        })
    lifecycle.change_active(rig, meta(rig), False)
    prizes.close(rig, meta(rig), [])
    tasks = [row for row in prizes.records(rig, "ABC123") if row.get("closure")]
    assert sorted(len(row["winners"]) for row in tasks) == [1, 100, 100]
    assert len({winner["playerId"] for row in tasks for winner in row["winners"]}) == 201


@pytest.mark.parametrize("excluded", [[], [1]])
def test_rewards_cannot_close_or_exclude_started_attempts(rig, excluded):
    import json
    from stand_common import reward_api as stack_prize_api
    request = event("POST", "/v2/events/ABC123/rewards", {"gameId": "ABC123", "excludePlayerIds": excluded})
    result = stack_prize_api.handle(request, "POST", rig, lambda _: True, lambda _: b"")
    assert result["statusCode"] == 400
    assert json.loads(result["body"])["error"] == "InvalidAction"
    assert meta(rig)["isActive"]


def test_native_close_uses_the_reward_configuration_snapshotted_when_requested(rig):
    saved = meta(rig)
    saved.update(gameType="EMPAREJA2", prizeCatalog={"validation": {"name": "Original", "limit": 1}})
    rig.Table("games").put_item(Item=saved)
    first = player(rig)
    first.update(validated=True)
    rig.Table("players").put_item(Item=first)
    lifecycle.change_active(rig, meta(rig), False)
    queued = task(rig)
    changed = meta(rig)
    changed["prizeCatalog"]["validation"]["name"] = "Changed"
    rig.Table("games").put_item(Item=changed)
    lifecycle.finish(rig, queued)
    assert awards(rig)[0]["prize"]["name"] == "Original"


def test_legacy_qr_cannot_bypass_native_stock_after_closure(rig, monkeypatch):
    from tests.test_public_web import SECRET, _redeem_event
    from stand_common.utils import issue_prize_token
    saved = meta(rig)
    saved.update(gameType="EMPAREJA2", prizeCatalog={"validation": {"name": "Disabled", "limit": 0}})
    rig.Table("games").put_item(Item=saved)
    first = player(rig)
    first.update(validated=True)
    rig.Table("players").put_item(Item=first)
    lifecycle.change_active(rig, meta(rig), False)
    lifecycle.finish(rig, task(rig))
    monkeypatch.setattr(participants, "dynamo_r", rig)
    monkeypatch.setattr(participants, "gp_table", rig.Table("players"))
    monkeypatch.setattr(participants, "get_game", lambda _: meta(rig))
    monkeypatch.setattr(participants, "get_player", lambda *_: player(rig))
    result = reward_api.redeem(_redeem_event(issue_prize_token("ABC123", 1, "v", SECRET)))
    assert result["statusCode"] == 409
    assert awards(rig) == []


RANKING_PROGRAM = {"version": 3, "storefrontUrl": "", "deliveryChannel": "wallet", "catalog": [
    {"id": "pizza", "source": "stand", "name": "Pizza", "imageKey": None, "limit": None, "stockTotal": 1},
], "rules": [{"id": "top", "condition": "top_finish", "topX": 1,
              "groups": [{"allocations": [{"prizeId": "pizza", "quantity": 1}]}]}]}


def _finished(player_id, score, finished_at):
    return {"gameId": "ABC123", "playerId": player_id, "username": f"P{player_id}", "type": {"STACK": {
        "score": score, "attempt": {"attemptId": f"a{player_id}", "status": "finished", "finishedAt": finished_at}}}}


def _delete_player(rig, player_id):
    with patch.object(resources, "games_table", rig.Table("games")), patch.object(resources, "gp_table", rig.Table("players")), \
            patch.object(resources, "dynamodb", rig), patch.object(roster.client_index, "delete_actions", return_value=[]), \
            patch.object(resources, "GAMES_TABLE", "games"), patch.object(resources, "GAMEPLAYER_TABLE", "players"):
        return game.lambda_handler(event("DELETE", "/v2/events/ABC123/participants", {"playerId": player_id}), None)


def test_removed_ranking_winner_releases_stock_and_next_player_gets_the_prize(rig, monkeypatch):
    from tests.test_stack_prize_rules import delivery_module
    worker = delivery_module(monkeypatch, rig)
    queued = []
    monkeypatch.setattr(prizes, "enqueue", queued.append)
    saved = meta(rig)
    saved.update(rewardProgram=RANKING_PROGRAM, rewardStock={"pizza": {"total": 1, "remaining": 1}},
                 lifecycleState="active")
    rig.Table("runtime").put_item(Item={"gameId": "ABC123", "key": "RUNTIME", "playersCount": 2, "validatedCount": 0})
    rig.Table("games").put_item(Item=saved)
    rig.Table("players").put_item(Item=_finished(1, 10, "2026-10-26T12:01:00Z"))
    rig.Table("players").put_item(Item=_finished(2, 5, "2026-10-26T12:02:00Z"))
    worker.grant(prizes.job(meta(rig), "top_finish", [{"playerId": 1, "rank": 1, "score": 10},
                                                      {"playerId": 2, "rank": 2, "score": 5}]))
    assert [a["playerId"] for a in awards(rig)] == [1]
    assert meta(rig)["rewardStock"]["pizza"]["remaining"] == 0

    response = _delete_player(rig, 1)

    assert response["statusCode"] == 200
    assert response_body(response)["releasedAwards"] == 1
    assert awards(rig) == []
    assert not [r for r in prizes.records(rig, "ABC123") if r.get("kind") == "allocation" and r["playerId"] == 1]
    assert meta(rig)["rewardStock"]["pizza"]["remaining"] == 1
    assert rig.Table("runtime").get_item(Key={"gameId": "ABC123", "key": "RUNTIME"})["Item"]["playersCount"] == 1
    job = next(row for row in queued if row.get("kind") == "grant")
    assert job["winners"] == [{"playerId": 2, "rank": 1, "score": 5}]
    worker.grant(job)
    assert [(a["playerId"], a["state"]) for a in awards(rig)] == [(2, "available")]
    assert meta(rig)["rewardStock"]["pizza"]["remaining"] == 0


def test_removed_player_keeps_redeemed_prizes_and_frees_native_claims(rig):
    saved = meta(rig)
    saved.pop("rewardProgram")
    rig.Table("runtime").put_item(Item={"gameId": "ABC123", "key": "RUNTIME", "playersCount": 1, "validatedCount": 0})
    saved.update(gameType="T1MER", lifecycleState="active", nativePrizeClaim_pair=2,
                 prizeCatalog={"validation": {"name": "Pair", "limit": 2}})
    rig.Table("games").put_item(Item=saved)
    rig.Table("players").put_item(Item={"gameId": "ABC123", "playerId": 1, "type": {"T1MER": {}}})
    base = {"gameId": "ABC123", "playerId": 1, "ownerUserId": "owner", "ruleId": "native_validation",
            "condition": "validation", "prize": {"id": "pair", "name": "Pair", "source": "stand"}}
    prizes.transact(rig, [prizes.put({**base, "id": "award_open", "state": "available"}),
                          prizes.put({**base, "id": "award_done", "state": "delivered"})])

    response = _delete_player(rig, 1)

    assert response["statusCode"] == 200
    assert response_body(response)["releasedAwards"] == 1
    assert [a["id"] for a in awards(rig)] == ["award_done"]
    assert meta(rig)["nativePrizeClaim_pair"] == 1
