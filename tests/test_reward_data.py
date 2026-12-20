from decimal import Decimal
from unittest.mock import Mock

import pytest

from stand_common import reward_data, rewards as prizes
from tests.test_stack_prize_rules import delivery_module, rig  # noqa: F401


def test_player_lookup_paginates_only_own_keys_and_retries_unprocessed(rig, monkeypatch):
    source = prizes.table(rig)
    for index in range(103):
        award = {"gameId": "ABC123", "id": f"award_{index}", "playerId": 1 if index < 102 else 10}
        for item in reward_data.split_reward(award)[0]:
            source.put_item(Item=item)
    query, batch = source.query, rig.batch_get_item
    calls = []

    def page(**kwargs):
        assert kwargs["ConsistentRead"]
        result = query(**kwargs, Limit=50)
        assert all(row["id"].startswith(reward_data.player_prefix(1)) for row in result["Items"])
        return result

    def get(RequestItems):
        calls.append(len(RequestItems["prizes"]["Keys"]))
        if len(calls) == 1:
            return {"UnprocessedKeys": RequestItems}
        return batch(RequestItems)

    monkeypatch.setattr(source, "query", page)
    monkeypatch.setattr(rig, "batch_get_item", get)
    assert len(prizes.player_records(rig, "ABC123", 1)) == 102
    assert calls == [100, 100, 2]
    monkeypatch.setattr(rig, "batch_get_item", lambda RequestItems: {"UnprocessedKeys": RequestItems})
    monkeypatch.setattr(prizes.time, "sleep", lambda _: None)
    with pytest.raises(prizes.PrizeError, match="RewardLookupUnavailable"):
        prizes.player_records(rig, "ABC123", 1)


def test_legacy_grant_visible_only_to_pending_winner(rig):
    old = {"gameId": "ABC123", "id": "job_legacy", "kind": "grant", "work": "pending",
           "dueAt": Decimal(4), "leaseUntil": Decimal(9), "winners": [{"playerId": Decimal(1)}]}
    awards, tasks = reward_data.split_reward(old)
    for item in awards:
        prizes.table(rig).put_item(Item=item)
    task, = tasks
    assert task["dueAt"] == 9 and old["dueAt"] == 4
    prizes.task_table(rig).put_item(Item=task)
    assert not prizes.player_records(rig, "ABC123", 10, include_grants=True)
    assert prizes.player_records(rig, "ABC123", 1, include_grants=True) == [{"id": "job_legacy", "kind": "grant"}]
    prizes.task_checkpoint(rig, task, changes={"state": "confirmed"})
    assert not prizes.player_records(rig, "ABC123", 1, include_grants=True)


def test_task_lease_excludes_duplicates_and_stale_dispatch(rig, monkeypatch):
    worker = delivery_module(monkeypatch, rig)
    key = {"gameId": "ABC123", "id": "job_test"}
    row = {**key, "kind": "grant", "work": "grant", "dueAt": 0}
    source = prizes.task_table(rig)
    source.put_item(Item=row)
    first = worker._claim(source, key, row)
    assert first and not worker._claim(source, key, row)
    monkeypatch.setattr(worker.time, "time", lambda: first["leaseUntil"])
    next_owner = worker._claim(source, key, source.get_item(Key=key)["Item"])
    assert next_owner["attempts"] == 2
    with pytest.raises(worker.ClientError):
        prizes.task_checkpoint(rig, first)
    prizes.task_checkpoint(rig, next_owner)
    enqueue = Mock()
    monkeypatch.setattr(prizes, "enqueue", enqueue)
    monkeypatch.setattr(source, "query", lambda **_: {"Items": [key]})
    worker.dispatch()
    enqueue.assert_not_called()
