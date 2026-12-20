import importlib.util
import io
import json
import struct
import binascii
import sys
import zlib
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
from botocore.exceptions import ClientError

from operator_api import catalog_api, event_prizes, resources


class FakeClientError(ClientError):
    def __init__(self, error_code="TestError"):
        super().__init__({"Error": {"Code": error_code, "Message": error_code}}, "Test")


ROOT = Path(__file__).parent.parent
from stand_common.games.empareja2 import assignment as empareja2

MODULE_PATH = ROOT / "src" / "operator_api" / "lambda_function.py"
spec = importlib.util.spec_from_file_location("game_prize_lambda", MODULE_PATH)
mod = importlib.util.module_from_spec(spec)
assert spec and spec.loader
with patch("boto3.resource"), patch("boto3.client"):
    spec.loader.exec_module(mod)


def _png():
    def chunk(name, contents):
        raw = name + contents
        return (
            struct.pack(">I", len(contents))
            + raw
            + struct.pack(">I", binascii.crc32(raw) & 0xFFFFFFFF)
        )

    ihdr = struct.pack(">IIBBBBB", 1, 1, 8, 6, 0, 0, 0)
    return (
        b"\x89PNG\r\n\x1a\n"
        + chunk(b"IHDR", ihdr)
        + chunk(b"IDAT", zlib.compress(b"\x00\x00\x00\x00\xff"))
        + chunk(b"IEND", b"")
    )


def _event(method, body=None, path="/v2/events/ABC123/prize-catalog", action=None, sub="owner"):
    query = {"action": action} if action else {}
    if method == "PUT" and body and "settings" in body and "prizeCatalog" not in body:
        method, path = "PATCH", "/v2/events/ABC123/configuration"
    return {
        "headers": {"if-match": "0"},
        "httpMethod": method,
        "rawPath": path,
        "queryStringParameters": query,
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": sub}}}},
        "body": json.dumps(body) if body is not None else None,
    }


def _setup(monkeypatch, game_type="EMPAREJA2", owner="owner", game_id="ABC123", catalog=None):
    table = MagicMock()
    item = {
        "gameId": game_id,
        "ownerUserId": owner,
        "gameType": game_type,
        "updatedAt": "2026-10-17T00:00:00Z",
        "type": {"EMPAREJA2": {"numPairs": 3, "maxValidations": 4}} if game_type == "EMPAREJA2" else {},
    }
    if catalog is not None:
        item["prizeCatalog"] = catalog
    table.get_item.return_value = {"Item": item}
    monkeypatch.setattr(resources, "games_table", table)
    monkeypatch.setattr(resources, "catalog_table", MagicMock())
    resources.catalog_table.query.return_value = {"Items": []}
    table.query.return_value = {"Items": []}
    monkeypatch.setattr(resources, "users_table", MagicMock())
    resources.users_table.get_item.return_value = {"Item": {
        "userId": owner, "sharedPrizeCatalog": [],
        "sharedPrizeCatalogRevision": 1, "sharedPrizeCatalogState": "ready",
    }}
    monkeypatch.setattr(resources, "USER_MEDIA_BUCKET", "media")
    monkeypatch.setattr(resources, "prize_s3", MagicMock())
    resources.prize_s3.generate_presigned_url.return_value = "https://signed"
    monkeypatch.setattr(resources, "get_user", lambda _user_id: {"plan": "FREE"})
    return table, item


def test_put_empareja2_saves_pair_count_without_losing_other_settings(monkeypatch):
    table, _ = _setup(monkeypatch)
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123", "settings": {"empareja2": {"numPairs": 2}},
    }), None)

    assert response["statusCode"] == 200
    update = next(
        call.kwargs for call in table.update_item.call_args_list
        if call.kwargs.get("ExpressionAttributeNames", {}).get("#game") == "EMPAREJA2"
    )
    assert update["ExpressionAttributeValues"][":config"] == {"numPairs": 2, "maxValidations": 4}

    persisted = update["ExpressionAttributeValues"][":config"]
    game_meta = {"type": {"EMPAREJA2": {**persisted, "numPairs": Decimal(persisted["numPairs"])}}}
    catalog = [
        {"characterId": index, "characterName": str(index), "pairGroupId": str((index + 1) // 2)}
        for index in range(1, 7)
    ]
    monkeypatch.setattr(empareja2, "_query_empareja2_catalog", lambda _: catalog)
    candidates = []
    def choose(items):
        candidates.extend(items)
        return items[0]
    monkeypatch.setattr(empareja2.random, "choice", choose)
    empareja2.assign_empareja2({"dynamo_r": object(), "gameMeta": game_meta})
    assert {item["pairGroupId"] for item in candidates} == {"1", "2"}
    assert len(candidates) == 4


def test_empareja2_catalog_count_reads_current_data(monkeypatch):
    table = MagicMock()
    table.query.side_effect = [
        {"Items": [{"pairGroupId": "1", "characterId": 1}]},
        {"Items": [{"pairGroupId": "1", "characterId": 1}, {"pairGroupId": "2", "characterId": 2}]},
    ]
    monkeypatch.setattr(resources, "catalog_table", table)
    assert catalog_api.empareja2_catalog_pair_count() == 1
    assert catalog_api.empareja2_catalog_pair_count() == 2
    assert all(call.kwargs["ConsistentRead"] is True for call in table.query.call_args_list)


def test_empareja2_catalog_listing_requires_owner_and_matches_assignment_order(monkeypatch):
    table, _ = _setup(monkeypatch)
    monkeypatch.setenv("CHAR_BUCKET", "characters")
    catalog = MagicMock()
    catalog.query.side_effect = [
        {"Items": [{"characterId": 10, "characterName": "Ten", "pairGroupId": "10"}],
         "LastEvaluatedKey": {"catalogId": "catalog", "pairId": "next"}},
        {"Items": [
            {"characterId": 2, "characterName": "Two", "pairGroupId": "2"},
            {"characterId": 3, "characterName": "Partner", "pairGroupId": "2", "imageKey": "custom/p.png"},
        ]},
    ]
    monkeypatch.setattr(resources, "catalog_table", catalog)
    event = _event("GET", path="/v2/events/ABC123/catalog")
    event["queryStringParameters"] = {"gameId": "ABC123"}
    response = mod.lambda_handler(event, None)
    pairs = json.loads(response["body"])["pairs"]
    assert response["statusCode"] == 200
    assert [pair["id"] for pair in pairs] == ["2", "10"]
    assert [character["name"] for character in pairs[0]["characters"]] == ["Two", "Partner"]
    assert any(call.kwargs["Params"]["Key"] == "custom/p.png"
               for call in resources.prize_s3.generate_presigned_url.call_args_list)
    assert catalog.query.call_count == 2
    table.get_item.return_value["Item"]["ownerUserId"] = "someone-else"
    assert mod.lambda_handler(event, None)["statusCode"] == 404


def test_empareja2_contribution_upload_checks_game_owner(monkeypatch):
    table, _ = _setup(monkeypatch)
    monkeypatch.setattr(resources, "USER_MEDIA_BUCKET", "staging")
    monkeypatch.setenv("CHAR_BUCKET", "characters")
    resources.prize_s3.generate_presigned_post.return_value = {"url": "https://s3", "fields": {"key": "value"}}
    event = _event("POST", {"gameId": "ABC123", "uploadId": "a" * 32, "sizeBytes": 10},
                   path="/v2/events/ABC123/catalog")
    response = mod.lambda_handler(event, None)
    assert response["statusCode"] == 200
    table.get_item.return_value["Item"]["ownerUserId"] = "other"
    assert mod.lambda_handler(event, None)["statusCode"] == 404
    assert resources.prize_s3.generate_presigned_post.call_count == 1


def test_put_catalog_persists_and_synchronizes_empareja2_limit_atomically(monkeypatch):
    table, _ = _setup(monkeypatch)
    key = "games/staged/owner/ABC123/validation/01234567-89ab-cdef-0123-456789abcdef.png"
    data = _png()
    resources.prize_s3.head_object.return_value = {"ContentLength": len(data)}
    resources.prize_s3.get_object.return_value = {"Body": io.BytesIO(data)}

    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Regalo", "limit": 7, "imageKey": key}},
    }), None)
    payload = json.loads(response["body"])
    assert response["statusCode"] == 200
    assert payload["prizeCatalog"]["validation"]["imageUrl"] == "https://signed"
    update = table.update_item.call_args.kwargs
    values = update["ExpressionAttributeValues"]
    committed_key = values[":catalog"]["validation"]["imageKey"]
    assert committed_key.startswith("games/owner/ABC123/validation/")
    assert committed_key != key
    assert payload["prizeCatalog"]["validation"]["imageKey"] == committed_key
    assert values[":maxValidations"] == 7
    assert "prizeCatalog = :catalog" in update["UpdateExpression"]
    assert "#type.#gameType.#maxValidations = :maxValidations" in update["UpdateExpression"]
    assert ":type" not in values
    assert "updatedAt = :updated" in update["UpdateExpression"]
    resources.prize_s3.put_object.assert_called_once_with(
        Bucket="media", Key=committed_key, Body=data, ContentLength=len(data), ContentType="image/png",
    )
    resources.prize_s3.delete_object_tagging.assert_called_once_with(Bucket="media", Key=key)


@pytest.mark.parametrize("bad_bytes", [b"not png", _png()[:-12]])
def test_put_invalid_png_preserves_existing_catalog(monkeypatch, bad_bytes):
    previous = {"validation": {"name": "Old", "limit": 4, "imageKey": None}}
    table, _ = _setup(monkeypatch, catalog=previous)
    key = "games/staged/owner/ABC123/validation/01234567-89ab-cdef-0123-456789abcdef.png"
    resources.prize_s3.head_object.return_value = {"ContentLength": len(bad_bytes)}
    resources.prize_s3.get_object.return_value = {"Body": io.BytesIO(bad_bytes)}
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "New", "limit": 1, "imageKey": key}},
    }), None)
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()
    assert previous["validation"]["name"] == "Old"


def test_put_missing_uploaded_object_returns_explicit_error(monkeypatch):
    table, _ = _setup(monkeypatch)
    key = "games/staged/owner/ABC123/validation/01234567-89ab-cdef-0123-456789abcdef.png"
    resources.prize_s3.head_object.side_effect = FakeClientError("NoSuchKey")
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Gift", "limit": 1, "imageKey": key}},
    }), None)
    assert response["statusCode"] == 400
    assert "not found" in json.loads(response["body"])["error"]
    table.update_item.assert_not_called()


def test_put_rejects_wrong_size_and_foreign_key_before_persistence(monkeypatch):
    table, _ = _setup(monkeypatch)
    foreign_key = "games/someone-else/ABC123/validation/01234567-89ab-cdef-0123-456789abcdef.png"
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Prize", "limit": 0, "imageKey": foreign_key}},
    }), None)
    assert response["statusCode"] == 400
    resources.prize_s3.head_object.assert_not_called()
    table.update_item.assert_not_called()

    own_key = "games/staged/owner/ABC123/validation/01234567-89ab-cdef-0123-456789abcdef.png"
    resources.prize_s3.head_object.return_value = {"ContentLength": 5 * 1024 * 1024 + 1}
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Prize", "limit": 0, "imageKey": own_key}},
    }), None)
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()


def test_catalog_write_failure_keeps_existing_catalog_and_staging_tag(monkeypatch):
    table, _ = _setup(monkeypatch, catalog={
        "validation": {"name": "Existing", "limit": 2, "imageKey": None},
    })
    table.update_item.side_effect = FakeClientError("ConditionalCheckFailedException")
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Replacement", "limit": 1}},
    }), None)
    assert response["statusCode"] == 409
    resources.prize_s3.delete_object_tagging.assert_not_called()


def test_committed_copy_failure_does_not_write_catalog(monkeypatch):
    table, _ = _setup(monkeypatch, catalog={
        "validation": {"name": "Existing", "limit": 2, "imageKey": None},
    })
    key = "games/staged/owner/ABC123/validation/01234567-89ab-cdef-0123-456789abcdef.png"
    data = _png()
    resources.prize_s3.head_object.return_value = {"ContentLength": len(data)}
    resources.prize_s3.get_object.return_value = {"Body": io.BytesIO(data)}
    resources.prize_s3.put_object.side_effect = RuntimeError("S3 unavailable")
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Replacement", "limit": 1, "imageKey": key}},
    }), None)
    assert response["statusCode"] == 500
    table.update_item.assert_not_called()


def test_failed_staging_tag_cleanup_is_reported_after_catalog_commit(monkeypatch):
    table, _ = _setup(monkeypatch)
    key = "games/staged/owner/ABC123/validation/01234567-89ab-cdef-0123-456789abcdef.png"
    data = _png()
    resources.prize_s3.head_object.return_value = {"ContentLength": len(data)}
    resources.prize_s3.get_object.return_value = {"Body": io.BytesIO(data)}
    resources.prize_s3.delete_object_tagging.side_effect = RuntimeError("S3 unavailable")
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Gift", "limit": 1, "imageKey": key}},
    }), None)
    payload = json.loads(response["body"])
    assert response["statusCode"] == 200
    assert payload["warnings"] == ["PrizeImageCleanupPending"]
    assert table.update_item.call_count == 1
    assert resources.prize_s3.delete_object_tagging.call_count == 2


def test_put_rejects_non_owner_and_keeps_existing_catalog(monkeypatch):
    table, _ = _setup(monkeypatch)
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Prize", "limit": None}},
    }, sub="not-owner"), None)
    assert response["statusCode"] == 403
    table.update_item.assert_not_called()


def test_put_can_remove_image_and_explicitly_save_empty_catalog(monkeypatch):
    table, _ = _setup(monkeypatch)
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Gift", "limit": None, "imageKey": None}},
    }), None)
    assert response["statusCode"] == 200
    assert json.loads(response["body"])["prizeCatalog"]["validation"]["imageUrl"] is None
    saved = table.update_item.call_args.kwargs["ExpressionAttributeValues"][":catalog"]
    assert saved["validation"]["imageKey"] is None

    table.reset_mock()
    response = mod.lambda_handler(_event("PUT", {"gameId": "ABC123", "prizeCatalog": {}}), None)
    assert response["statusCode"] == 200
    assert table.update_item.call_args.kwargs["ExpressionAttributeValues"][":catalog"] == {}


def test_null_validation_limit_atomically_removes_only_empareja2_cap(monkeypatch):
    table, item = _setup(monkeypatch)
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Gift", "limit": None}},
    }), None)
    assert response["statusCode"] == 200
    payload = json.loads(response["body"])
    update = table.update_item.call_args.kwargs
    values = update["ExpressionAttributeValues"]
    assert "REMOVE #type.#gameType.#maxValidations" in update["UpdateExpression"]
    assert "prizeCatalog = :catalog" in update["UpdateExpression"]
    assert ":type" not in values
    assert ":maxValidations" not in values
    assert "maxValidations" not in payload["game"]["type"]["EMPAREJA2"]


def test_omitted_image_key_preserves_existing_image_and_null_removes_it(monkeypatch):
    key = "games/owner/ABC123/validation/01234567-89ab-cdef-0123-456789abcdef.png"
    previous = {"validation": {"name": "Gift", "limit": 1, "imageKey": key}}
    table, _ = _setup(monkeypatch, catalog=previous)
    data = _png()
    resources.prize_s3.head_object.return_value = {"ContentLength": len(data)}
    resources.prize_s3.get_object.return_value = {"Body": io.BytesIO(data)}

    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Renamed gift", "limit": 2}},
    }), None)
    assert response["statusCode"] == 200
    persisted = table.update_item.call_args.kwargs["ExpressionAttributeValues"][":catalog"]
    assert persisted["validation"]["imageKey"] == key
    resources.prize_s3.head_object.assert_called_once_with(Bucket="media", Key=key)

    table.reset_mock()
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {
            "name": "Renamed gift", "limit": 2, "imageKey": None,
        }},
    }), None)
    assert response["statusCode"] == 200
    persisted = table.update_item.call_args.kwargs["ExpressionAttributeValues"][":catalog"]
    assert persisted["validation"]["imageKey"] is None


def test_raffle_catalog_obeys_existing_paid_plan_gate(monkeypatch):
    monkeypatch.delenv("STAGE", raising=False)
    table, _ = _setup(monkeypatch, game_type="EMPAREJA2")
    body = {
        "gameId": "ABC123",
        "prizeCatalog": {"raffle": {"name": "Raffle", "limit": None}},
    }
    response = mod.lambda_handler(_event("PUT", body), None)
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()

    active_until = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()
    monkeypatch.setattr(resources, "get_user", lambda _user_id: {"plan": "EVENT_24H", "activeUntil": active_until})
    response = mod.lambda_handler(_event("PUT", body), None)
    assert response["statusCode"] == 200
    assert table.update_item.call_args.kwargs["ExpressionAttributeValues"][":catalog"] == {
        "raffle": {"name": "Raffle", "limit": None, "imageKey": None},
    }


def test_downgraded_plan_can_preserve_existing_raffle_while_editing_validation(monkeypatch):
    existing_raffle = {"name": "Raffle", "limit": 4, "imageKey": None}
    table, _ = _setup(monkeypatch, catalog={
        "validation": {"name": "Old validation", "limit": 2, "imageKey": None},
        "raffle": existing_raffle,
    })
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {
            "validation": {"name": "New validation", "limit": 3},
            "raffle": dict(existing_raffle),
        },
    }), None)
    assert response["statusCode"] == 200
    saved = table.update_item.call_args.kwargs["ExpressionAttributeValues"][":catalog"]
    assert saved["validation"]["name"] == "New validation"
    assert saved["raffle"] == existing_raffle


@pytest.mark.parametrize("raffle_entry", [
    {"name": "Edited raffle", "limit": 4, "imageKey": None},
    {"name": "Raffle", "limit": 5, "imageKey": None},
    {"name": "Raffle", "limit": 4, "imageKey": "games/staged/owner/ABC123/raffle/01234567-89ab-cdef-0123-456789abcdef.png"},
    None,
])
def test_downgraded_plan_cannot_edit_or_drop_existing_raffle(monkeypatch, raffle_entry):
    existing_raffle = {"name": "Raffle", "limit": 4, "imageKey": None}
    table, _ = _setup(monkeypatch, catalog={"raffle": existing_raffle})
    catalog = {"validation": {"name": "New validation", "limit": 3}}
    if raffle_entry is not None:
        catalog["raffle"] = raffle_entry
    response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": catalog,
    }), None)
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()
    resources.prize_s3.put_object.assert_not_called()


def test_authenticated_get_returns_catalog_only_when_explicitly_saved(monkeypatch):
    table, item = _setup(monkeypatch, catalog={
        "validation": {"name": "Gift", "limit": None, "imageKey": None},
    })
    event = _event("GET", path="/v2/events/ABC123", sub="owner")
    event["queryStringParameters"] = {"gameId": "ABC123"}
    response = mod.lambda_handler(event, None)
    payload = json.loads(response["body"])
    assert response["statusCode"] == 200
    assert payload["prizeCatalog"]["validation"]["imageUrl"] is None
    assert "prizeCatalog" not in payload["game"]

    item.pop("prizeCatalog")
    table.get_item.return_value = {"Item": item}
    response = mod.lambda_handler(event, None)
    assert "prizeCatalog" not in json.loads(response["body"])


def test_game_name_get_includes_catalog_at_top_level(monkeypatch):
    table, item = _setup(monkeypatch, catalog={
        "validation": {"name": "Gift", "limit": None, "imageKey": None},
    })
    item.update({"gameName": "Campaign", "playersCount": 2, "validatedCount": 1})
    table.query.return_value = {"Items": [item]}
    event = _event("GET", path="/v2/events/by-name", sub="owner")
    event["queryStringParameters"] = {"gameName": "Campaign"}

    response = mod.lambda_handler(event, None)
    payload = json.loads(response["body"])
    assert response["statusCode"] == 200
    assert payload["prizeCatalog"]["validation"]["imageUrl"] is None
    assert "prizeCatalog" not in payload["game"]


def test_catalog_is_persisted_and_available_to_a_later_get(monkeypatch):
    table, original = _setup(monkeypatch)
    stored = dict(original)

    def read_item(**_kwargs):
        return {"Item": dict(stored)}

    def update_item(**kwargs):
        values = kwargs["ExpressionAttributeValues"]
        stored["prizeCatalog"] = values[":catalog"]
        stored["updatedAt"] = values[":updated"]
        names = kwargs.get("ExpressionAttributeNames", {})
        if ":maxValidations" in values:
            stored["type"][names["#gameType"]][names["#maxValidations"]] = values[":maxValidations"]
        elif "REMOVE #type.#gameType.#maxValidations" in kwargs["UpdateExpression"]:
            stored["type"][names["#gameType"]].pop(names["#maxValidations"], None)
        elif ":gameConfig" in values:
            stored["type"][names["#gameType"]] = values[":gameConfig"]
        elif ":type" in values:
            stored["type"] = values[":type"]

    table.get_item.side_effect = read_item
    table.update_item.side_effect = update_item
    put_response = mod.lambda_handler(_event("PUT", {
        "gameId": "ABC123",
        "prizeCatalog": {"validation": {"name": "Persisted", "limit": 9}},
    }), None)
    assert put_response["statusCode"] == 200
    event = _event("GET", path="/v2/events/ABC123", sub="owner")
    event["queryStringParameters"] = {"gameId": "ABC123"}
    get_response = mod.lambda_handler(event, None)
    assert json.loads(get_response["body"])["prizeCatalog"]["validation"]["name"] == "Persisted"
    assert stored["type"]["EMPAREJA2"]["maxValidations"] == 9


def test_upload_url_is_owner_and_slot_bound_and_requires_png_metadata(monkeypatch):
    _setup(monkeypatch)
    monkeypatch.setattr(resources, "get_game", lambda game_id: {
        "gameId": game_id, "ownerUserId": "owner", "gameType": "EMPAREJA2",
    })
    response = mod.lambda_handler(_event("POST", {
        "gameId": "ABC123",
        "slot": "validation",
        "fileName": "award.png",
        "contentType": "image/png",
        "sizeBytes": 100,
    }, path="/v2/events/ABC123/prizes", action="upload-url"), None)
    payload = json.loads(response["body"])
    assert response["statusCode"] == 200
    assert set(payload) == {"ok", "key", "uploadUrl"}
    assert payload["key"].startswith("games/staged/owner/ABC123/validation/")
    assert payload["key"].endswith(".png")
    params = resources.prize_s3.generate_presigned_url.call_args.kwargs["Params"]
    assert params["Tagging"] == "staged=true"

    resources.prize_s3.generate_presigned_url.reset_mock()
    response = mod.lambda_handler(_event("POST", {
        "gameId": "ABC123",
        "slot": "validation",
        "fileName": "boundary.png",
        "contentType": "image/png",
        "sizeBytes": 5 * 1024 * 1024,
    }, path="/v2/events/ABC123/prizes", action="upload-url"), None)
    assert response["statusCode"] == 200
    resources.prize_s3.generate_presigned_url.reset_mock()

    response = mod.lambda_handler(_event("POST", {
        "gameId": "ABC123",
        "slot": "ranking",
        "fileName": "award.png",
        "contentType": "image/png",
        "sizeBytes": 100,
    }, path="/v2/events/ABC123/prizes", action="upload-url"), None)
    assert response["statusCode"] == 400
    resources.prize_s3.generate_presigned_url.assert_not_called()

    response = mod.lambda_handler(_event("POST", {
        "gameId": "ABC123",
        "slot": "validation",
        "fileName": "award.jpg",
        "contentType": "image/jpeg",
        "sizeBytes": 100,
    }, path="/v2/events/ABC123/prizes", action="upload-url"), None)
    assert response["statusCode"] == 400

    response = mod.lambda_handler(_event("POST", {
        "gameId": "ABC123",
        "slot": "validation",
        "fileName": "large.png",
        "contentType": "image/png",
        "sizeBytes": 5 * 1024 * 1024 + 1,
    }, path="/v2/events/ABC123/prizes", action="upload-url"), None)
    assert response["statusCode"] == 400
    resources.prize_s3.generate_presigned_url.assert_not_called()


def test_upload_url_rejects_unauthenticated_and_foreign_games(monkeypatch):
    _setup(monkeypatch)
    monkeypatch.setattr(resources, "get_game", lambda _game_id: {
        "gameId": "ABC123", "ownerUserId": "another-user", "gameType": "EMPAREJA2",
    })
    body = {
        "gameId": "ABC123", "slot": "validation", "fileName": "a.png",
        "contentType": "image/png", "sizeBytes": 10,
    }
    event = _event("POST", body, path="/v2/events/ABC123/prizes", action="upload-url", sub="")
    response = mod.lambda_handler(event, None)
    assert response["statusCode"] == 401
    response = mod.lambda_handler(
        _event("POST", body, path="/v2/events/ABC123/prizes", action="upload-url"), None,
    )
    assert response["statusCode"] == 403


def _shared_catalog_setup(monkeypatch, catalog=None, revision=1, games=None):
    monkeypatch.setattr(resources, "USER_MEDIA_BUCKET", "media")
    users = MagicMock()
    users.get_item.return_value = {"Item": {
        "userId": "owner",
        "sharedPrizeCatalog": catalog or [],
        "sharedPrizeCatalogRevision": revision,
        "sharedPrizeCatalogState": "ready",
    }}
    monkeypatch.setattr(resources, "users_table", users)
    monkeypatch.setattr(resources, "games_table", MagicMock())
    monkeypatch.setattr(event_prizes.shared_prizes, "migrate", lambda *_: catalog or [])
    monkeypatch.setattr(event_prizes.shared_prizes, "_read_games", lambda *_: games or [])
    monkeypatch.setattr(event_prizes.shared_prizes, "synchronize", MagicMock())
    return users


def test_shared_catalog_put_checks_revision_and_propagates_master_edits(monkeypatch):
    current = [{"id": "gift", "name": "Old gift", "imageKey": None}]
    users = _shared_catalog_setup(monkeypatch, current)
    response = mod.lambda_handler(_event("PUT", {
        "catalog": [{"id": "gift", "name": "New gift", "imageKey": None}],
        "expectedRevision": 1,
    }, path="/v2/prizes/catalog"), None)

    assert response["statusCode"] == 200
    assert json.loads(response["body"]) == {"ok": True, "revision": 2}
    assert users.update_item.call_args.kwargs["ExpressionAttributeValues"][":catalog"] == [
        {"id": "gift", "name": "New gift", "imageKey": None},
    ]
    event_prizes.shared_prizes.synchronize.assert_called_once_with(
        resources.games_table, "owner", [{"id": "gift", "name": "New gift", "imageKey": None}],
    )


@pytest.mark.parametrize("operation", ["delete", "rename"])
def test_shared_catalog_put_does_not_download_unchanged_images(monkeypatch, operation):
    current = [
        {"id": f"gift-{index}", "name": f"Gift {index}",
         "imageKey": f"games/owner/ABC123/ranking/{index}.png"}
        for index in range(15)
    ]
    users = _shared_catalog_setup(monkeypatch, current)
    monkeypatch.setattr(event_prizes.prize_inventory, "enabled", lambda: False)
    s3 = MagicMock()
    monkeypatch.setattr(resources, "prize_s3", s3)
    updated = [dict(prize) for prize in current[1:]]
    if operation == "rename":
        updated = [dict(prize) for prize in current]
        updated[0]["name"] = "Renamed gift"

    response = mod.lambda_handler(_event("PUT", {
        "catalog": updated, "expectedRevision": 1,
    }, path="/v2/prizes/catalog"), None)

    assert response["statusCode"] == 200
    s3.head_object.assert_not_called()
    s3.get_object.assert_not_called()
    assert users.update_item.call_args.kwargs["ExpressionAttributeValues"][":catalog"] == updated
    event_prizes.shared_prizes.synchronize.assert_called_once_with(resources.games_table, "owner", updated)


@pytest.mark.parametrize("new_entry", [False, True])
@pytest.mark.parametrize("valid_image", [False, True])
def test_shared_catalog_put_validates_new_or_changed_images(monkeypatch, new_entry, valid_image):
    current = [{"id": "gift", "name": "Gift", "imageKey": "prizes/owner/old.png"}]
    users = _shared_catalog_setup(monkeypatch, current)
    key = "prizes/owner/new.png"
    updated = [{"id": "gift", "name": "Gift", "imageKey": key}]
    if new_entry:
        updated = current + [{"id": "new-gift", "name": "New gift", "imageKey": key}]
    s3 = MagicMock()
    data = _png() if valid_image else b"not png"
    s3.head_object.return_value = {"ContentLength": len(data)}
    s3.get_object.return_value = {"Body": io.BytesIO(data)}
    monkeypatch.setattr(resources, "prize_s3", s3)

    response = mod.lambda_handler(_event("PUT", {
        "catalog": updated, "expectedRevision": 1,
    }, path="/v2/prizes/catalog"), None)

    assert response["statusCode"] == (200 if valid_image else 400)
    s3.head_object.assert_called_once_with(Bucket="media", Key=key)
    s3.get_object.assert_called_once_with(Bucket="media", Key=key)
    if valid_image:
        users.update_item.assert_called_once()
    else:
        users.update_item.assert_not_called()
        event_prizes.shared_prizes.synchronize.assert_not_called()


def test_shared_catalog_put_checks_ownership_even_for_unchanged_images(monkeypatch):
    current = [{"id": "gift", "name": "Gift", "imageKey": "prizes/another-owner/gift.png"}]
    users = _shared_catalog_setup(monkeypatch, current)
    read_image = MagicMock()
    monkeypatch.setattr(event_prizes, "read_verified_prize_image", read_image)

    response = mod.lambda_handler(_event("PUT", {
        "catalog": current, "expectedRevision": 1,
    }, path="/v2/prizes/catalog"), None)

    assert response["statusCode"] == 400
    read_image.assert_not_called()
    users.update_item.assert_not_called()


@pytest.mark.parametrize("in_use", ["initialized", "assigned", "historicalAssigned"])
def test_shared_catalog_put_rejects_deleting_inventory_in_use(monkeypatch, in_use):
    users = _shared_catalog_setup(monkeypatch, [{"id": "gift", "name": "Gift", "imageKey": None}])
    monkeypatch.setattr(event_prizes.prize_inventory, "enabled", lambda: True)
    stock = {"initialized": False, "assigned": 0, "historicalAssigned": 0}
    stock[in_use] = 1
    monkeypatch.setattr(event_prizes.prize_inventory, "balance", lambda *_: stock)

    response = mod.lambda_handler(_event("PUT", {
        "catalog": [], "expectedRevision": 1,
    }, path="/v2/prizes/catalog"), None)

    assert response["statusCode"] == 409
    assert json.loads(response["body"])["error"] == "SharedPrizeInUse"
    users.update_item.assert_not_called()


def test_shared_catalog_put_rejects_stale_revision_and_referenced_deletion(monkeypatch):
    catalog = [{"id": "gift", "name": "Gift", "imageKey": None}]
    users = _shared_catalog_setup(monkeypatch, catalog, revision=2)
    stale = mod.lambda_handler(_event("PUT", {
        "catalog": [], "expectedRevision": 1,
    }, path="/v2/prizes/catalog"), None)
    assert stale["statusCode"] == 409
    users.update_item.assert_not_called()

    _shared_catalog_setup(monkeypatch, catalog, revision=2, games=[{
        "prizeCatalog": {"ranking": {"sharedPrizeId": "gift"}},
        "rewardProgram": {"catalog": []},
    }])
    referenced = mod.lambda_handler(_event("PUT", {
        "catalog": [], "expectedRevision": 2,
    }, path="/v2/prizes/catalog"), None)
    assert referenced["statusCode"] == 409
    assert json.loads(referenced["body"])["error"] == "SharedPrizeInUse"
    resources.users_table.update_item.assert_not_called()


def test_shared_catalog_reports_partial_propagation_failure(monkeypatch):
    users = _shared_catalog_setup(monkeypatch)
    event_prizes.shared_prizes.synchronize.side_effect = RuntimeError("game update failed")
    response = mod.lambda_handler(_event("PUT", {
        "catalog": [{"id": "gift", "name": "Gift", "imageKey": None}],
        "expectedRevision": 1,
    }, path="/v2/prizes/catalog"), None)

    assert response["statusCode"] == 500
    result = json.loads(response["body"])
    assert result["code"] == "SharedPrizeCatalogSyncFailed" and result["catalogUpdated"] is True
    users.update_item.assert_called_once()


def test_shared_catalog_upload_url_rejects_invalid_png_metadata(monkeypatch):
    _shared_catalog_setup(monkeypatch)
    response = mod.lambda_handler(_event("POST", {
        "action": "upload-url", "contentType": "image/png", "sizeBytes": 5 * 1024 * 1024 + 1,
    }, path="/v2/prizes/catalog"), None)

    assert response["statusCode"] == 400
    resources.prize_s3.generate_presigned_url.assert_not_called()
