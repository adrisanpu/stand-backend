import io
import struct
import zlib
from unittest.mock import patch

import pytest
from botocore.exceptions import ClientError

from operator_api import event_thumbnail, resources
from tests.test_game_players import event, game, response_body


def png(width=390):
    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, 720, 8, 2, 0, 0, 0))
            + chunk(b"IDAT", zlib.compress((b"\0" + b"\xff\x93\x1f" * width) * 720)) + chunk(b"IEND", b""))


@pytest.fixture
def store():
    item = {"gameId": "EVT", "ownerUserId": "owner", "gameType": "STACK", "configRevision": 3}
    with patch.object(resources, "games_table") as table, patch.object(resources, "prize_s3") as s3:
        table.get_item.return_value = {"Item": item}
        s3.generate_presigned_post.return_value = {"url": "https://upload.example", "fields": {"key": "image"}}
        s3.generate_presigned_url.return_value = "https://media.example/private"
        s3.get_object.return_value = {"Body": io.BytesIO(png()), "ContentType": "image/png"}
        yield item, table, s3


def call(method, item, **kwargs):
    body = {"revision": event_thumbnail.describe(item)["revision"], **kwargs}
    return game.lambda_handler(event(method, "/v2/events/EVT/thumbnail", body), None)


def test_publish_private_snapshot_and_reuse_only_current_revision(store):
    item, table, s3 = store
    upload = response_body(call("POST", item))
    args = s3.generate_presigned_post.call_args.kwargs
    assert args["Key"].startswith("games/staged/owner/EVT/thumbnails/")
    assert ["content-length-range", 1, 5 * 1024 * 1024] in args["Conditions"]
    result = call("PUT", item, uploadId=upload["uploadId"])
    assert result["statusCode"] == 200
    assert s3.get_object.call_args.kwargs["Key"] == args["Key"]
    assert s3.put_object.call_args.kwargs["Key"].startswith("games/owner/EVT/thumbnails/")
    update = table.update_item.call_args.kwargs
    assert "#configRevision = :configRevision" in update["ConditionExpression"]
    assert "attribute_not_exists(#formRevision)" in update["ConditionExpression"]
    item["mobileThumbnail"] = update["ExpressionAttributeValues"][":image"]
    assert response_body(call("PUT", item, uploadId=upload["uploadId"])) == response_body(result)
    s3.put_object.assert_called_once()
    for change in ({"formRevision": "new"}, {"configRevision": 4}, {"prizeCatalog": {"slot": {}}},
                   {"gameStyle": {"scenario": "other"}}, {"empareja2PackId": "a" * 32},
                   {"empareja2ScenarioPackId": "b" * 32}, {"empareja2ElementsPackId": "c" * 32},
                   {"visualScenario": {"id": "scene"}}, {"visualAssets": {"card": {"id": "card"}}}):
        assert "url" not in event_thumbnail.describe({**item, **change})
    for field in ("gameStyle", "empareja2PackId", "empareja2ScenarioPackId", "empareja2ElementsPackId",
                  "visualScenario", "visualAssets"):
        assert f"attribute_not_exists(#{field})" in update["ConditionExpression"]
    item["archivedAt"] = "2026-01-01"
    assert event_thumbnail.describe(item)["url"] == "https://media.example/private"
    assert "url" not in event_thumbnail.describe({**item, "gameStyle": {"scenario": "changed"}})
    assert call("POST", item)["statusCode"] == 200
    s3.get_object.return_value["Body"] = io.BytesIO(png())
    assert call("PUT", item, uploadId="b" * 32)["statusCode"] == 200
    assert "#archivedAt = :archivedAt" in table.update_item.call_args.kwargs["ConditionExpression"]
    item["deletionStartedAt"] = "2026-01-02"
    assert call("POST", item)["statusCode"] == 409


@pytest.mark.parametrize("data", [b"invalid", png(200), png()[:-10], png() + bytes(5 * 1024 * 1024)],
                         ids=["signature", "dimensions", "truncated", "size"])
def test_invalid_image_never_published(store, data):
    item, table, s3 = store
    s3.get_object.return_value["Body"] = io.BytesIO(data)
    assert call("PUT", item, uploadId="a" * 32)["statusCode"] == 400
    s3.put_object.assert_not_called()
    table.update_item.assert_not_called()


def test_missing_upload_and_foreign_or_stale_requests(store):
    item, table, s3 = store
    item["ownerUserId"] = "other"
    assert call("POST", item)["statusCode"] == 403
    item["ownerUserId"] = "owner"
    assert call("POST", item, revision="old")["statusCode"] == 409
    assert call("PUT", item, uploadId="../wrong")["statusCode"] == 400
    s3.get_object.assert_not_called()
    s3.get_object.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    assert call("PUT", item, uploadId="a" * 32)["statusCode"] == 404
    table.update_item.assert_not_called()


def test_reject_racing_save_and_remove_unpublished_copy(store):
    item, table, s3 = store
    table.update_item.side_effect = ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "UpdateItem")
    assert call("PUT", item, uploadId="a" * 32)["statusCode"] == 409
    assert s3.delete_object.call_args.kwargs["Key"] == s3.put_object.call_args.kwargs["Key"]


def test_list_resigns_the_published_image_and_removes_the_previous_one(store):
    item, table, s3 = store
    item["mobileThumbnail"] = {"id": "old", "revision": "old", "uploadId": "previous"}
    result = call("PUT", item, uploadId="b" * 32)
    assert result["statusCode"] == 200
    assert s3.delete_object.call_args.kwargs["Key"] == "games/owner/EVT/thumbnails/old.png"
    item["mobileThumbnail"] = table.update_item.call_args.kwargs["ExpressionAttributeValues"][":image"]
    table.query.return_value = {"Items": [item]}
    s3.generate_presigned_url.return_value = "https://media.example/renewed"
    with patch("operator_api.event_read.event_runtime.player_counts", return_value={"EVT": 2}):
        page = response_body(game.lambda_handler(event("GET", "/v2/events"), None))
    assert page["items"][0]["thumbnail"]["url"] == "https://media.example/renewed"
    assert "mobileThumbnail" not in page["items"][0]
    assert s3.generate_presigned_url.call_args.kwargs["Params"]["Key"] == s3.put_object.call_args.kwargs["Key"]
    s3.generate_presigned_url.side_effect = ClientError({"Error": {"Code": "Unavailable"}}, "GetObject")
    with patch("operator_api.event_read.event_runtime.player_counts", return_value={"EVT": 2}):
        page = response_body(game.lambda_handler(event("GET", "/v2/events"), None))
    assert page["items"][0]["thumbnail"]["unavailable"] is True
