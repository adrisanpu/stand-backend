import io
import struct
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

from stand_common import custom_assets
from tests.test_asset_glb import _glb, _model
from tests.test_game_prizes import _png


def _setup(data=None):
    data = _png() if data is None else data
    table, s3 = MagicMock(), MagicMock()
    table.get_item.return_value = {}
    s3.head_object.return_value = {"ContentLength": len(data), "ContentType": "image/png"}
    s3.get_object.return_value = {"Body": io.BytesIO(data)}
    return table, s3


def test_prepare_scopes_upload_and_enforces_limit():
    s3 = MagicMock()
    s3.generate_presigned_post.return_value = {"url": "https://s3", "fields": {"key": "value"}}
    result = custom_assets.prepare_asset(s3, "bucket", "owner", {"sizeBytes": 12})
    params = s3.generate_presigned_post.call_args.kwargs
    assert params["Key"] == f"custom-assets/staged/owner/{result['id']}.png"
    assert ["content-length-range", 1, custom_assets.MAX_PRIZE_IMAGE_BYTES] in params["Conditions"]
    with pytest.raises(custom_assets.AssetError):
        custom_assets.prepare_asset(s3, "bucket", "owner", {"sizeBytes": custom_assets.MAX_PRIZE_IMAGE_BYTES + 1})


def test_model_upload_uses_glb_type_and_limit():
    s3 = MagicMock()
    s3.generate_presigned_post.return_value = {"url": "https://s3", "fields": {}}
    body = {"sizeBytes": 100, "contentType": "model/gltf-binary"}
    result = custom_assets.prepare_asset(s3, "bucket", "owner", body)
    params = s3.generate_presigned_post.call_args.kwargs
    assert params["Key"] == f"custom-assets/staged/owner/{result['id']}.glb"
    assert ["content-length-range", 1, custom_assets.MAX_GLB_BYTES] in params["Conditions"]
    assert params["Fields"]["Content-Type"] == "model/gltf-binary"
    with pytest.raises(custom_assets.AssetError, match="InvalidAssetSize"):
        custom_assets.prepare_asset(s3, "bucket", "owner", {**body, "sizeBytes": custom_assets.MAX_GLB_BYTES + 1})


def test_register_model_validates_and_stores_immutable_glb():
    document, binary = _model()
    data = _glb(document, binary)
    table, s3 = _setup(data)
    s3.head_object.return_value["ContentType"] = "model/gltf-binary"
    body = {"id": "a" * 32, "name": "Copa", "contentType": "model/gltf-binary"}
    item = custom_assets.register_asset(table, s3, "bucket", "owner", body)
    assert item["contentType"] == "model/gltf-binary"
    assert item["key"].startswith(f"custom-assets/committed/owner/{body['id']}/")
    assert item["key"].endswith(".glb")
    assert s3.put_object.call_args.kwargs["Body"] == data


def test_register_model_rejects_external_resources():
    document, binary = _model()
    document["buffers"][0]["uri"] = "https://example.invalid/file.bin"
    data = _glb(document, binary)
    table, s3 = _setup(data)
    s3.head_object.return_value["ContentType"] = "model/gltf-binary"
    with pytest.raises(custom_assets.AssetError, match="InvalidAssetModel"):
        custom_assets.register_asset(table, s3, "bucket", "owner", {
            "id": "a" * 32, "name": "Copa", "contentType": "model/gltf-binary",
        })
    s3.put_object.assert_not_called()
    table.put_item.assert_not_called()


def test_register_copies_validated_bytes_to_a_distinct_owner_key():
    table, s3 = _setup()
    asset_id = "a" * 32
    item = custom_assets.register_asset(table, s3, "bucket", "owner", {"id": asset_id, "name": "  Fondo  "})
    assert item["name"] == "Fondo"
    assert item["key"].startswith(f"custom-assets/committed/owner/{asset_id}/")
    assert s3.head_object.call_args.kwargs["Key"] == f"custom-assets/staged/owner/{asset_id}.png"
    assert s3.put_object.call_args.kwargs["Body"] == _png()
    assert table.put_item.call_args.kwargs["ConditionExpression"] == "attribute_not_exists(ownerId)"


@pytest.mark.parametrize("data", [b"not an image", _png()[:-1]])
def test_invalid_image_is_never_persisted(data):
    table, s3 = _setup(data)
    with pytest.raises(custom_assets.AssetError, match="InvalidAssetImage"):
        custom_assets.register_asset(table, s3, "bucket", "owner", {"id": "a" * 32, "name": "Fondo"})
    s3.put_object.assert_not_called()
    table.put_item.assert_not_called()


def test_oversized_dimensions_are_rejected_before_decompression(monkeypatch):
    data = _png()
    data = data[:16] + struct.pack(">II", 1025, 1) + data[24:]
    table, s3 = _setup(data)
    validate = MagicMock()
    monkeypatch.setattr(custom_assets, "validate_png", validate)
    with pytest.raises(custom_assets.AssetError, match="InvalidAssetImage"):
        custom_assets.register_asset(table, s3, "bucket", "owner", {"id": "a" * 32, "name": "Fondo"})
    validate.assert_not_called()


def test_rejects_forged_ids_and_reuses_existing_registration():
    table, s3 = _setup()
    with pytest.raises(custom_assets.AssetError, match="InvalidAssetId"):
        custom_assets.register_asset(table, s3, "bucket", "owner", {"id": "../other", "name": "Fondo"})
    table.get_item.return_value = {"Item": {"assetId": "a" * 32, "name": "Fondo", "contentType": "image/png"}}
    assert custom_assets.register_asset(table, s3, "bucket", "owner", {"id": "a" * 32, "name": "Fondo"})["name"] == "Fondo"
    s3.head_object.assert_not_called()
    with pytest.raises(custom_assets.AssetError, match="AssetIdConflict"):
        custom_assets.register_asset(table, s3, "bucket", "owner", {"id": "a" * 32, "name": "Otro"})


def test_concurrent_conflicting_registration_is_rejected():
    table, s3 = _setup()
    table.get_item.side_effect = [{}, {"Item": {"name": "Fondo", "key": "other"}}]
    table.put_item.side_effect = ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "PutItem")
    with pytest.raises(custom_assets.AssetError, match="AssetIdConflict"):
        custom_assets.register_asset(table, s3, "bucket", "owner", {"id": "a" * 32, "name": "Fondo"})


def test_listing_uses_owner_partition_and_fresh_urls(monkeypatch):
    table, s3 = _setup()
    key = MagicMock()
    monkeypatch.setattr(custom_assets, "Key", key)
    row = {
        "ownerId": "owner", "assetId": "a" * 32, "name": "Fondo",
        "key": f"custom-assets/committed/owner/{'a' * 32}/{'b' * 64}.png", "contentType": "image/png", "slot": "scenario",
        "sizeBytes": 10, "createdAt": "now",
    }
    table.query.return_value = {"Items": [row], "LastEvaluatedKey": {"ownerId": "owner", "assetId": "b" * 32}}
    s3.generate_presigned_url.return_value = "https://temporary"
    result = custom_assets.list_assets(table, s3, "bucket", "owner", "a" * 32)
    assert result["items"][0]["url"] == "https://temporary"
    assert result["items"][0]["slot"] == "scenario"
    assert "key" not in result["items"][0]
    assert result["nextCursor"] == "b" * 32
    assert table.query.call_args.kwargs["ExclusiveStartKey"] == {"ownerId": "owner", "assetId": "a" * 32}
    key.assert_called_once_with("ownerId")
    key.return_value.eq.assert_called_once_with("owner")


def test_listing_rejects_an_invalid_cursor():
    table, s3 = _setup()
    with pytest.raises(custom_assets.AssetError, match="InvalidAssetId"):
        custom_assets.list_assets(table, s3, "bucket", "owner", "../other")
    table.query.assert_not_called()


def test_listing_rejects_another_owners_key():
    table, s3 = _setup()
    table.query.return_value = {"Items": [{"key": "custom-assets/committed/other/a/image.png"}]}
    with pytest.raises(RuntimeError, match="Invalid asset key"):
        custom_assets.list_assets(table, s3, "bucket", "owner")
    s3.generate_presigned_url.assert_not_called()


def test_present_visuals_supports_independent_empareja2_slots():
    scenario_id, card_id = "a" * 32, "b" * 32
    scenario = {"id": scenario_id, "key": f"custom-assets/committed/owner/{scenario_id}/{'c' * 64}.png"}
    card = {
        "id": card_id, "key": f"custom-assets/committed/owner/{card_id}/{'d' * 64}.png",
        "contentType": "image/png",
    }
    s3 = MagicMock()
    s3.generate_presigned_url.side_effect = ["https://scene", "https://card", "https://scene", "https://card"]
    result = custom_assets.present_visuals({
        "gameType": "EMPAREJA2", "visualScenario": scenario, "visualAssets": {"card": card},
        "empareja2ScenarioPackId": "e" * 32, "empareja2ElementsPackId": "f" * 32,
    }, "owner", s3, "bucket")
    assert result == {
        "visualScenario": {"id": scenario_id, "url": "https://scene"},
        "visualAssets": {"card": {"id": card_id, "name": "", "contentType": "image/png", "url": "https://card"}},
    }
    scene_only = custom_assets.present_visuals(
        {"gameType": "EMPAREJA2", "visualScenario": scenario}, "owner", s3, "bucket",
    )
    assert "visualScenario" in scene_only and "visualAssets" not in scene_only
    card_only = custom_assets.present_visuals(
        {"gameType": "EMPAREJA2", "visualAssets": {"card": card}}, "owner", s3, "bucket",
    )
    assert "visualScenario" not in card_only and "visualAssets" in card_only


def _pack_setup(game_type):
    table, s3 = _setup()
    members = {}
    rows = {}
    for index, (slot, kind) in enumerate(custom_assets._GAME_SLOTS[game_type].items()):
        asset_id = f"{index + 1:032x}"
        extension = "png" if kind == "image" else "glb"
        members[slot] = asset_id
        rows[asset_id] = {
            "assetId": asset_id, "ownerId": "owner", "name": slot,
            "contentType": "image/png" if kind == "image" else "model/gltf-binary",
            "key": f"custom-assets/committed/owner/{asset_id}/{'b' * 64}.{extension}",
        }
    table.get_item.side_effect = lambda **kwargs: {"Item": rows[kwargs["Key"]["assetId"]]} if kwargs["Key"]["assetId"] in rows else {}
    s3.generate_presigned_url.return_value = "https://fresh"
    body = {"id": "f" * 32, "gameType": game_type, "name": "  Papel  ", "assets": members}
    return table, s3, body, rows


@pytest.mark.parametrize("game_type", custom_assets._GAME_SLOTS)
def test_registers_a_complete_private_pack_for_every_game(game_type):
    table, s3, body, _ = _pack_setup(game_type)
    result = custom_assets.register_pack(table, s3, "bucket", "owner", body)
    assert result["name"] == "Papel"
    assert result["gameType"] == game_type
    assert set(result["assets"]) == set(custom_assets._GAME_SLOTS[game_type])
    assert all(value["url"] == "https://fresh" and "key" not in value for value in result["assets"].values())
    assert all(call.kwargs["Key"]["ownerId"] == "owner" for call in table.get_item.call_args_list)
    table.put_item.assert_called_once()
    item = table.put_item.call_args.kwargs["Item"]
    assert item["kind"] == "game-pack"
    assert all("key" in reference and "url" not in reference for reference in item["assets"].values())
    assert "url" not in item


@pytest.mark.parametrize("change", ["missing", "extra", "wrong-game", "invalid-game-type", "empty-name"])
def test_pack_requires_a_complete_known_schema_before_writing(change):
    table, s3, body, _ = _pack_setup("BASKET")
    if change == "missing":
        del body["assets"]["ball"]
    elif change == "extra":
        body["assets"]["scenario"] = "a" * 32
    elif change == "wrong-game":
        body["gameType"] = "STACK"
    elif change == "invalid-game-type":
        body["gameType"] = []
    else:
        body["name"] = " "
    with pytest.raises(custom_assets.AssetError):
        custom_assets.register_pack(table, s3, "bucket", "owner", body)
    table.put_item.assert_not_called()


@pytest.mark.parametrize("problem", ["unowned", "wrong-type"])
def test_member_failure_never_commits_a_partial_pack(problem):
    table, s3, body, rows = _pack_setup("BASKET")
    if problem == "unowned":
        del rows[body["assets"]["ball"]]
    else:
        rows[body["assets"]["ball"]]["contentType"] = "image/png"
    with pytest.raises(custom_assets.AssetError, match="AssetNotFound"):
        custom_assets.register_pack(table, s3, "bucket", "owner", body)
    table.put_item.assert_not_called()


def test_pack_registration_is_idempotent_after_an_uncertain_response():
    table, s3, body, rows = _pack_setup("STACK")
    first = custom_assets.register_pack(table, s3, "bucket", "owner", body)
    rows[body["id"]] = table.put_item.call_args.kwargs["Item"]
    table.put_item.side_effect = ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "PutItem")
    assert custom_assets.register_pack(table, s3, "bucket", "owner", body) == first
    with pytest.raises(custom_assets.AssetError, match="AssetIdConflict"):
        custom_assets.register_pack(table, s3, "bucket", "owner", {**body, "name": "Otro"})


def test_pack_listing_stays_private_separate_from_individual_assets_and_paginates():
    table, s3, body, rows = _pack_setup("STACK")
    custom_assets.register_pack(table, s3, "bucket", "owner", body)
    pack = table.put_item.call_args.kwargs["Item"]
    image = {"ownerId": "owner", "assetId": "a" * 32, "name": "Fondo", "contentType": "image/png",
             "key": f"custom-assets/committed/owner/{'a' * 32}/{'b' * 64}.png", "sizeBytes": 1, "createdAt": "now"}
    table.query.return_value = {"Items": [image, pack], "LastEvaluatedKey": {"ownerId": "owner", "assetId": body["id"]}}
    library = custom_assets.list_packs(table, s3, "bucket", "owner", "STACK", "d" * 32)
    assert [item["id"] for item in library["items"]] == [pack["assetId"]]
    assert library["nextCursor"] == pack["assetId"]
    assert table.query.call_args.kwargs["ExclusiveStartKey"] == {"ownerId": "owner", "assetId": "d" * 32}
    assert custom_assets.list_packs(table, s3, "bucket", "owner", "BASKET")["items"] == []
    assert [item["id"] for item in custom_assets.list_assets(table, s3, "bucket", "owner")["items"]] == [image["assetId"]]
    rows[body["id"]] = pack
    with pytest.raises(custom_assets.AssetError, match="AssetNotFound"):
        custom_assets.bind_asset(table, "owner", body["id"], "model")


def test_bind_and_present_only_an_owned_image():
    table, s3 = _setup()
    asset_id = "a" * 32
    key = f"custom-assets/committed/owner/{asset_id}/" + "b" * 64 + ".png"
    table.get_item.return_value = {"Item": {"contentType": "image/png", "key": key}}
    reference = custom_assets.bind_image(table, "owner", asset_id)
    table.get_item.assert_called_once_with(Key={"ownerId": "owner", "assetId": asset_id}, ConsistentRead=True)
    s3.generate_presigned_url.return_value = "https://temporary"
    assert custom_assets.present_image(reference, "owner", s3, "bucket") == {
        "id": asset_id, "url": "https://temporary",
    }
    assert s3.generate_presigned_url.call_args.kwargs["Params"] == {"Bucket": "bucket", "Key": key}
    with pytest.raises(ValueError, match="InvalidAssetReference"):
        custom_assets.present_image(reference, "other", s3, "bucket")


def test_bind_rejects_missing_or_incompatible_resource():
    table, _ = _setup()
    with pytest.raises(custom_assets.AssetError, match="AssetNotFound"):
        custom_assets.bind_image(table, "owner", "a" * 32)
    table.get_item.return_value = {"Item": {"contentType": "model/gltf-binary"}}
    with pytest.raises(custom_assets.AssetError, match="AssetNotFound"):
        custom_assets.bind_image(table, "owner", "a" * 32)
    table.get_item.return_value = {"Item": {"contentType": "image/png", "key": "other"}}
    with pytest.raises(RuntimeError, match="Invalid asset key"):
        custom_assets.bind_image(table, "owner", "a" * 32)
