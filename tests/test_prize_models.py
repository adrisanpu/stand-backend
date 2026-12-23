from email import policy
from email.parser import BytesParser
from unittest.mock import MagicMock

import pytest

from stand_common import prize_models, prize_visuals, prizes, reward_email, shared_prizes, rewards as stack_prizes
from tests.test_shared_prizes import MemoryTable


def test_original_prize_models_survive_stale_private_references_without_signing():
    visual = {"id": "a" * 32, "contentType": "model/gltf-binary",
              "key": f"custom-assets/committed/owner/{'a' * 32}/{'c' * 64}.glb"}
    prize = {"id": "cup", "name": "Cup", "modelId": "entrada", "visualAsset": visual}
    for fields in [{"visualAssetId": "a" * 32}, {"previewAssetId": "b" * 32}]:
        with pytest.raises(ValueError, match="UnsupportedPrizeVisual"):
            prize_visuals.bind(fields, "owner", MagicMock())
    with pytest.raises(ValueError):
        shared_prizes.validate([{"id": "cup", "name": "Cup", "visualAssetId": "a" * 32}])
    assert prize_visuals.snapshot(prize) == {"modelId": "entrada"}
    shared = [prize]
    native = prizes.validate_prize_catalog(
        {"ranking": {"name": "Cup", "limit": 3, "sharedPrizeId": "cup"}},
        "T1MER", False, "owner", "ABC123", shared_catalog=shared,
    )
    assert native["ranking"]["modelId"] == "entrada"
    assert "visualAsset" not in native["ranking"]
    s3 = MagicMock()
    view = prizes.serialize_prize_catalog(native, "owner", "ABC123", "media", s3.generate_presigned_url)
    assert view["ranking"]["modelId"] == "entrada"
    assert "visualAsset" not in view["ranking"] and "previewAsset" not in view["ranking"]
    s3.generate_presigned_url.assert_not_called()
    games = MemoryTable([{"gameId": "ABC123", "ownerUserId": "owner", "prizeCatalog": {
        "ranking": {**prize, "sharedPrizeId": "cup", "limit": 3}}}], "gameId")
    shared_prizes.synchronize(games, "owner", [{"id": "cup", "name": "Cup", "modelId": "entrada"}])
    game = games.items["ABC123"]
    item = game["prizeCatalog"]["ranking"]
    assert item["modelId"] == "entrada"
    assert "visualAsset" not in item and "previewAsset" not in item


def test_all_five_prize_models_have_valid_packaged_pngs():
    assert set(prize_models.PRIZE_MODEL_IDS) == {
        "chupito", "cubata", "camiseta", "vale_descuento", "entrada",
    }
    for model_id in prize_models.PRIZE_MODEL_IDS:
        assert prize_models.normalize_model_id(model_id) == model_id
        data = prize_models.load_model_png(model_id)
        assert isinstance(data, bytes)
        prizes.validate_png(data)

    assert prize_models.normalize_model_id(None) is None
    assert prize_models.normalize_model_id("") is None
    assert prize_models.load_model_png(None) is None
    assert prize_models.load_model_png("unknown") is None
    with pytest.raises(ValueError, match="modelId"):
        prize_models.normalize_model_id("trofeo")


def test_shared_prizes_validate_and_synchronize_model_id():
    validated = shared_prizes.validate([
        {"id": "p1", "name": "Chupito casa", "imageKey": "prizes/owner/old.png", "modelId": "chupito"},
        {"id": "p2", "name": "Sin modelo", "imageKey": None, "modelId": None},
    ])
    assert validated == [
        {"id": "p1", "name": "Chupito casa", "imageKey": "prizes/owner/old.png", "modelId": "chupito"},
        {"id": "p2", "name": "Sin modelo", "imageKey": None},
    ]
    with pytest.raises(ValueError, match="Invalid shared prize"):
        shared_prizes.validate([{"id": "p3", "name": "Bad", "imageKey": None, "modelId": "invalid"}])

    games = MemoryTable([{
        "gameId": "ABC123", "ownerUserId": "owner",
        "prizeCatalog": {"ranking": {
            "sharedPrizeId": "p1", "name": "Old", "imageKey": "prizes/owner/old.png", "limit": 5,
        }},
        "rewardProgram": {"catalog": [{
            "id": "cat1", "source": "stand", "sharedPrizeId": "p1",
            "name": "Old", "imageKey": "prizes/owner/old.png", "stockTotal": 10,
        }]},
    }], "gameId")

    shared_prizes.synchronize(games, "owner", validated)
    assert games.items["ABC123"]["prizeCatalog"]["ranking"]["modelId"] == "chupito"
    assert games.items["ABC123"]["rewardProgram"]["catalog"][0]["modelId"] == "chupito"

    shared_prizes.synchronize(games, "owner", [
        {"id": "p1", "name": "Chupito casa", "imageKey": "prizes/owner/old.png"},
    ])
    assert "modelId" not in games.items["ABC123"]["prizeCatalog"]["ranking"]
    assert "modelId" not in games.items["ABC123"]["rewardProgram"]["catalog"][0]


def test_native_and_stack_catalogs_validate_and_propagate_model_id():
    shared = [{"id": "s1", "name": "Camiseta", "imageKey": None, "modelId": "camiseta"}]
    native = prizes.validate_prize_catalog(
        {"ranking": {"name": "Camiseta", "limit": 3, "sharedPrizeId": "s1"}},
        "T1MER", False, "owner", "ABC123", shared_catalog=shared,
    )
    assert native["ranking"]["modelId"] == "camiseta"

    explicit = prizes.validate_prize_catalog(
        {"validation": {"name": "Vale 10%", "limit": 5, "modelId": "vale_descuento"}},
        "EMPAREJA2", False, "owner", "ABC123",
    )
    assert explicit["validation"]["modelId"] == "vale_descuento"

    with pytest.raises(ValueError, match="modelId"):
        prizes.validate_prize_catalog(
            {"validation": {"name": "Bad", "limit": 1, "modelId": "nope"}},
            "EMPAREJA2", False, "owner", "ABC123",
        )

    program = stack_prizes.validate_program(
        {
            "version": 3,
            "storefrontUrl": "",
            "catalog": [
                {"id": "stand1", "source": "stand", "name": "Camiseta", "sharedPrizeId": "s1", "stockTotal": 10},
                {"id": "kiv1", "source": "kivly", "name": "VIP", "rewardId": "r1", "locationId": "loc",
                 "stockTotal": 5, "modelId": "entrada"},
            ],
            "rules": [{
                "id": "rule1", "condition": "completed",
                "groups": [{"allocations": [{"prizeId": "stand1", "quantity": 1}, {"prizeId": "kiv1", "quantity": 1}]}],
            }],
        },
        {"gameId": "ABC123", "ownerUserId": "owner", "gameType": "STACK"},
        {"locationId": "loc"},
        [{"id": "r1", "name": "VIP"}],
        True,
        shared_catalog=shared,
    )
    assert program["catalog"][0]["modelId"] == "camiseta"
    assert program["catalog"][1]["modelId"] == "entrada"

    promo = stack_prizes.promotional_rules({"rewardProgram": program})
    assert [p["modelId"] for p in promo[0]["prizes"]] == ["camiseta", "entrada"]


def test_reward_emails_attach_model_png_and_never_legacy_remote_photos():
    raw_with_model = reward_email.build_message(
        "sender@example.test", "player@example.test", "Ana",
        {"name": "Cubata", "modelId": "cubata", "imageUrl": "https://legacy.example/old.png"},
        "+34123456789",
    )
    msg = BytesParser(policy=policy.default).parsebytes(raw_with_model)
    html = msg.get_body(preferencelist=("html",)).get_content()
    assert 'src="cid:prize-photo"' in html
    assert "https://legacy.example/old.png" not in html
    cids = {str(part["Content-ID"]) for part in msg.walk() if part.get_content_maintype() == "image"}
    assert "<prize-photo>" in cids

    raw_legacy_only = reward_email.build_message(
        "sender@example.test", "player@example.test", "Ana",
        {"name": "Sin modelo", "imageUrl": "https://legacy.example/old.png"},
        "+34123456789",
    )
    msg_legacy = BytesParser(policy=policy.default).parsebytes(raw_legacy_only)
    html_legacy = msg_legacy.get_body(preferencelist=("html",)).get_content()
    assert 'src="cid:prize-photo"' not in html_legacy
    assert "https://legacy.example/old.png" not in html_legacy
