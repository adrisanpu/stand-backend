import json
from unittest.mock import MagicMock

import pytest

from operator_api import resources
from participant_api import participants, public_catalog
from stand_common.games.empareja2 import assignment, catalog, plugin
from tests.test_game_prizes import _event, _setup, mod


def _pair(group, names, prefix, start):
    return [
        {"pairGroupId": group, "characterId": start + index, "characterName": name,
         "imageKey": f"{prefix}/{name}.png"}
        for index, name in enumerate(names)
    ]


@pytest.fixture
def catalogs(monkeypatch):
    table, game = _setup(monkeypatch)
    rows = {
        catalog.SHARED_ID: _pair("1", ["A", "B"], "shared", 1) + _pair("2", ["C", "D"], "shared", 3),
        catalog.private_id("owner"): _pair("PRIVATE#3", ["E", "F"], "contributions/owner", 5)
        + _pair("PRIVATE#4", ["G", "H"], "contributions/owner", 7),
        catalog.private_id("other"): _pair("PRIVATE#5", ["I", "J"], "contributions/other", 9),
    }
    monkeypatch.setenv("CHAR_BUCKET", "characters")
    monkeypatch.setenv("CATALOG_TABLE", "catalog")
    monkeypatch.setattr(catalog, "Key", lambda _: MagicMock(eq=lambda partition: partition))
    resources.catalog_table.query.side_effect = lambda **kwargs: {"Items": rows[kwargs["KeyConditionExpression"]]}
    db = MagicMock()
    db.Table.return_value = resources.catalog_table
    monkeypatch.setattr(plugin.boto3, "resource", lambda _: db)
    monkeypatch.setattr(participants, "catalog_table", resources.catalog_table)
    monkeypatch.setattr(participants, "get_game", lambda _: game)
    monkeypatch.setattr(public_catalog.boto3, "client", lambda _: resources.prize_s3)
    resources.prize_s3.generate_presigned_url.side_effect = lambda *_, **kw: f"signed:{kw['Params']['Key']}"
    return db, table, game


def test_empareja2_operator_catalog_uses_authenticated_owner_and_separate_lists(catalogs):
    _, _, game = catalogs
    event = _event("GET", path="/v2/events/ABC123/catalog")
    event["queryStringParameters"] = {"includePrivate": "true", "ownerUserId": "other"}
    result = json.loads(mod.lambda_handler(event, None)["body"])
    assert [pair["id"] for pair in result["pairs"]] == ["1", "2"]
    assert [pair["id"] for pair in result["privatePairs"]] == ["PRIVATE#3", "PRIVATE#4"]
    game["ownerUserId"] = "other"
    assert mod.lambda_handler(event, None)["statusCode"] == 404
    assert resources.catalog_table.query.call_count == 2


def test_home_demo_only_signs_fixed_shared_pairs_even_in_draft(catalogs):
    _, _, game = catalogs
    game["lifecycleState"] = "draft"
    game["type"]["EMPAREJA2"]["selectedPairIds"] = ["PRIVATE#3"]
    resources.catalog_table.query.side_effect = None
    resources.catalog_table.query.return_value = {"Items": (
        _pair("25", ["A", "B"], "shared", 49) + _pair("31", ["C", "D"], "shared", 61)
        + _pair("32", ["E", "F"], "shared", 63) + _pair("33", ["G", "H"], "shared", 65)
        + _pair("34", ["I", "J"], "shared", 67)
        + _pair("1", ["X", "Y"], "shared", 1)
    )}
    params = {"gameId": "ABC123", "demo": "home"}
    data = json.loads(public_catalog.list_pairs({"queryStringParameters": params})["body"])
    assert data["demo"] == "home"
    assert data["total"] == 5
    assert [card["imageUrl"] for pair in data["pairs"] for card in pair["characters"]] == [
        f"signed:shared/{name}.png" for name in "ABCDEFGHIJ"
    ]
    assert resources.catalog_table.query.call_args.kwargs["KeyConditionExpression"] == catalog.SHARED_ID
    assert resources.catalog_table.query.call_count == 1
    assert public_catalog.list_pairs({"queryStringParameters": {"gameId": "ABC123"}})["statusCode"] == 403


def test_empareja2_mixed_selection_used_for_public_page_and_assignment(catalogs, monkeypatch):
    db, table, game = catalogs
    ids = ["PRIVATE#3", "2"]
    response = mod.lambda_handler(_event("PUT", {"settings": {"empareja2": {"selectedPairIds": ids}}}), None)
    assert response["statusCode"] == 200
    config = table.update_item.call_args.kwargs["ExpressionAttributeValues"][":config"]
    assert config == {"selectedPairIds": ids, "numPairs": 2, "maxValidations": 4}
    game["type"]["EMPAREJA2"] = config
    response = public_catalog.list_pairs({"queryStringParameters": {"gameId": "ABC123", "limit": "1"}})
    payload = json.loads(response["body"])
    assert payload["total"] == 2 and payload["hasMore"]
    assert payload["pairs"] == [{"characters": [
        {"name": "E", "imageUrl": "signed:contributions/owner/E.png"},
        {"name": "F", "imageUrl": "signed:contributions/owner/F.png"},
    ]}]
    assert resources.prize_s3.generate_presigned_url.call_count == 2

    def choose(items):
        assert {row["characterName"] for row in items} == {"C", "D", "E", "F"}
        return items[0]

    monkeypatch.setattr(assignment.random, "choice", choose)
    player = assignment.assign_empareja2({"gameMeta": game, "dynamo_r": db})["type"]["EMPAREJA2"]
    assert player["pairGroupId"] == "PRIVATE#3"
    assert player["characterImageKey"] == "contributions/owner/E.png"
    assert player["partnerCharacterImageKey"] == "contributions/owner/F.png"

    reset = plugin.configure({"selectedPairIds": None, "numPairs": 1}, game, None)
    assert reset == {"numPairs": 1, "maxValidations": 4}


@pytest.mark.parametrize("ids", [[], "1", ["1", "1"], ["PRIVATE#5"], ["missing"]])
def test_empareja2_invalid_selection_never_uses_other_owners_or_falls_back(catalogs, ids):
    db, table, game = catalogs
    response = mod.lambda_handler(_event("PUT", {"settings": {"empareja2": {"selectedPairIds": ids}}}), None)
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()
    game["type"]["EMPAREJA2"]["selectedPairIds"] = ids
    assert public_catalog.list_pairs({"queryStringParameters": {"gameId": "ABC123"}})["statusCode"] == 409
    resources.prize_s3.generate_presigned_url.assert_not_called()
    with pytest.raises(RuntimeError, match="selection unavailable"):
        assignment.assign_empareja2({"gameMeta": game, "dynamo_r": db})
