from dataclasses import replace
from stand_common.game_runtime import enrollment, scoring, validation
"""Approved mobile/web access policy and legacy gameplay compatibility."""
import importlib.util
import json
from copy import deepcopy
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from stand_common.game_access import (
    capabilities,
    GameAccessError,
    access_for_create,
    access_for_update,
    resolve_game_access,
    validate_game_access,
)
from stand_common.game_runtime.registry import GAMES
from stand_common.games.stack.rules import DEFAULT_CONFIG
from stand_common.utils import issue_player_token
from tests.test_public_web import assign_mod, public_mod

from operator_api import event_read, event_update, events, resources
from participant_api import overview, participants

ROOT = Path(__file__).parent.parent


def load(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


quiz = load("access_quiz", ROOT / "src" / "forms_api" / "lambda_function.py")

ALL_TYPES = ["EMPAREJA2", "T1MER", "STACK", "BASKET", "DRIVE", "CROSS", "LETRAS", "RULETA", "IMPOSTOR"]
APPROVED = {gt: {("mobile", "web")} for gt in ALL_TYPES}


# ---------------- matrix and legacy resolution ----------------

def test_matrix_matches_approved_plan_and_frontend_contract():
    assert set(GAMES) == set(ALL_TYPES)
    for gt in ALL_TYPES:
        caps = capabilities(gt)
        allowed = {
            (pm, jc) for pm in ("master", "mobile") for jc in ("instagram", "web")
            if pm in caps["playModes"] and jc in caps["joinChannels"]
        }
        assert allowed == APPROVED[gt], gt


@pytest.mark.parametrize("gt", ALL_TYPES)
@pytest.mark.parametrize("pm", ["master", "mobile"])
@pytest.mark.parametrize("jc", ["instagram", "web"])
def test_validate_matrix(gt, pm, jc):
    if (pm, jc) in APPROVED[gt]:
        assert validate_game_access(gt, pm, jc) == {"playMode": pm, "joinChannel": jc}
    else:
        with pytest.raises(GameAccessError):
            validate_game_access(gt, pm, jc)


@pytest.mark.parametrize("pm,jc", [("desktop", "web"), ("mobile", "email"), (None, "web"), ("mobile", 1)])
def test_validate_rejects_unknown_values(pm, jc):
    with pytest.raises(GameAccessError):
        validate_game_access("EMPAREJA2", pm, jc)


@pytest.mark.parametrize("item", [
    {"gameType": "EMPAREJA2"},
    {"gameType": "EMPAREJA2", "joinChannel": "web"},
    {"gameType": "EMPAREJA2", "joinChannel": "instagram"},
    {"gameType": "T1MER", "joinChannel": "instagram"},
    {"gameType": "T1MER"},
    {"gameType": "T1MER", "joinChannel": "web", "playMode": "master"},
    {"gameType": "EMPAREJA2", "joinChannel": "instagram", "playMode": "mobile"},
    {"gameType": "STACK"},
    {"gameType": "STACK", "playMode": "tablet", "joinChannel": "email"},
    {"gameType": "LETRAS"},
])
def test_legacy_resolution(item):
    resolved = resolve_game_access(item)
    assert (resolved["playMode"], resolved["joinChannel"]) == ("mobile", "web")


def test_create_defaults_and_partial_update_merge():
    assert access_for_create("EMPAREJA2") == {"playMode": "mobile", "joinChannel": "web"}
    with pytest.raises(GameAccessError):
        access_for_create("T1MER", join_channel="instagram")
    legacy = {"gameType": "EMPAREJA2", "joinChannel": "instagram"}
    assert access_for_update(legacy, join_channel="web") == {"playMode": "mobile", "joinChannel": "web"}
    with pytest.raises(GameAccessError):
        access_for_update(legacy, play_mode="master")
    with pytest.raises(GameAccessError):
        access_for_update({"gameType": "STACK"}, play_mode="master")


# ---------------- operator CRUD ----------------

def operator_event(body, **query):
    return {
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": "owner"}}}},
        "body": json.dumps(body),
        "queryStringParameters": query,
    }


def _create(body, user=None):
    table = MagicMock()
    with patch.object(resources, "games_table", table), \
         patch.object(resources, "get_user", return_value=user or {}), \
         patch.object(resources, "is_user_pro", return_value=True), \
         patch.object(events, "_new_join_code", return_value="ABCDEF"), \
         patch.object(events, "_load_default_quiz_from_catalog", return_value=(None, None)):
        return events.create(operator_event(body)), table


def test_empareja2_creation_uses_original_style_even_with_legacy_private_default():
    user = {"empareja2StylesEnabled": True, "empareja2PackId": "a" * 32}
    with patch.object(resources, "CUSTOM_ASSETS_TABLE", "assets"), patch.object(resources, "USER_MEDIA_BUCKET", "bucket"), \
            patch.object(resources, "dynamodb") as dynamo:
        lookup = dynamo.Table.return_value.get_item
        response, table = _create({"gameType": "EMPAREJA2"}, user)
        assert response["statusCode"] == 201
        lookup.assert_not_called()
        item = table.put_item.call_args.kwargs["Item"]
        assert "visualScenario" not in item
        assert "empareja2PackId" not in item


def test_empareja2_private_style_is_owner_scoped_atomic_and_can_be_cleared():
    pack_id = "a" * 32
    def ref(letter):
        asset_id = letter * 32
        return {"id": asset_id, "key": f"custom-assets/committed/owner/{asset_id}/" + "f" * 64 + ".png"}
    pack = {"kind": "game-pack", "gameType": "EMPAREJA2", "scenario": ref("b"),
            "assets": {"card": {**ref("c"), "contentType": "image/png"}}}
    item = {"gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "EMPAREJA2", "configRevision": 4}
    table, dynamo = MagicMock(), MagicMock()
    table.get_item.return_value = {"Item": item}
    assets = dynamo.Table.return_value
    assets.get_item.return_value = {"Item": pack}
    with patch.object(resources, "games_table", table), patch.object(resources, "dynamodb", dynamo), \
            patch.object(resources, "CUSTOM_ASSETS_TABLE", "assets"), \
            patch.object(resources, "USER_MEDIA_BUCKET", "bucket"), \
            patch.object(resources, "get_user", return_value={"empareja2StylesEnabled": True}):
        select = operator_event({"gameId": "ABCDEF", "empareja2PackId": pack_id})
        assert event_update.update(select, 3)["statusCode"] == 412
        table.update_item.assert_not_called()
        assert event_update.update(select, 4)["statusCode"] == 200
        assets.get_item.assert_called_once_with(Key={"ownerId": "owner", "assetId": pack_id}, ConsistentRead=True)
        write = table.update_item.call_args.kwargs
        assert "configRevision = :expected" in write["ConditionExpression"]
        assert write["ExpressionAttributeValues"][":visualScenario"] == pack["scenario"]
        assert write["ExpressionAttributeValues"][":visualAssets"] == {"card": pack["assets"]["card"]}
        assert write["ExpressionAttributeValues"][":empareja2PackId"] == pack_id
        table.update_item.reset_mock()
        pack["scenario"]["key"] = pack["scenario"]["key"].replace("/owner/", "/other/")
        assert event_update.update(select, 4)["statusCode"] == 400
        table.update_item.assert_not_called()
        with patch.object(resources, "get_user", return_value={"empareja2StylesEnabled": False}):
            assert event_update.update(select, 4)["statusCode"] == 403
            assert event_update.update(operator_event({"gameId": "ABCDEF", "empareja2PackId": None}), 4)["statusCode"] == 200
        assert "REMOVE empareja2PackId, visualScenario, visualAssets" in table.update_item.call_args.kwargs["UpdateExpression"]


def test_empareja2_scene_and_elements_can_use_different_private_packs():
    scenario_pack_id, elements_pack_id = "a" * 32, "d" * 32

    def ref(letter):
        asset_id = letter * 32
        return {"id": asset_id, "key": f"custom-assets/committed/owner/{asset_id}/" + "f" * 64 + ".png"}

    scenario_pack = {"kind": "game-pack", "gameType": "EMPAREJA2", "scenario": ref("b"),
                     "assets": {"card": {**ref("c"), "contentType": "image/png"}}}
    elements_pack = {"kind": "game-pack", "gameType": "EMPAREJA2", "scenario": ref("e"),
                     "assets": {"card": {**ref("f"), "contentType": "image/png"}}}
    item = {"gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "EMPAREJA2", "configRevision": 4,
            "empareja2PackId": "9" * 32}
    games, dynamo = MagicMock(), MagicMock()
    games.get_item.return_value = {"Item": item}
    assets = dynamo.Table.return_value
    assets.get_item.side_effect = [{"Item": scenario_pack}, {"Item": elements_pack}]
    with patch.object(resources, "games_table", games), patch.object(resources, "dynamodb", dynamo), \
            patch.object(resources, "CUSTOM_ASSETS_TABLE", "assets"), \
            patch.object(resources, "USER_MEDIA_BUCKET", "bucket"), \
            patch.object(resources, "get_user", return_value={"empareja2StylesEnabled": True}):
        request = operator_event({
            "gameId": "ABCDEF",
            "empareja2ScenarioPackId": scenario_pack_id,
            "empareja2ElementsPackId": elements_pack_id,
        })
        assert event_update.update(request, 4)["statusCode"] == 200
    write = games.update_item.call_args.kwargs
    values = write["ExpressionAttributeValues"]
    assert values[":empareja2ScenarioPackId"] == scenario_pack_id
    assert values[":empareja2ElementsPackId"] == elements_pack_id
    assert values[":visualScenario"] == scenario_pack["scenario"]
    assert values[":visualAssets"] == {"card": elements_pack["assets"]["card"]}
    assert "REMOVE empareja2PackId" in write["UpdateExpression"]
    assert assets.get_item.call_count == 2


@pytest.mark.parametrize("game_type", ["EMPAREJA2", "LETRAS", "IMPOSTOR", "STACK", "CROSS", "RULETA", "BASKET", "DRIVE"])
def test_new_games_persist_playable_default_configuration(game_type):
    response, table = _create({"gameType": game_type})
    assert response["statusCode"] == 201
    assert isinstance(table.put_item.call_args.kwargs["Item"]["type"][game_type], dict)


def test_absent_legacy_stack_and_cross_configurations_have_defaults_but_invalid_configs_do_not():
    from stand_common.games.stack import rules as stack
    from stand_common.games.cross import rules as cross
    for rules, name in ((stack, "STACK"), (cross, "CROSS")):
        assert rules.game_config({"gameType": name}) == rules.DEFAULT_CONFIG
        with pytest.raises(ValueError):
            rules.game_config({"gameType": name, "type": {name: {}}})


def test_archived_configuration_is_readable_only_for_thumbnail_generation_by_owner():
    _, created = _create({"gameType": "T1MER"})
    item = {**created.put_item.call_args.kwargs["Item"], "archivedAt": "2026-01-01"}
    table = MagicMock()
    table.get_item.return_value = {"Item": item}
    with patch.object(resources, "games_table", table), \
            patch.object(event_read.event_runtime, "counts", return_value={"playerCount": 0, "validatedCount": 0}):
        assert event_read.get(operator_event({}, gameId=item["gameId"], configuration="true"))["statusCode"] == 404
        preview = operator_event({}, gameId=item["gameId"], configuration="true", thumbnailPreview="true")
        assert event_read.get(preview)["statusCode"] == 200
        item["deletionStartedAt"] = "2026-01-02"
        assert event_read.get(preview)["statusCode"] == 404


def test_style_is_stored_on_create_and_resolved_without_mutating_legacy_events():
    style = {"scenario": "workbench", "assets": "timer"}
    response, table = _create({"gameType": "T1MER"})
    assert response["statusCode"] == 201
    item = table.put_item.call_args.kwargs["Item"]
    assert item.pop("gameStyle") == style
    table.get_item.return_value = {"Item": item}
    with patch.object(resources, "games_table", table), patch.object(participants, "get_game", return_value=item), \
            patch.object(overview, "_client_appearance", return_value={}), patch.object(overview, "_t1mer_ranking", return_value=[]):
        operator = event_read.get(operator_event({}, gameId="ABCDEF", configuration="true"))
        public = overview.get_game_info({"queryStringParameters": {"gameId": "ABCDEF"}})
        assert json.loads(operator["body"])["gameStyle"] == json.loads(public["body"])["gameStyle"] == style
        table.update_item.assert_not_called()
        result = event_update.update(operator_event({"gameId": "ABCDEF", "showRaffleOnHome": False}), 0)
        assert result["statusCode"] == 200
        assert table.update_item.call_args.kwargs["ExpressionAttributeValues"][":style"] == style


def test_style_update_rejects_wrong_game_or_stale_revision_before_writing():
    table = MagicMock()
    table.get_item.return_value = {"Item": {
        "gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "BASKET", "configRevision": 4,
    }}
    with patch.object(resources, "games_table", table):
        invalid = operator_event({"gameId": "ABCDEF", "gameStyle": {"scenario": "casino", "assets": "wheel"}})
        assert event_update.update(invalid, 4)["statusCode"] == 400
        valid = operator_event({"gameId": "ABCDEF", "gameStyle": {"scenario": "arena", "assets": "ball-hoop"}})
        assert event_update.update(valid, 3)["statusCode"] == 412
        table.update_item.assert_not_called()
        assert event_update.update(valid, 4)["statusCode"] == 200
        table.update_item.assert_called_once()


def test_stale_custom_visuals_are_not_exposed_in_operator_or_public_reads():
    asset_id = "a" * 32
    key = f"custom-assets/committed/owner/{asset_id}/" + "b" * 64 + ".png"
    item = {"gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "T1MER", "configRevision": 4,
            "visualScenario": {"id": asset_id, "key": key},
            "visualAssets": {"device": {"id": asset_id, "key": key, "contentType": "model/gltf-binary"}}}
    table, dynamo, s3 = MagicMock(), MagicMock(), MagicMock()
    table.get_item.return_value = {"Item": item}
    asset_table = dynamo.Table.return_value
    asset_table.get_item.return_value = {"Item": {"contentType": "image/png", "key": key}}
    s3.generate_presigned_url.return_value = "https://signed"
    with patch.object(resources, "games_table", table), patch.object(resources, "dynamodb", dynamo), \
            patch.object(resources, "CUSTOM_ASSETS_TABLE", "assets"), \
            patch.object(resources, "USER_MEDIA_BUCKET", "bucket"), patch.object(resources, "prize_s3", s3), \
            patch.object(event_read.event_runtime, "counts", return_value={"playerCount": 0, "validatedCount": 0}):
        operator = event_read.get(operator_event({}, gameId="ABCDEF", configuration="true"))
        with patch.object(participants, "get_game", return_value=item), \
                patch.object(overview, "_client_appearance", return_value={}), \
                patch.object(overview, "_t1mer_ranking", return_value=[]), \
                patch.object(overview.boto3, "client", return_value=s3), \
                patch.dict("os.environ", {"USER_MEDIA_BUCKET": "bucket"}):
            public = overview.get_game_info({"queryStringParameters": {"gameId": "ABCDEF"}})
        for response in [operator, public]:
            value = json.loads(response["body"])
            assert "visualScenario" not in value and "visualAssets" not in value
        s3.generate_presigned_url.assert_not_called()
        table.update_item.assert_not_called()


@pytest.mark.parametrize("fields", [
    {"visualScenario": "a" * 32}, {"visualScenario": None},
    {"visualAssets": {"device": "a" * 32}}, {"visualAssets": {}},
])
def test_custom_visual_updates_are_rejected_without_writing_or_reading_the_asset_library(fields):
    item = {"gameId": "ABCDEF", "ownerUserId": "owner", "gameType": "T1MER", "configRevision": 4}
    games, dynamo = MagicMock(), MagicMock()
    games.get_item.return_value = {"Item": item}
    assets = dynamo.Table.return_value
    with patch.object(resources, "games_table", games), patch.object(resources, "dynamodb", dynamo), \
            patch.object(resources, "CUSTOM_ASSETS_TABLE", "assets"):
        response = event_update.update(operator_event({"gameId": "ABCDEF", **fields}), 4)
        assert response["statusCode"] == 400
        assert json.loads(response["body"])["error"] == "UnsupportedCustomVisuals"
        assets.get_item.assert_not_called()
        games.update_item.assert_not_called()


@pytest.mark.parametrize("body,expected", [
    ({"gameType": "EMPAREJA2", "playMode": "mobile", "joinChannel": "web"}, ("mobile", "web")),
    ({"gameType": "EMPAREJA2"}, ("mobile", "web")),
    ({"gameType": "STACK"}, ("mobile", "web")),
    ({"gameType": "BASKET"}, ("mobile", "web")),
    ({"gameType": "LETRAS"}, ("mobile", "web")),
])
def test_create_persists_both_fields(body, expected):
    response, table = _create(body)
    assert response["statusCode"] == 201
    item = table.put_item.call_args.kwargs["Item"]
    assert (item["playMode"], item["joinChannel"]) == expected
    created = json.loads(response["body"])["game"]
    assert (created["playMode"], created["joinChannel"]) == expected
    assert created["showRaffleOnHome"] is True


@pytest.mark.parametrize("show", [True, False])
def test_home_raffle_visibility_create_and_read(show):
    response, table = _create({"gameType": "T1MER", "showRaffleOnHome": show})
    assert response["statusCode"] == 201
    item = table.put_item.call_args.kwargs["Item"]
    assert event_read._public_game_shape(item)["showRaffleOnHome"] is show
    assert event_read._public_game_shape({"gameType": "T1MER"})["showRaffleOnHome"] is True


def test_basket_creation_persists_fixed_v1_configuration_and_access():
    from stand_common.games.basket.rules import BASKET_CONFIG
    response, table = _create({"gameType": "BASKET"})
    assert response["statusCode"] == 201
    item = table.put_item.call_args.kwargs["Item"]
    assert item["type"]["BASKET"] == BASKET_CONFIG
    assert item["requiresValidation"] is False
    assert item["participantFields"] == event_update.normalize_participant_fields("BASKET", None)
    assert (item["playMode"], item["joinChannel"]) == ("mobile", "web")


@pytest.mark.parametrize("show", [True, False])
def test_home_raffle_visibility_can_be_updated_alone(show):
    table = MagicMock()
    table.get_item.return_value = {"Item": {"gameId": "ABCDEF", "gameType": "T1MER", "ownerUserId": "owner"}}
    with patch.object(resources, "games_table", table):
        response = event_update.update(operator_event({"gameId": "ABCDEF", "showRaffleOnHome": show}))
    assert response["statusCode"] == 200
    write = table.update_item.call_args.kwargs
    assert write["ExpressionAttributeValues"][":show"] is show
    assert "ownerUserId = :owner" in write["ConditionExpression"]


@pytest.mark.parametrize("show", [None, "false", 0, 1, []])
def test_home_raffle_visibility_rejects_non_booleans(show):
    response, table = _create({"gameType": "T1MER", "showRaffleOnHome": show})
    assert response["statusCode"] == 400
    table.put_item.assert_not_called()
    with patch.object(resources, "games_table", table):
        response = event_update.update(operator_event({"gameId": "ABCDEF", "showRaffleOnHome": show}))
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()


def test_home_raffle_visibility_rejects_other_owner():
    table = MagicMock()
    table.get_item.return_value = {"Item": {"gameId": "ABCDEF", "gameType": "T1MER", "ownerUserId": "someone-else"}}
    with patch.object(resources, "games_table", table):
        response = event_update.update(operator_event({"gameId": "ABCDEF", "showRaffleOnHome": False}))
    assert response["statusCode"] == 403
    table.update_item.assert_not_called()


@pytest.mark.parametrize("body", [
    {"gameType": "STACK", "playMode": "master"},
    {"gameType": "EMPAREJA2", "joinChannel": "instagram"},
    {"gameType": "LETRAS", "joinChannel": "instagram"},
    {"gameType": "EMPAREJA2", "playMode": "tablet"},
    {"gameType": "EMPAREJA2", "joinChannel": None},
])
def test_create_rejects_invalid_without_write(body):
    response, table = _create(body)
    assert response["statusCode"] == 400
    table.put_item.assert_not_called()


def test_get_returns_resolved_fields_for_legacy_games():
    table = MagicMock()
    legacy = {
        "gameId": "ABCDEF", "gameType": "T1MER", "ownerUserId": "owner",
        "playMode": "master", "joinChannel": "unsupported",
    }
    other = {"gameId": "QWERTY", "gameType": "RULETA", "ownerUserId": "owner"}
    table.get_item.return_value = {"Item": legacy}
    table.query.return_value = {"Items": [legacy, other]}
    with patch.object(resources, "games_table", table):
        one = json.loads(event_read.get(operator_event({}, gameId="ABCDEF"))["body"])["game"]
        listed = json.loads(event_read.get(operator_event({}))["body"])["items"]
    assert (one["playMode"], one["joinChannel"]) == ("mobile", "web")
    assert [(g["playMode"], g["joinChannel"]) for g in listed] == [("mobile", "web")] * 2


def test_put_persists_both_fields_in_one_conditional_write():
    table = MagicMock()
    stored = {"gameId": "ABCDEF", "gameType": "EMPAREJA2", "ownerUserId": "owner", "joinChannel": "web"}
    table.get_item.return_value = {"Item": stored}
    with patch.object(resources, "games_table", table):
        response = event_update.update(operator_event({"gameId": "ABCDEF", "playMode": "mobile", "joinChannel": "web"}))
    assert response["statusCode"] == 200
    assert table.update_item.call_count == 1
    write = table.update_item.call_args.kwargs
    assert "playMode = :pm, joinChannel = :jc" in write["UpdateExpression"]
    values = write["ExpressionAttributeValues"]
    assert (values[":pm"], values[":jc"]) == ("mobile", "web")
    assert "ownerUserId = :owner" in write["ConditionExpression"]


def test_put_channel_only_on_legacy_game_persists_both():
    table = MagicMock()
    table.get_item.return_value = {"Item": {"gameId": "ABCDEF", "gameType": "T1MER", "ownerUserId": "owner"}}
    with patch.object(resources, "games_table", table):
        assert event_update.update(operator_event({"gameId": "ABCDEF", "joinChannel": "web"}))["statusCode"] == 200
    values = table.update_item.call_args.kwargs["ExpressionAttributeValues"]
    assert (values[":pm"], values[":jc"]) == ("mobile", "web")


@pytest.mark.parametrize("meta,updates", [
    ({"gameType": "LETRAS"}, {"joinChannel": "instagram", "isActive": False}),
    ({"gameType": "STACK", "type": {"STACK": deepcopy(DEFAULT_CONFIG)}},
     {"playMode": "master", "settings": {"stack": {"initialSpeed": 3}}}),
    ({"gameType": "EMPAREJA2"}, {"playMode": "phone", "participantFields": {"email": {"required": True}}}),
    ({"gameType": "EMPAREJA2"}, {"playMode": "master", "participantFields": "bad"}),
])
def test_put_invalid_access_rejected_before_any_write(meta, updates):
    table = MagicMock()
    table.get_item.return_value = {"Item": {"gameId": "ABCDEF", "ownerUserId": "owner", **meta}}
    with patch.object(resources, "games_table", table):
        response = event_update.update(operator_event({"gameId": "ABCDEF", **updates}))
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()


@pytest.mark.parametrize("access", [
    {"playMode": "master"},
    {"joinChannel": "instagram"},
    {"playMode": "mobile", "joinChannel": "instagram"},
    {"playMode": None},
    {"joinChannel": None},
])
def test_put_rejects_explicit_unsupported_access_values(access):
    table = MagicMock()
    table.get_item.return_value = {"Item": {
        "gameId": "ABCDEF", "gameType": "EMPAREJA2", "ownerUserId": "owner",
    }}
    with patch.object(resources, "games_table", table):
        response = event_update.update(operator_event({"gameId": "ABCDEF", **access}))
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()


ACCESS_SECRET = "test-only-personal-access-key-32-characters"


def mobile_meta(gt="T1MER", **extra):
    return {"gameId": "ABCDEF", "gameType": gt, "isActive": True,
            "playMode": "mobile", "joinChannel": "instagram", **extra}


def ig_player(gt="T1MER", **extra):
    blob = ({"characterId": 1, "characterName": "Alice", "partnerCharacterName": "Bob"}
            if gt == "EMPAREJA2" else {})
    return {"gameId": "ABCDEF", "playerId": 7, "instagramPSID": "psid7",
            "instagramUsername": "@player", "validationCode": 1234, "validated": False,
            "type": {gt: blob}, **extra}


def post_event(path, body):
    token = body.pop("playerToken", "")
    return {"rawPath": path, "requestContext": {"http": {"method": "GET" if path.endswith("/me") else "POST"}},
            "headers": {"authorization": "Bearer " + token}, "body": json.dumps(body)}


def test_post_player_supports_session_recovery_without_query_credentials():
    table = MagicMock()
    table.get_item.return_value = {"Item": ig_player()}
    token = issue_player_token("ABCDEF", 7, ACCESS_SECRET)
    with patch.object(participants, "PLAYER_TOKEN_SECRET", ACCESS_SECRET), \
         patch.object(participants, "gp_table", table), \
         patch.object(participants, "get_game", return_value=mobile_meta()):
        result = public_mod.lambda_handler(post_event("/v2/public/events/ABCDEF/me", {
            "gameId": "ABCDEF", "playerToken": token}), None)
    assert result["statusCode"] == 200
    assert json.loads(result["body"])["assignment"]["playerId"] == 7


def test_personal_access_endpoint_is_removed():
    result = public_mod.lambda_handler(post_event("/v2/public/access", {
        "gameId": "ABCDEF", "accessToken": "retired-token",
    }), None)
    assert result["statusCode"] == 404


@pytest.mark.parametrize("payload", [
    {"game_id": "ABCDEF", "psid": "psid7", "username_at": "@player"},
    {"source": "instagram", "game_id": "ABCDEF", "psid": "psid7"},
])
def test_assignment_rejects_non_web_enrollment(payload):
    with patch.object(assign_mod, "_put_verified_player") as create:
        result = assign_mod.enroll(payload)
    assert result == {"ok": False, "reason": "unsupported_source"}
    create.assert_not_called()


@pytest.mark.parametrize("kind,event", [
    ("quiz_start", {"kind": "quiz_start", "gameId": "ABCDEF", "psid": ["psid7"]}),
    ("quiz_answer", {"kind": "quiz_answer", "psid": "psid7", "quizPayload": "q1_yes"}),
])
def test_instagram_quiz_events_are_disconnected(kind, event):
    with patch.object(quiz.gp_table, "update_item") as update:
        result = quiz.lambda_handler(event, None)
    assert result["statusCode"] == 404
    update.assert_not_called()


def test_stored_master_mode_still_allows_mobile_gameplay_actions():
    token = issue_player_token("ABCDEF", 7, ACCESS_SECRET)
    with patch.object(participants, "PLAYER_TOKEN_SECRET", ACCESS_SECRET), \
         patch.object(participants, "get_player", return_value=ig_player()), \
         patch.object(participants, "get_game", return_value=mobile_meta(playMode="master")) as get_game, \
         patch.object(validation, "validate", return_value={"ok": True}) as validate, \
         patch.object(scoring, "submit", return_value={"ok": True}) as score:
        for path, extra in [("validate", {"codes": ["1234", "4321"]}), ("score", {"timer": "10.0", "score": 0})]:
            get_game.return_value = mobile_meta("EMPAREJA2" if path == "validate" else "T1MER", playMode="master")
            result = public_mod.lambda_handler(post_event(f"/v2/public/events/ABCDEF/me/play/{path}", {
                "gameId": "ABCDEF", "playerToken": token, **extra}), None)
            assert result["statusCode"] == 200
    validate.assert_called_once()
    score.assert_called_once()




@pytest.mark.parametrize("gt", ["EMPAREJA2", "T1MER", "STACK"])
@pytest.mark.parametrize("jc", ["instagram", "web"])
def test_public_metadata_normalizes_legacy_access_and_uses_web_join_target(gt, jc):
    meta = mobile_meta(gt, joinChannel=jc, type={"STACK": deepcopy(DEFAULT_CONFIG)})
    with patch.object(participants, "get_game", return_value=meta), \
         patch.object(overview, "_t1mer_ranking", return_value=[]), \
         patch.object(overview, "stack_ranking", return_value={"results": []}):
        response = overview.get_game_info({"queryStringParameters": {"gameId": "ABCDEF"}})
    assert response["statusCode"] == 200
    data = json.loads(response["body"])
    assert data["playMode"] == "mobile" and data["joinChannel"] == "web"
    assert data["joinUrl"] == "/play/ABCDEF"


@pytest.mark.parametrize("gt", ["EMPAREJA2", "T1MER"])
@pytest.mark.parametrize("pm", ["master", "mobile"])
def test_web_registration_normalizes_old_game_modes(gt, pm, verified_web_assignment):
    player = ig_player(gt)
    with patch.object(assign_mod, "_get_game_meta", return_value={
            **mobile_meta(gt, playMode=pm, joinChannel="web"), "ownerUserId": "owner",
    }), \
         patch.object(assign_mod, "_find_verified_player", return_value=None), \
         patch.object(assign_mod.event_runtime, "read", return_value={"lastPlayerId": 6}), \
         patch.object(assign_mod, "_put_verified_player", return_value="created") as create, \
         patch.dict(assign_mod.GAMES, {gt: replace(assign_mod.GAMES[gt], assign=lambda ctx: {"type": player["type"]})}):
        result = assign_mod._handle_web_assign({
            "source": "web", "game_id": "ABCDEF", "email": "player@example.test", "username": "Player",
            "phone": "+34612345678",
        })
    assert result["ok"]
    assert result["assignment"]["validationCode"]
    assert result["assignment"]["playerId"] == 7
    assert result["playerToken"]
    create.assert_called_once()
    assert create.call_args.args[2]["username"] == "Player"
    assert "instagramPSID" not in create.call_args.args[2]
