import importlib.util
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

spec = importlib.util.spec_from_file_location(
    "remove_custom_visuals_dev", Path(__file__).parents[1] / "scripts" / "remove_custom_visuals_dev.py")
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def test_cleaning_preserves_private_libraries_original_variants_and_prize_rules():
    row = {
        "gameId": "g", "gameType": "STACK", "configRevision": Decimal(4), "rewardRevision": Decimal(2),
        "visualScenario": {"id": "scene"}, "visualAssets": {"piece": {"id": "piece"}},
        "type": {"STACK": {"skin": "pizza", "scenario": "baklava", "initialSpeed": 1}},
        "rewardProgram": {"rules": [{"id": "rule", "quantity": 3}], "catalog": [{
            "id": "cup", "name": "Cup", "modelId": "entrada", "stockTotal": 20,
            "visualAsset": {"id": "cup"}, "previewAsset": {"id": "png"},
        }]},
        "formConfig": {"custom": {"visualAsset": "user text"}},
        "sharedPrizeCatalog": [{"id": "private", "imageKey": "prizes/original.png", "name": "Original"}],
        "privatePairs": [{"id": "PRIVATE#1", "characters": [{"name": "A", "imageKey": "empareja2/a.png"}]}],
    }
    clean = mod.clean_row(row)
    assert "visualScenario" not in clean and "visualAssets" not in clean
    assert clean["type"] == row["type"]
    assert clean["privatePairs"] == row["privatePairs"]
    assert clean["formConfig"] == row["formConfig"]
    assert clean["sharedPrizeCatalog"] == row["sharedPrizeCatalog"]
    assert clean["rewardProgram"]["rules"] == row["rewardProgram"]["rules"]
    assert clean["rewardProgram"]["catalog"] == [
        {"id": "cup", "name": "Cup", "modelId": "entrada", "stockTotal": 20}]
    assert clean["configRevision"] == 5 and clean["rewardRevision"] == 3
    assert "visualAsset" in row["rewardProgram"]["catalog"][0]
    assert mod.clean_row(clean) == clean


def test_cleaning_removes_award_snapshots_without_resetting_delivery_state():
    row = {"id": "award", "state": "delivered", "prize": {
        "name": "Cup", "sharedPrizeId": "private", "modelId": "chupito",
        "visualAsset": {"id": "a"}, "previewAsset": {"id": "b"}}}
    assert mod.clean_row(row) == {"id": "award", "state": "delivered", "prize": {
        "name": "Cup", "sharedPrizeId": "private", "modelId": "chupito"}}


def test_scan_continues_across_empty_pages():
    table = MagicMock()
    table.scan.side_effect = [
        {"Items": [], "LastEvaluatedKey": {"id": "next"}}, {"Items": [{"id": "last"}]}]
    assert list(mod.scan(table)) == [{"id": "last"}]
    assert table.scan.call_args.kwargs["ExclusiveStartKey"] == {"id": "next"}


@pytest.mark.parametrize("account,region", [("prod", mod.REGION), ("dev", "eu-west-1")])
def test_discovery_rejects_wrong_account_or_region_before_reading_data(account, region):
    session = MagicMock(region_name=region)
    session.client.return_value.get_caller_identity.return_value = {"Account": "dev"}
    with pytest.raises(ValueError, match="account or region"):
        mod.discover(session, account)
    session.resource.assert_not_called()


def test_discovery_rejects_prod_stack():
    session = MagicMock(region_name=mod.REGION)
    client = session.client.return_value
    client.get_caller_identity.return_value = {"Account": "account"}
    client.describe_stacks.return_value = {"Stacks": [{
        "StackId": "arn:aws:cloudformation:us-east-1:account:stack/stand-backend-prod/id",
        "Parameters": [{"ParameterKey": "Environment", "ParameterValue": "prod"}]}]}
    with pytest.raises(ValueError, match="stack or environment"):
        mod.discover(session, "account")
    session.resource.assert_not_called()


def test_conditional_update_only_touches_changed_fields_and_propagates_conflicts():
    table = MagicMock()
    table.key_schema = [{"AttributeName": "gameId"}]
    table.update_item.side_effect = ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "UpdateItem")
    before = {"gameId": "g", "gameType": "STACK", "visualAssets": {"piece": {"id": "a"}}, "stock": 5}
    with pytest.raises(ClientError):
        mod.update_row(table, before, mod.clean_row(before))
    request = table.update_item.call_args.kwargs
    assert request["Key"] == {"gameId": "g"}
    assert set(request["ExpressionAttributeNames"].values()) == {"gameId", "visualAssets", "configRevision"}
    assert "attribute_not_exists" in request["ConditionExpression"]


def test_apply_refuses_changed_inventory_or_active_writers_without_deleting(monkeypatch):
    session = MagicMock()
    scope = {"writersConfigured": False}
    plan = {"scope": scope, "changes": [], "records": [], "objects": []}
    monkeypatch.setattr(mod, "discover", lambda *_: scope)
    monkeypatch.setattr(mod, "inventory", lambda *_: {**plan, "objects": [{"Key": "new"}]})
    with pytest.raises(ValueError, match="Data changed"):
        mod.apply(session, "account", plan, mod.digest(plan))
    scope["writersConfigured"] = True
    with pytest.raises(ValueError, match="writers"):
        mod.apply(session, "account", plan, mod.digest(plan))
    session.resource.assert_not_called()
    session.client.assert_not_called()


def test_failed_reference_removal_prevents_all_file_and_library_deletions(monkeypatch):
    session = MagicMock()
    table = session.resource.return_value.Table.return_value
    table.key_schema = [{"AttributeName": "gameId"}]
    table.update_item.side_effect = RuntimeError("conflict")
    before = {"gameId": "g", "visualAssets": {}}
    plan = {"scope": {"writersConfigured": False}, "changes": [{
        "table": "events", "before": before, "after": mod.clean_row(before)}],
        "records": [], "objects": [{"Key": "custom-assets/staged/owner/file.png"}]}
    monkeypatch.setattr(mod, "discover", lambda *_: plan["scope"])
    monkeypatch.setattr(mod, "inventory", lambda *_: plan)
    with pytest.raises(RuntimeError, match="conflict"):
        mod.apply(session, "account", plan, mod.digest(plan))
    table.delete_item.assert_not_called()
    session.client.return_value.delete_object.assert_not_called()


def test_version_inventory_includes_versions_and_delete_markers_only_in_custom_prefixes():
    session = MagicMock()
    s3 = session.client.return_value
    s3.get_bucket_versioning.return_value = {"Status": "Suspended"}
    key = "custom-assets/committed/owner/id/model.glb"
    s3.get_paginator.return_value.paginate.side_effect = [
        {}, [{"Versions": [{"Key": key, "VersionId": "v1"}],
              "DeleteMarkers": [{"Key": key, "VersionId": "marker"}]}]]
    scope = {"tables": {}, "bucket": "stand-dev-user-media-account"}
    plan = mod.inventory(session, scope)
    assert plan["objects"] == [{"Key": key, "VersionId": "marker"}, {"Key": key, "VersionId": "v1"}]
    assert [call.kwargs["Prefix"] for call in s3.get_paginator.return_value.paginate.call_args_list] == list(mod.PREFIXES)


def test_apply_removes_references_then_records_then_exact_object_versions(monkeypatch):
    session = MagicMock()
    events, assets, s3 = MagicMock(), MagicMock(), session.client.return_value
    events.key_schema = [{"AttributeName": "gameId"}]
    assets.key_schema = [{"AttributeName": "ownerId"}, {"AttributeName": "assetId"}]
    session.resource.return_value.Table.side_effect = lambda name: {"events": events, "assets": assets}[name]
    order = MagicMock()
    order.attach_mock(events.update_item, "clear")
    order.attach_mock(assets.delete_item, "remove_record")
    order.attach_mock(s3.delete_object, "remove_file")
    scope = {"writersConfigured": False, "bucket": "stand-dev-user-media-account"}
    before = {"gameId": "g", "visualAssets": {"piece": {"id": "a"}}}
    plan = {"scope": scope, "changes": [{
        "table": "events", "before": before, "after": mod.clean_row(before)}],
        "records": [{"table": "assets", "before": {"ownerId": "owner", "assetId": "a"}}],
        "objects": [{"Key": "custom-assets/committed/owner/a/model.glb", "VersionId": "version"}]}
    empty = {**plan, "changes": [], "records": [], "objects": []}
    monkeypatch.setattr(mod, "discover", lambda *_: scope)
    inventory = MagicMock(side_effect=[plan, {**plan, "changes": []}, empty])
    monkeypatch.setattr(mod, "inventory", inventory)
    assert mod.apply(session, "account", plan, mod.digest(plan)) == {"rows": 0, "records": 0, "objects": 0}
    assert [call[0] for call in order.mock_calls] == ["clear", "remove_record", "remove_file"]
    s3.delete_object.assert_called_once_with(
        Bucket=scope["bucket"], Key=plan["objects"][0]["Key"], VersionId="version")
