from unittest.mock import MagicMock

from scripts.migrate_home_demo import candidates, replace
from stand_common import home_canvas


def test_scans_all_owners_including_archived_and_closed_but_not_deleted_or_already_updated():
    table = MagicMock()
    table.scan.side_effect = [
        {"Items": [{"gameId": "a", "archivedAt": "then"}, {"gameId": "b", "deletedAt": "then"}],
         "LastEvaluatedKey": {"gameId": "b"}},
        {"Items": [{"gameId": "c", "isActive": False}, {"gameId": "d", "deletionStartedAt": "now"},
                   {"gameId": "e", "homeTemplateVersion": home_canvas.TEMPLATE_VERSION},
                   {"gameId": "f", "homeTemplateVersion": 1}]},
    ]
    assert [row["gameId"] for row in candidates(table)] == ["a", "c", "f"]
    assert table.scan.call_args.kwargs["ExclusiveStartKey"] == {"gameId": "b"}
    table.update_item.assert_not_called()


def test_only_replaces_home_with_owner_revision_and_one_time_guards():
    table = MagicMock()
    item = {"gameId": "a", "ownerUserId": "owner"}
    replace(table, item, home_canvas.initial())
    assert "attribute_not_exists(homeRevision)" in table.update_item.call_args.kwargs["ConditionExpression"]
    replace(table, {**item, "homeRevision": "saved"}, home_canvas.initial())
    request = table.update_item.call_args.kwargs
    for guard in ("ownerUserId = :owner", "homeRevision = :previous", "homeTemplateVersion < :version",
                  "attribute_not_exists(deletionStartedAt)", "attribute_not_exists(deletedAt)"):
        assert guard in request["ConditionExpression"]
    assert request["ExpressionAttributeValues"][":previous"] == "saved"
    assert request["ExpressionAttributeValues"][":revision"] != "saved"
    assert request["UpdateExpression"] == "SET homeCanvas = :canvas, homeRevision = :revision, homeTemplateVersion = :version"
