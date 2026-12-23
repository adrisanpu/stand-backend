"""One-time replacement of both Home layouts in development. No backups."""
import argparse
import hashlib
import json
import sys
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "layers" / "stand_common" / "python"))
from stand_common import home_canvas


def candidates(table):
    options = {
        "ConsistentRead": True,
        "ProjectionExpression": "gameId, ownerUserId, homeRevision, homeTemplateVersion, "
                                "deletedAt, deletionStartedAt, archivedAt, isActive, lifecycleState",
    }
    while True:
        page = table.scan(**options)
        for item in page["Items"]:
            if ("deletedAt" not in item and "deletionStartedAt" not in item
                    and item.get("homeTemplateVersion", 0) < home_canvas.TEMPLATE_VERSION):
                yield item
        if not page.get("LastEvaluatedKey"):
            return
        options["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def replace(table, item, canvas):
    values = {
        ":owner": item["ownerUserId"], ":version": home_canvas.TEMPLATE_VERSION,
        ":canvas": canvas, ":revision": home_canvas.next_revision(canvas),
    }
    condition = ("ownerUserId = :owner AND attribute_not_exists(deletedAt) "
                 "AND attribute_not_exists(deletionStartedAt) "
                 "AND (attribute_not_exists(homeTemplateVersion) OR homeTemplateVersion < :version)")
    if "homeRevision" in item:
        condition += " AND homeRevision = :previous"
        values[":previous"] = item["homeRevision"]
    else:
        condition += " AND attribute_not_exists(homeRevision)"
    table.update_item(
        Key={"gameId": item["gameId"]},
        UpdateExpression="SET homeCanvas = :canvas, homeRevision = :revision, homeTemplateVersion = :version",
        ConditionExpression=condition, ExpressionAttributeValues=values,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account", required=True)
    parser.add_argument("--apply", metavar="REVIEW_DIGEST", help="Digest from a reviewed dry run")
    args = parser.parse_args()
    session = boto3.Session(region_name="us-east-1")
    table = session.resource("dynamodb").Table("stand-dev-events")
    if table.table_arn != f"arn:aws:dynamodb:us-east-1:{args.account}:table/stand-dev-events":
        parser.error("Unexpected account, region or table")
    canvas = home_canvas.validate(home_canvas.initial())
    rows = sorted(candidates(table), key=lambda row: row["gameId"])
    review = json.dumps([table.table_arn, canvas, rows], sort_keys=True, default=str)
    digest = hashlib.sha256(review.encode()).hexdigest()
    print(json.dumps({"table": table.table_arn, "pending": len(rows), "review": digest,
                      "owners": len({row["ownerUserId"] for row in rows}),
                      "archived": sum("archivedAt" in row for row in rows),
                      "inactive": sum(row.get("isActive") is False for row in rows)}))
    if args.apply is None:
        return
    if args.apply != digest:
        parser.error("Scope changed; review a fresh dry run")
    failures = 0
    for row in rows:
        try:
            replace(table, row, canvas)
        except ClientError as exc:
            failures += 1
            print(row["gameId"], exc.response["Error"]["Code"], file=sys.stderr)
    print(json.dumps({"replaced": len(rows) - failures, "failed": failures}))
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
