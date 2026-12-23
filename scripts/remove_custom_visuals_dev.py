"""Remove external visual references and their files from AWS dev only."""
import argparse
import hashlib
import json

import boto3
from botocore.exceptions import ClientError

REGION = "us-east-1"
STACK = "stand-backend-dev"
EXTERNAL_FIELDS = {"visualScenario", "visualAssets", "visualAsset", "previewAsset",
                   "visualAssetId", "previewAssetId"}
SNAPSHOTS = {"prizeCatalog", "rewardProgram", "sharedPrizeCatalog", "prize", "prizes",
             "rewardSummary", "awards", "payload", "program", "prizeProgram", "type"}
PREFIXES = ("custom-assets/staged/", "custom-assets/committed/")
DATA_TABLES = {"StandEventsV2", "StandPlayersV2", "StandAwardsV2", "StandRewardTasksV2",
               "StandRuntimeV2", "StandPrizeInventoryTable", "StandProdUserTable", "CustomAssetsTable"}


def scrub(value):
    if isinstance(value, dict):
        return {key: scrub(child) for key, child in value.items() if key not in EXTERNAL_FIELDS}
    if isinstance(value, list):
        return [scrub(child) for child in value]
    return value


def clean_row(row):
    result = {key: scrub(value) if key in SNAPSHOTS else value
              for key, value in row.items() if key not in EXTERNAL_FIELDS}
    if result == row:
        return result
    revisions = set()
    if "gameType" in row and "gameId" in row and "playerId" not in row:
        revisions.add("configRevision")
    if result.get("rewardProgram") != row.get("rewardProgram"):
        revisions.add("rewardRevision")
    if result.get("sharedPrizeCatalog") != row.get("sharedPrizeCatalog"):
        revisions.add("sharedPrizeCatalogRevision")
    for field in revisions:
        previous = row.get(field, 0)
        if isinstance(previous, bool) or previous != int(previous) or previous < 0:
            raise ValueError(f"Invalid revision: {field}")
        result[field] = previous + 1
    return result


def discover(session, account):
    if session.region_name != REGION or session.client("sts").get_caller_identity()["Account"] != account:
        raise ValueError("Unexpected AWS account or region")
    cf = session.client("cloudformation")
    stack = cf.describe_stacks(StackName=STACK)["Stacks"][0]
    if (not stack["StackId"].startswith(f"arn:aws:cloudformation:{REGION}:{account}:stack/{STACK}/")
            or {p["ParameterKey"]: p["ParameterValue"] for p in stack.get("Parameters", [])}.get("Environment") != "dev"):
        raise ValueError("Unexpected stack or environment")
    resources = {}
    for page in cf.get_paginator("list_stack_resources").paginate(StackName=STACK):
        for resource in page["StackResourceSummaries"]:
            if resource["ResourceType"] in {"AWS::DynamoDB::Table", "AWS::S3::Bucket", "AWS::Lambda::Function"}:
                resources[resource["LogicalResourceId"]] = resource
    bucket = resources["UserMediaBucket"]["PhysicalResourceId"]
    if bucket != f"stand-dev-user-media-{account}":
        raise ValueError("Unexpected media bucket")
    tables = {}
    for logical, resource in resources.items():
        if resource["ResourceType"] != "AWS::DynamoDB::Table" or logical not in DATA_TABLES:
            continue
        name = resource["PhysicalResourceId"]
        if logical != "CustomAssetsTable" and not name.startswith("stand-dev-"):
            raise ValueError("Unexpected table outside dev")
        tables[logical] = name
    media = resources["StandMediaApi"]["PhysicalResourceId"]
    if media != "stand-dev-media-api":
        raise ValueError("Unexpected media function")
    writer_table = session.client("lambda").get_function_configuration(FunctionName=media).get(
        "Environment", {}).get("Variables", {}).get("CUSTOM_ASSETS_TABLE")
    return {"stack": stack["StackId"], "bucket": bucket, "tables": tables,
            "writersConfigured": bool(writer_table)}


def scan(table):
    options = {"ConsistentRead": True}
    while True:
        page = table.scan(**options)
        yield from page.get("Items", [])
        if not page.get("LastEvaluatedKey"):
            return
        options["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def inventory(session, scope):
    dynamo, s3 = session.resource("dynamodb"), session.client("s3")
    changes, records, objects = [], [], []
    for logical, name in sorted(scope["tables"].items()):
        table = dynamo.Table(name)
        for row in scan(table):
            if logical == "CustomAssetsTable":
                records.append({"table": name, "before": row})
            else:
                after = clean_row(row)
                if after != row:
                    changes.append({"table": name, "before": row, "after": after})
    versioned = s3.get_bucket_versioning(Bucket=scope["bucket"]).get("Status") in {"Enabled", "Suspended"}
    for prefix in PREFIXES:
        if versioned:
            pages = s3.get_paginator("list_object_versions").paginate(Bucket=scope["bucket"], Prefix=prefix)
            for page in pages:
                for obj in [*page.get("Versions", []), *page.get("DeleteMarkers", [])]:
                    objects.append({"Key": obj["Key"], "VersionId": obj["VersionId"]})
        else:
            pages = s3.get_paginator("list_objects_v2").paginate(Bucket=scope["bucket"], Prefix=prefix)
            for page in pages:
                for obj in page.get("Contents", []):
                    objects.append({"Key": obj["Key"], "ETag": obj["ETag"]})
    if any(not obj["Key"].startswith(PREFIXES) for obj in objects):
        raise ValueError("Object outside the external visual prefixes")
    return {
        "scope": scope, "changes": sorted(changes, key=lambda x: json.dumps(x, sort_keys=True, default=str)),
        "records": sorted(records, key=lambda x: json.dumps(x, sort_keys=True, default=str)),
        "objects": sorted(objects, key=lambda x: (x["Key"], x.get("VersionId", ""))),
    }


def digest(plan):
    return hashlib.sha256(json.dumps(plan, sort_keys=True, default=str).encode()).hexdigest()


def summary(plan):
    return {"rows": len(plan["changes"]), "records": len(plan["records"]), "objects": len(plan["objects"])}


def key_for(table, row):
    return {entry["AttributeName"]: row[entry["AttributeName"]] for entry in table.key_schema}


def update_row(table, before, after):
    fields = sorted(key for key in before.keys() | after.keys()
                    if key not in before or key not in after or before[key] != after[key])
    names = {"#pk": table.key_schema[0]["AttributeName"]}
    values, conditions, assignments, removals = {}, ["attribute_exists(#pk)"], [], []
    for index, field in enumerate(fields):
        name, old, new = f"#f{index}", f":old{index}", f":new{index}"
        names[name] = field
        if field in before:
            conditions.append(f"{name} = {old}")
            values[old] = before[field]
        else:
            conditions.append(f"attribute_not_exists({name})")
        if field in after:
            assignments.append(f"{name} = {new}")
            values[new] = after[field]
        else:
            removals.append(name)
    expression = ("SET " + ", ".join(assignments) if assignments else "")
    if removals:
        expression += " REMOVE " + ", ".join(removals)
    table.update_item(
        Key=key_for(table, before), UpdateExpression=expression.strip(),
        ConditionExpression=" AND ".join(conditions),
        ExpressionAttributeNames=names, ExpressionAttributeValues=values,
    )


def apply(session, account, plan, reviewed_digest):
    if digest(plan) != reviewed_digest:
        raise ValueError("Scope changed; review a fresh inventory")
    scope = discover(session, account)
    if scope != plan["scope"] or scope["writersConfigured"]:
        raise ValueError("Scope changed or external visual writers may still be active; no files deleted")
    if digest(inventory(session, scope)) != reviewed_digest:
        raise ValueError("Data changed; review a fresh inventory")
    dynamo, s3 = session.resource("dynamodb"), session.client("s3")
    for change in plan["changes"]:
        update_row(dynamo.Table(change["table"]), change["before"], change["after"])
    remaining = inventory(session, scope)
    if remaining["changes"]:
        raise RuntimeError("Visual references remain; no files deleted")
    if remaining["records"] != plan["records"] or remaining["objects"] != plan["objects"]:
        raise RuntimeError("Asset inventory changed; no files deleted")
    for record in plan["records"]:
        table, before = dynamo.Table(record["table"]), record["before"]
        fields = sorted(before)
        table.delete_item(
            Key=key_for(table, before),
            ConditionExpression=" AND ".join(f"#f{i} = :v{i}" for i in range(len(fields))),
            ExpressionAttributeNames={f"#f{i}": name for i, name in enumerate(fields)},
            ExpressionAttributeValues={f":v{i}": before[name] for i, name in enumerate(fields)},
        )
    for obj in plan["objects"]:
        s3.delete_object(Bucket=scope["bucket"], **{key: value for key, value in obj.items() if key != "ETag"})
    result = inventory(session, discover(session, account))
    if any(summary(result).values()):
        raise RuntimeError("Cleanup incomplete; review remaining external visuals")
    return summary(result)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--account", required=True)
    parser.add_argument("--profile", default="stand-deploy-cli")
    parser.add_argument("--apply", metavar="REVIEW_DIGEST")
    args = parser.parse_args()
    session = boto3.Session(profile_name=args.profile, region_name=REGION)
    try:
        plan = inventory(session, discover(session, args.account))
        print(json.dumps({**summary(plan), "review": digest(plan),
                          "customAssetsTableExists": "CustomAssetsTable" in plan["scope"]["tables"],
                          "writersConfigured": plan["scope"]["writersConfigured"]}))
        if args.apply is not None:
            print(json.dumps({"remaining": apply(session, args.account, plan, args.apply)}))
    except (ClientError, ValueError, RuntimeError) as exc:
        parser.exit(1, f"Cleanup stopped: {exc}\n")


if __name__ == "__main__":
    main()
