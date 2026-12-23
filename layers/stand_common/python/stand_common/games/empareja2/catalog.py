"""Shared ordering and grouping for the EMPAREJA2 character catalog."""
import os
from decimal import Decimal

from boto3.dynamodb.conditions import Key

SHARED_ID = os.environ.get("EMPAREJA2_CATALOG_ID", "EMPAREJA2#CHARACTERS#v1")
TABLE_NAME = os.environ.get("CATALOG_TABLE", "stand-prod-catalog-table")
PRIVATE_PREFIX = "PRIVATE#"


def private_id(owner):
    if not isinstance(owner, str) or not owner.strip():
        raise ValueError("Missing catalog owner")
    return f"EMPAREJA2#PRIVATE#v1#{owner}"


def query_items(table, catalog_id=SHARED_ID):
    kwargs = {
        "KeyConditionExpression": Key("catalogId").eq(catalog_id),
        "ProjectionExpression": "pairId, pairGroupId, pairNumericId, characterId, characterName, imageKey",
        "ConsistentRead": True,
    }
    items = []
    while True:
        page = table.query(**kwargs)
        rows = page.get("Items") or []
        if catalog_id == SHARED_ID:
            rows = [row for row in rows if not (group_id(row) or "").startswith(PRIVATE_PREFIX)]
        items.extend(rows)
        if not page.get("LastEvaluatedKey"):
            return items
        kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]


def group_id(item):
    value = item.get("pairGroupId") or item.get("pairNumericId")
    if value is None:
        return None
    if isinstance(value, Decimal):
        return str(int(value))
    return str(value).strip() or None


def character_id(item):
    try:
        return int(item.get("characterId"))
    except (TypeError, ValueError, OverflowError):
        return None


def group_sort_key(group):
    if group.startswith("CONTRIB#"):
        return (2, group)
    return (0, int(group), group) if group.isdigit() else (1, group)


def group_items(items):
    groups = {}
    for item in items:
        group = group_id(item)
        if group is not None and character_id(item) is not None:
            groups.setdefault(group, []).append(item)
    return [(group, groups[group]) for group in sorted(groups, key=group_sort_key)]


def private_items(table, owner):
    return [
        row for row in query_items(table, private_id(owner))
        if (group_id(row) or "").startswith(PRIVATE_PREFIX)
        and (row.get("imageKey") or "").startswith(f"contributions/{owner}/")
    ]


def selected_groups(ids, shared, table, owner, *, allow_empty=False):
    """Resolve an explicit selection or fail closed; only read the game's own private partition."""
    if (not isinstance(ids, list) or (not ids and not allow_empty)
            or any(not isinstance(group, str) for group in ids)
            or len(set(ids)) != len(ids)):
        raise ValueError("InvalidSelectedPairIds")
    private = private_items(table, owner) if any(group.startswith(PRIVATE_PREFIX) for group in ids) else []
    groups = {
        group: rows for group, rows in group_items([*shared, *private])
        if len(rows) == 2 and character_id(rows[0]) != character_id(rows[1])
    }
    if any(group not in groups for group in ids):
        raise ValueError("InvalidSelectedPairIds")
    return [groups[group] for group in ids]
