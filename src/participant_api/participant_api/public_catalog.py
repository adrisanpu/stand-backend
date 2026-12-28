import os
from decimal import Decimal

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from stand_common import game_lifecycle
from stand_common.games.empareja2 import catalog as empareja2_catalog
from stand_common.utils import _resp, is_valid_join_code, log

from participant_api import participants

EMPAREJA2_PUBLIC_CATALOG_MAX_LIMIT = 12
EMPAREJA2_PUBLIC_CATALOG_DEFAULT_LIMIT = 6
HOME_DEMO_GROUPS = {"25", "31", "32", "33", "34"}  # Romeo y Julieta, Asterix, Mortadelo, Marty McFly, Don Quijote


def _empareja2_catalog_items():
    return empareja2_catalog.query_items(participants.catalog_table)


def _parse_bounded_int_param(raw, default: int, minimum: int, maximum: int | None = None) -> int | None:
    if raw is None or str(raw).strip() == "":
        return default
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        return None
    if value < minimum:
        return None
    if maximum is not None and value > maximum:
        return maximum
    return value


def list_pairs(event):
    params = event.get("queryStringParameters") or {}
    game_id = (params.get("gameId") or "").strip()
    if not game_id or not is_valid_join_code(game_id):
        return _resp(400, {"ok": False, "error": "InvalidGameId"})

    offset = _parse_bounded_int_param(params.get("offset"), 0, 0)
    limit = _parse_bounded_int_param(
        params.get("limit"),
        EMPAREJA2_PUBLIC_CATALOG_DEFAULT_LIMIT,
        1,
        EMPAREJA2_PUBLIC_CATALOG_MAX_LIMIT,
    )
    if offset is None or limit is None:
        return _resp(400, {"ok": False, "error": "InvalidPagination"})

    item = participants.get_game(game_id)
    if not item:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if not item.get("isActive", True) and not item.get("lifecycleState"):
        return _resp(403, {"ok": False, "error": "GameInactive"})
    if (item.get("gameType") or "").upper() != "EMPAREJA2":
        return _resp(400, {"ok": False, "error": "InvalidGameType"})

    empareja2_blob = (item.get("type") or {}).get("EMPAREJA2") or {}
    if params.get("demo") == "home":
        groups = empareja2_catalog.group_items(_empareja2_catalog_items())
        demo = [rows for group, rows in groups if group in HOME_DEMO_GROUPS and len(rows) == 2]
        return _page(demo, offset, limit, home_demo=True)
    if "selectedPairIds" in empareja2_blob and (game_lifecycle.state(item) != "active" or item.get("archivedAt")):
        return _resp(403, {"ok": False, "error": "GameInactive"})
    shared = _empareja2_catalog_items()
    if "selectedPairIds" in empareja2_blob:
        try:
            grouped = empareja2_catalog.selected_groups(
                empareja2_blob["selectedPairIds"], shared, participants.catalog_table, item.get("ownerUserId"),
            )
        except ValueError:
            return _resp(409, {"ok": False, "error": "PairSelectionUnavailable"})
    else:
        grouped = _legacy_pairs(shared, empareja2_blob)
    return _page(grouped, offset, limit)


def _legacy_pairs(shared, empareja2_blob):
    grouped = [rows for _, rows in empareja2_catalog.group_items(shared) if len(rows) >= 2]
    num_pairs = empareja2_blob.get("numPairs")
    if (
        num_pairs is not None
        and not isinstance(num_pairs, bool)
        and isinstance(num_pairs, (int, Decimal))
        and (not isinstance(num_pairs, Decimal) or num_pairs.is_finite())
        and num_pairs >= 1
        and num_pairs == int(num_pairs)
    ):
        grouped = grouped[:min(int(num_pairs), len(grouped))]

    return grouped


def _page(grouped, offset, limit, *, home_demo=False):
    total = len(grouped)
    window = grouped[offset:offset + limit]
    bucket = os.environ.get("CHAR_BUCKET", "")
    ttl = max(60, min(900, int(os.environ.get("CHAR_URL_TTL", "120"))))
    s3 = boto3.client("s3") if bucket else None

    pairs = []
    for pair_items in window:
        ordered = sorted(
            pair_items,
            key=lambda entry: (empareja2_catalog.character_id(entry) or 0, str(entry.get("characterName") or "")),
        )[:2]
        characters = []
        for entry in ordered:
            name = (entry.get("characterName") or "").strip() or "Personaje"
            key = entry.get("imageKey") or f"{name}.png"
            image_url = None
            if s3 and bucket:
                try:
                    image_url = s3.generate_presigned_url(
                        "get_object",
                        Params={"Bucket": bucket, "Key": key},
                        ExpiresIn=ttl,
                    )
                except (ClientError, BotoCoreError, ValueError) as exc:
                    log("public_catalog_image_url_error", {"error": str(exc)})
            characters.append({"name": name, "imageUrl": image_url})
        pairs.append({"characters": characters})

    return _resp(200, {
        "ok": True,
        **({"demo": "home"} if home_demo else {}),
        "pairs": pairs,
        "total": total,
        "offset": offset,
        "limit": limit,
        "hasMore": offset + len(pairs) < total,
        "expiresIn": ttl,
    })
