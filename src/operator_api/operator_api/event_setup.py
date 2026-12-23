import uuid

from botocore.exceptions import ClientError

from stand_common import custom_assets, game_lifecycle, game_styles, home_canvas, prize_inventory
from stand_common.utils import _iso_now, _resp, log

from operator_api import event_prizes, resources

LEGACY_SETUP_REVIEW_SECTIONS = ("appearance", "configuration", "form", "questionnaire", "conditions", "prizes")
SETUP_REVIEW_SECTIONS = ("appearance", "client", "form", "configuration", "questionnaire", "conditions", "prizes")


def initial_setup_review():
    return {"version": 2, "revision": str(uuid.uuid4()), "confirmedSections": [], "completed": False}


def review_for_client(progress, version):
    if version == 2 or not isinstance(progress, dict) or progress.get("version") != 2:
        return progress
    confirmed = progress.get("confirmedSections")
    if (not isinstance(confirmed, list)
            or any(not isinstance(section, str) or section not in SETUP_REVIEW_SECTIONS for section in confirmed)
            or len(set(confirmed)) != len(confirmed)
            or type(progress.get("completed")) is not bool
            or (progress["completed"] and len(confirmed) != len(SETUP_REVIEW_SECTIONS))):
        return progress
    legacy = [section for section in LEGACY_SETUP_REVIEW_SECTIONS
              if section in confirmed and (section != "form" or "client" in confirmed)]
    return {**progress, "version": 1, "confirmedSections": legacy}


def save_setup_review(item, owner_user_id, body):
    """Keep initial review metadata separate from the event's live lifecycle."""
    if set(body) != {"gameId", "setupReview"} or not isinstance(body["setupReview"], dict):
        return _resp(400, {"error": "InvalidSetupReviewUpdate"})
    update = body["setupReview"]
    client_version = update.get("version", 1)
    if client_version not in (1, 2) or type(client_version) is not int:
        return _resp(400, {"error": "InvalidSetupReviewUpdate"})
    update = {key: value for key, value in update.items() if key != "version"}
    finishing = set(update) == {"finish", "expectedRevision"} and update["finish"] is True
    confirming = (
        set(update) == {"section", "confirmed", "expectedRevision"}
        and isinstance(update["section"], str) and update["section"] in (SETUP_REVIEW_SECTIONS if client_version == 2 else LEGACY_SETUP_REVIEW_SECTIONS)
        and type(update["confirmed"]) is bool
    )
    if (not finishing and not confirming) or not isinstance(update.get("expectedRevision"), str) or not update["expectedRevision"]:
        return _resp(400, {"error": "InvalidSetupReviewUpdate"})
    if (game_lifecycle.state(item) != "active" or not item.get("isActive", True)
            or item.get("rewardState") in {"closing", "closed"}
            or item.get("archivedAt") or item.get("deletedAt") or item.get("deletionStartedAt")):
        return _resp(409, {"error": "GameInactive"})
    if "setupReview" not in item:
        return _resp(409, {"error": "SetupReviewNotRequired"})
    current = item["setupReview"]
    version = current.get("version") if isinstance(current, dict) else None
    allowed = LEGACY_SETUP_REVIEW_SECTIONS if version == 1 else SETUP_REVIEW_SECTIONS
    if (not isinstance(current, dict) or version not in (1, 2)
            or not isinstance(current.get("revision"), str) or not current["revision"]
            or type(current.get("completed")) is not bool
            or not isinstance(current.get("confirmedSections"), list)
            or any(not isinstance(section, str) or section not in allowed
                   for section in current["confirmedSections"])
            or len(set(current["confirmedSections"])) != len(current["confirmedSections"])
            or (current["completed"] and len(current["confirmedSections"]) != len(allowed))):
        return _resp(409, {"error": "InvalidSetupReviewState"})
    if update["expectedRevision"] != current["revision"]:
        return _resp(409, {"error": "SetupReviewChanged"})
    confirmed = set(current["confirmedSections"])
    if version == 1 and (current["completed"] or "form" in confirmed):
        confirmed.add("client")
    if finishing:
        if confirmed != set(SETUP_REVIEW_SECTIONS):
            return _resp(409, {"error": "SetupReviewIncomplete"})
    elif update["confirmed"]:
        confirmed.add(update["section"])
        if client_version == 1 and update["section"] == "form":
            confirmed.add("client")
    else:
        confirmed.discard(update["section"])
        if client_version == 1 and update["section"] == "form":
            confirmed.discard("client")
    progress = {
        "version": 2,
        "revision": str(uuid.uuid4()),
        "confirmedSections": [section for section in SETUP_REVIEW_SECTIONS if section in confirmed],
        "completed": finishing or (current["completed"] and len(confirmed) == len(SETUP_REVIEW_SECTIONS)),
    }
    try:
        result = resources.games_table.update_item(
            Key={"gameId": item["gameId"]},
            UpdateExpression="SET #review = :review, updatedAt = :now",
            ConditionExpression=(
                "attribute_exists(gameId) AND ownerUserId = :owner AND #review.#revision = :expected"
                " AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)"
                " AND attribute_not_exists(deletionStartedAt)"
                " AND (attribute_not_exists(isActive) OR isActive = :active)"
                " AND (attribute_not_exists(lifecycleState) OR lifecycleState = :activeState)"
                " AND (attribute_not_exists(rewardState) OR (rewardState <> :closing AND rewardState <> :closed))"
            ),
            ExpressionAttributeNames={"#review": "setupReview", "#revision": "revision"},
            ExpressionAttributeValues={
                ":review": progress, ":now": _iso_now(), ":owner": owner_user_id,
                ":expected": update["expectedRevision"], ":active": True, ":activeState": "active",
                ":closing": "closing", ":closed": "closed",
            },
            ReturnValues="UPDATED_NEW",
        )
    except ClientError as exc:
        if (exc.response.get("Error") or {}).get("Code") == "ConditionalCheckFailedException":
            return _resp(409, {"error": "SetupReviewChanged"})
        log("Setup review update failed", {"gameId": item["gameId"], "error": str(exc)})
        return _resp(500, {"error": "SetupReviewUpdateFailed"})
    return _resp(200, {
        "ok": True, "gameId": item["gameId"], "setupReview": review_for_client(result["Attributes"]["setupReview"], client_version),
    })


def home_canvas_shape(item):
    canvas = home_canvas.resolved(item, item.get("ownerUserId"))
    demo = {}
    if any(widget["type"] == "demo" for side in ("landscape", "portrait") for widget in canvas[side]["items"]):
        game_type = item["gameType"]
        try:
            demo = game_styles.resolve(game_type, item)
            if item.get("visualScenario") or item.get("visualAssets"):
                demo.update(custom_assets.present_visuals(
                    item, item.get("ownerUserId"), resources.prize_s3, resources.USER_MEDIA_BUCKET, public=True,
                ))
        except ValueError as exc:
            raise home_canvas.HomeCanvasError("InvalidGameStyle") from exc
        if game_type in ("STACK", "CROSS", "RULETA"):
            demo["settings"] = (item.get("type") or {}).get(game_type, {})
        try:
            demo["prizes"] = event_prizes.home_demo_prizes(item)
        except (ClientError, prize_inventory.InventoryError) as exc:
            log("Home demo inventory unavailable", {"gameId": item["gameId"], "error": str(exc)})
            demo["prizes"] = []
    return {
        **({"homeDemo": demo} if demo else {}),
        "homeCanvas": canvas,
        "homeRevision": item.get("homeRevision") or home_canvas.revision(canvas),
        "homeBackgroundUrls": home_canvas.background_urls(
            canvas, item.get("ownerUserId") or "", resources.USER_MEDIA_BUCKET, resources.prize_s3,
        ),
        "readOnly": (
            game_lifecycle.state(item) != "active"
            or not item.get("isActive", True)
            or item.get("rewardState") in {"closing", "closed"}
            or bool(item.get("archivedAt") or item.get("deletedAt") or item.get("deletionStartedAt"))
        ),
        "showRaffleOnHome": item.get("showRaffleOnHome", True) is not False,
    }


def _home_backgrounds_owned(canvas, owner_user_id):
    allowed_types = {
        "image/png": (5 * 1024 * 1024, "image"),
        "image/jpeg": (5 * 1024 * 1024, "image"),
        "image/webp": (5 * 1024 * 1024, "image"),
        "image/svg+xml": (5 * 1024 * 1024, "image"),
        "video/mp4": (100 * 1024 * 1024, "video"),
        "video/webm": (100 * 1024 * 1024, "video"),
    }
    for orientation in ("landscape", "portrait"):
        background = canvas[orientation]["background"]
        if not background:
            continue
        key = background["key"]
        if not resources.USER_MEDIA_BUCKET or not key.startswith(f"users/{owner_user_id}/home-backgrounds/"):
            raise home_canvas.HomeCanvasError("InvalidHomeCanvasBackground")
        try:
            metadata = resources.prize_s3.head_object(Bucket=resources.USER_MEDIA_BUCKET, Key=key)
        except Exception:
            raise home_canvas.HomeCanvasError("InvalidHomeCanvasBackground") from None
        content_type = metadata.get("ContentType")
        max_bytes, media_type = allowed_types.get(content_type, (0, None))
        size = metadata.get("ContentLength", 0)
        if (media_type != background["type"] or type(size) is not int or not 0 < size <= max_bytes):
            raise home_canvas.HomeCanvasError("InvalidHomeCanvasBackground")


def save_home_canvas(item, owner_user_id, body):
    if set(body) != {"gameId", "homeCanvas", "expectedHomeRevision"}:
        return _resp(400, {"error": "InvalidHomeCanvasUpdate"})
    if (game_lifecycle.state(item) != "active" or not item.get("isActive", True)
            or item.get("rewardState") in {"closing", "closed"}
            or item.get("archivedAt") or item.get("deletedAt") or item.get("deletionStartedAt")):
        return _resp(409, {"error": "GameInactive"})
    current_canvas = home_canvas.resolved(item, owner_user_id)
    current_revision = item.get("homeRevision") or home_canvas.revision(current_canvas)
    if not isinstance(body["expectedHomeRevision"], str) or not body["expectedHomeRevision"]:
        return _resp(400, {"error": "InvalidHomeCanvasRevision"})
    if body["expectedHomeRevision"] != current_revision:
        return _resp(409, {"error": "HomeCanvasChanged", "homeRevision": current_revision})
    try:
        canvas = home_canvas.validate(body["homeCanvas"], owner_user_id)
        home_canvas.validate_availability(canvas, item)
        if not resources.is_user_pro(resources.get_user(owner_user_id)):
            for orientation in ("landscape", "portrait"):
                old_composition = current_canvas[orientation]
                new_composition = canvas[orientation]
                if old_composition["background"] != new_composition["background"]:
                    return _resp(403, {"error": "PlanUpgradeRequired"})
                if any(old_composition.get(key) != new_composition.get(key)
                       for key in ("backgroundColor", "accentColor", "color")):
                    return _resp(403, {"error": "PlanUpgradeRequired"})
                previous_colors = {
                    element["id"]: (element.get("color"), element.get("accentColor"))
                    for element in old_composition["items"]
                }
                for element in new_composition["items"]:
                    if (element.get("color"), element.get("accentColor")) != previous_colors.get(element["id"], (None, None)):
                        return _resp(403, {"error": "PlanUpgradeRequired"})
        _home_backgrounds_owned(canvas, owner_user_id)
    except home_canvas.HomeCanvasError as exc:
        return _resp(400, {"error": str(exc)})

    next_revision = home_canvas.next_revision(canvas)
    values = {
        ":canvas": canvas,
        ":revision": next_revision,
        ":template": home_canvas.TEMPLATE_VERSION,
        ":now": _iso_now(),
        ":owner": owner_user_id,
        ":active": True,
        ":activeState": "active",
        ":closing": "closing",
        ":closed": "closed",
        ":gameType": item.get("gameType"),
    }
    condition = (
        "attribute_exists(gameId) AND ownerUserId = :owner"
        " AND attribute_not_exists(archivedAt) AND attribute_not_exists(deletedAt)"
        " AND attribute_not_exists(deletionStartedAt)"
        " AND #gameType = :gameType"
        " AND (attribute_not_exists(isActive) OR isActive = :active)"
        " AND (attribute_not_exists(lifecycleState) OR lifecycleState = :activeState)"
        " AND (attribute_not_exists(rewardState) OR (rewardState <> :closing AND rewardState <> :closed))"
    )
    if "showRaffleOnHome" in item:
        condition += " AND showRaffleOnHome = :showRaffle"
        values[":showRaffle"] = item["showRaffleOnHome"]
    else:
        condition += " AND attribute_not_exists(showRaffleOnHome)"
    names = {
        "#homeCanvas": "homeCanvas",
        "#homeRevision": "homeRevision",
        "#gameType": "gameType",
    }
    if item.get("homeRevision"):
        condition += " AND #homeRevision = :expected"
        values[":expected"] = current_revision
    elif "homeCanvas" in item:
        condition += " AND attribute_not_exists(#homeRevision) AND attribute_exists(#homeCanvas)"
    else:
        condition += " AND attribute_not_exists(#homeRevision) AND attribute_not_exists(#homeCanvas)"
    try:
        resources.games_table.update_item(
            Key={"gameId": item["gameId"]},
            UpdateExpression="SET #homeCanvas = :canvas, #homeRevision = :revision, homeTemplateVersion = :template, updatedAt = :now",
            ConditionExpression=condition,
            ExpressionAttributeNames=names,
            ExpressionAttributeValues=values,
        )
    except ClientError as exc:
        if (exc.response.get("Error") or {}).get("Code") == "ConditionalCheckFailedException":
            return _resp(409, {"error": "HomeCanvasChanged"})
        log("Home canvas update failed", {"gameId": item["gameId"], "error": str(exc)})
        return _resp(500, {"error": "HomeCanvasUpdateFailed"})

    updated = {**item, "homeCanvas": canvas, "homeRevision": next_revision}
    return _resp(200, {
        "ok": True,
        "gameId": item["gameId"],
        "gameType": item["gameType"],
        **home_canvas_shape(updated),
    })
