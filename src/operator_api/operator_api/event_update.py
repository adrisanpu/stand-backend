"""Owner-only commands and optimistic configuration changes."""
from botocore.exceptions import ClientError

from stand_common.games.cross import rules as cross_rules
from stand_common import game_forms, game_lifecycle, home_canvas, kivly_registration, reward_conditions, shared_prizes, rewards as stack_prizes
from stand_common.game_access import resolve_game_access
from stand_common.http_api import RequestError, header
from stand_common.utils import (
    _as_int, _get_claims, _iso_now, _json_sanitize, _read_json_body, _resp, log,
    normalize_participant_fields, validate_participant_phone_requirement,
)

from operator_api import catalog_update, event_setup, game_settings, resources


def command(event, route, method):
    body = event["body"]
    fields = set(body) - {"gameId"}
    if method == "PATCH" and route == "event/configuration":
        if not fields or fields - {"settings", "gameStyle", "empareja2PackId", "empareja2ScenarioPackId",
                                   "empareja2ElementsPackId", "visualScenario", "visualAssets", "prizeNotification", "participantFields",
                                   "playMode", "joinChannel", "showRaffleOnHome"}:
            raise RequestError("InvalidConfiguration")
        revision = header(event, "if-match")
        if not revision:
            raise RequestError("RevisionRequired", 428)
        if revision.startswith('"') and revision.endswith('"'):
            revision = revision[1:-1]
        if not revision.isascii() or not revision.isdecimal() or len(revision) > 18:
            raise RequestError("InvalidRevision")
        if "settings" in body and (not isinstance(body["settings"], dict) or "prizeDelivered" in body["settings"]):
            raise RequestError("InvalidSettings")
        return update(event, int(revision))
    required = {
        "event/form": "form", "event/home": "homeCanvas", "event/setup-review": "setupReview",
        "event/reward-conditions": "rewardConditions", "event/delivery": "settings",
        "event/prize-catalog": "prizeCatalog",
    }.get(route)
    if method != "PUT" or not required:
        raise RequestError("NotFound", 404)
    extra = {"homeCanvas": {"expectedHomeRevision"}, "prizeCatalog": {"preserveRewardConditions"}}
    if required not in fields or fields - {required} - extra.get(required, set()):
        raise RequestError("InvalidCommand")
    if required == "settings":
        settings = body["settings"]
        if (not isinstance(settings, dict) or set(settings) != {"prizeDelivered"}
                or not isinstance(settings["prizeDelivered"], dict)):
            raise RequestError("InvalidDelivery")
    return update(event)


def _without_asset_references(item):
    return {key: value for key, value in item.items()
            if key not in {"empareja2PackId", "empareja2ScenarioPackId", "empareja2ElementsPackId",
                           "visualAssets", "visualScenario", "prizeCatalog", "rewardProgram"}}


def close_response(item, status):
    state = game_lifecycle.state(item)
    pending = state == "closing"
    return _resp(status, {"ok": True, "game": _without_asset_references(item), "operationId": item.get("closeCycle"),
                          "status": "pending" if pending else "completed" if state == "inactive" else "failed",
                          "message": "Closing" if pending else "Game updated successfully"})


def update(event, expected_revision=None):
    body = _read_json_body(event)
    if not isinstance(body, dict):
        return _resp(400, {"error": "Invalid JSON body"})

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})

    game_id = body.get("gameId")
    game_id = game_id.strip() if isinstance(game_id, str) else ""
    if not game_id:
        return _resp(400, {"error": "Missing required field 'gameId'."})

    settings = body.get("settings") or {}
    if not isinstance(settings, dict):
        return _resp(400, {"error": "settings must be an object."})
    for key in settings:
        if not isinstance(settings[key], dict):
            return _resp(400, {"error": f"settings.{key} must be an object."})
    prize_update = settings.get("prizeDelivered")
    participant_fields = body.get("participantFields")
    if "participantFields" in body and participant_fields is None:
        return _resp(400, {"error": "participantFields must be an object."})
    join_channel = body.get("joinChannel")
    play_mode = body.get("playMode")
    if "showRaffleOnHome" in body and type(body["showRaffleOnHome"]) is not bool:
        return _resp(400, {"error": "showRaffleOnHome must be a boolean."})
    body = dict(body)
    if "prizeNotification" in body:
        try:
            body["prizeNotification"] = stack_prizes.validate_notification(body["prizeNotification"])
        except stack_prizes.PrizeError as exc:
            return _resp(400, {"error": exc.code})

    if ("playMode" in body and play_mode is None) or (
        "joinChannel" in body and join_channel is None
    ):
        return _resp(400, {"error": "playMode must be 'mobile' and joinChannel must be 'web'."})

    if not _has_changes(body, settings):
        return _resp(400, {"error": "Provide at least one game update, including 'prizeCatalog'."})

    now = _iso_now()

    try:
        resp = resources.games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
        item = resp.get("Item")
    except ClientError as e:
        log("GetItem failed on PUT", {"error": str(e)})
        return _resp(500, {"error": "GetItemFailed", "detail": str(e)})

    if not item:
        return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
    if (item.get("ownerUserId") or "") != owner_user_id:
        return _resp(403, {"error": "Forbidden", "detail": "Not owner of this game."})
    revision = int(item.get("configRevision", 0))
    if expected_revision is not None and revision != expected_revision:
        return _resp(412, {"error": "ConfigurationChanged"})

    if participant_fields is not None:
        try:
            participant_fields = normalize_participant_fields(item.get("gameType") or "", participant_fields, strict=True)
            proposed_meta = {**item, **({"prizeNotification": body["prizeNotification"]}
                                      if "prizeNotification" in body else {})}
            resolved = kivly_registration.apply_account_settings(resources.dynamodb, proposed_meta)
            validate_participant_phone_requirement(resolved, participant_fields)
        except ValueError as exc:
            return _resp(400, {"error": str(exc)})
        if "formConfig" in item and participant_fields != normalize_participant_fields(item["gameType"], item.get("participantFields")):
            return _resp(409, {"error": "FormEditorRequired"})
        body["participantFields"] = participant_fields

    response = _exclusive_update(item, game_id, owner_user_id, body, settings)
    if response is not None:
        return response

    write = game_settings.config_write(game_id, owner_user_id, now, item)
    prepared = None
    if "prizeCatalog" in body:
        master_catalog = shared_prizes.migrate(resources.users_table, resources.games_table, owner_user_id)
        item = resources.get_game(game_id) or item
        try:
            prepared = catalog_update.prepare(item, game_id, owner_user_id, body["prizeCatalog"], master_catalog)
        except ValueError as exc:
            return _resp(400, {"error": str(exc)})
        except RuntimeError as exc:
            log("Prize catalog image verification failed", {"gameId": game_id, "error": str(exc)})
            return _resp(500, {"error": "PrizeImageVerificationFailed", "detail": str(exc)})

    if prepared is None and prize_update is None:
        error = game_settings.save(write, item, settings, body)
        if error is not None:
            return error
    if isinstance(prize_update, dict):
        error = _record_delivery(game_id, prize_update)
        if error is not None:
            return error

    cleanup_pending = False
    if prepared is not None:
        error = catalog_update.commit(write, prepared, body.get("preserveRewardConditions") is True)
        if error is not None:
            return error
        cleanup_pending = catalog_update.cleanup(game_id, prepared.staged_keys)
    return _updated_game(game_id, item, settings, prepared, cleanup_pending,
                         revision + 1 if prepared is None and prize_update is None else revision)


def _has_changes(body, settings):
    return (
        any(body.get(key) is not None for key in ("isActive", "participantFields", "joinChannel", "playMode"))
        or bool(settings)
        or bool(body.keys() & {
            "showRaffleOnHome", "gameStyle", "empareja2PackId", "empareja2ScenarioPackId", "empareja2ElementsPackId",
            "visualScenario", "visualAssets", "prizeNotification", "prizeCatalog", "archived",
            "rewardConditions", "form", "homeCanvas", "expectedHomeRevision", "setupReview",
        })
    )


def _exclusive_update(item, game_id, owner_user_id, body, settings):
    prize_update = settings.get("prizeDelivered")
    is_active = body.get("isActive")
    if "setupReview" in body:
        return event_setup.save_setup_review(item, owner_user_id, body)

    if "archived" in body:
        if body["archived"] is not False or set(body) != {"gameId", "archived"}:
            return _resp(400, {"error": "Unarchive requires only gameId and archived=false."})
        try:
            updated = game_lifecycle.unarchive(resources.dynamodb, item)
            return _resp(200, _json_sanitize({"message": "Game unarchived successfully", "game": _without_asset_references(updated)}))
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"error": exc.code})
    if item.get("archivedAt"):
        return _resp(409, {"error": "GameArchived"})
    if "homeCanvas" in body or "expectedHomeRevision" in body:
        try:
            return event_setup.save_home_canvas(item, owner_user_id, body)
        except home_canvas.HomeCanvasError as exc:
            return _resp(400, {"error": str(exc)})
    if isinstance(prize_update, dict) and prize_update.get("delivered") is True and game_forms.moment(item) == "prize":
        pid = _as_int(prize_update.get("playerId"))
        recipient = resources.gp_table.get_item(
            Key={"gameId": game_id, "playerId": pid or 0}, ConsistentRead=True,
        ).get("Item") or {}
        if game_forms.pending(item, recipient, "prize"):
            return _resp(409, {"error": "QuizRequired"})
    if "isActive" in body:
        if type(is_active) is not bool or set(body) != {"gameId", "isActive"}:
            return _resp(400, {"error": "Activity updates require only gameId and boolean isActive."})
        try:
            updated = game_lifecycle.change_active(resources.dynamodb, item, is_active)
            if not is_active:
                return close_response(updated, 202)
            return _resp(200, _json_sanitize({"message": "Game updated successfully", "game": _without_asset_references(updated)}))
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"error": exc.code})
    if isinstance(prize_update, dict) and item.get("lifecycleState"):
        if set(body) != {"gameId", "settings"} or set(settings) != {"prizeDelivered"}:
            return _resp(400, {"error": "Prize delivery cannot be combined with configuration changes."})
        pid = _as_int(prize_update.get("playerId"))
        if pid is None or pid < 1 or prize_update.get("gameType") != item.get("gameType"):
            return _resp(400, {"error": "Invalid prize recipient."})
        award = next((row for row in stack_prizes.player_records(resources.dynamodb, game_id, pid)
                      if row.get("playerId") == pid and row.get("condition") == "raffle"
                      and row.get("id", "").startswith("award_")), None)
        if award:
            if prize_update.get("delivered") is not True:
                return _resp(409, {"error": "AwardDeliveryCannotBeReversed"})
            try:
                stack_prizes.redeem(resources.dynamodb, game_id, pid, award["id"])
                public_item = _without_asset_references(item)
                if "setupReview" in public_item:
                    public_item["setupReview"] = event_setup.review_for_client(public_item["setupReview"], 1)
                return _resp(200, _json_sanitize({"message": "Game updated successfully", "game": public_item}))
            except stack_prizes.PrizeError as exc:
                return _resp(exc.status, {"error": exc.code})
    if game_lifecycle.state(item) != "active":
        return _resp(409, {"error": "GameInactive"})
    if "form" in body:
        if set(body) != {"gameId", "form"}:
            return _resp(400, {"error": "InvalidFormUpdate"})
        proposed = body["form"]
        if not isinstance(proposed, dict):
            return _resp(400, {"error": "InvalidFormUpdate"})
        if not resources.is_user_pro(resources.get_user(owner_user_id)):
            previous = game_forms.config(item)
            new = proposed.get("formConfig") or {}
            if (proposed.get("questions") != game_forms.questions(item)
                    or (new.get("quizMoment") != previous["quizMoment"] and new.get("quizMoment") != "disabled")
                    or any(new.get(k) != previous[k] for k in ("logoKey", "bannerKey", "appearance"))):
                return _resp(403, {"error": "PlanUpgradeRequired"})
        try:
            return _resp(200, _json_sanitize(game_forms.save(resources.dynamodb, item, proposed)))
        except game_forms.FormError as exc:
            return _resp(exc.status, {"error": exc.code})
    if "rewardConditions" in body:
        if set(body) != {"gameId", "rewardConditions"} or not isinstance(body["rewardConditions"], dict):
            return _resp(400, {"error": "InvalidRewardConditions"})
        try:
            updated = reward_conditions.native_update(resources.dynamodb, item, body["rewardConditions"])
            return _resp(200, {"ok": True, "gameId": game_id, "message": "Reward conditions updated successfully",
                               "rewardConditionsRevision": reward_conditions.revision(updated)})
        except stack_prizes.PrizeError as exc:
            return _resp(exc.status, {"error": exc.code})


def _record_delivery(game_id, prize_update):
    p_game_type = (prize_update.get("gameType") or "").upper()
    p_player_id = prize_update.get("playerId")
    delivered_flag = prize_update.get("delivered")
    if not p_game_type or p_player_id is None or not isinstance(delivered_flag, bool):
        return _resp(400, {"error": "settings.prizeDelivered requires 'gameType', 'playerId' and boolean 'delivered'."})
    try:
        pid_int = int(p_player_id)
    except Exception:
        return _resp(400, {"error": "settings.prizeDelivered.playerId must be numeric."})
    try:
        # Three separate updates: DynamoDB does not allow overlapping paths in one expression
        # (e.g. [type] and [type, T1MER], or [type, T1MER] and [type, T1MER, prizeDelivered])
        resources.gp_table.update_item(
            Key={"gameId": game_id, "playerId": pid_int},
            UpdateExpression="SET #type = if_not_exists(#type, :tinit)",
            ExpressionAttributeNames={"#type": "type"},
            ExpressionAttributeValues={":tinit": {}},
        )
        resources.gp_table.update_item(
            Key={"gameId": game_id, "playerId": pid_int},
            UpdateExpression="SET #type.#g = if_not_exists(#type.#g, :ginit)",
            ExpressionAttributeNames={"#type": "type", "#g": p_game_type},
            ExpressionAttributeValues={":ginit": {}},
        )
        resources.gp_table.update_item(
            Key={"gameId": game_id, "playerId": pid_int},
            UpdateExpression="SET #type.#g.prizeDelivered = :d",
            ExpressionAttributeNames={"#type": "type", "#g": p_game_type},
            ExpressionAttributeValues={":d": delivered_flag},
        )
    except ClientError as e:
        log("UpdatePrizeDeliveredFailed", {"error": str(e), "gameId": game_id, "playerId": pid_int})
        return _resp(500, {"error": "UpdateFailed", "detail": str(e)})


def _updated_game(game_id, item, settings, prepared, prize_image_cleanup_pending, revision):
    try:
        resp = resources.games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True)
        attrs = resp.get("Item") or item
    except ClientError as exc:
        log("Game read after update failed", {"gameId": game_id, "error": str(exc)})
        attrs = item
    if isinstance(attrs, dict):
        attrs = {**_without_asset_references(attrs), **resolve_game_access(attrs)}
        attrs = {key: value for key, value in attrs.items()
                 if key not in {"validationCodes", "validationCodesInitialized", "validationCodeCounter", "validationCodeOffset"}}
    payload = {"ok": True, "message": "Game updated successfully", "game": attrs, "configRevision": revision}
    if "cross" in settings:
        payload["configuration"] = cross_rules.game_config(attrs)
    if prepared is not None:
        prepared_prize_catalog = prepared.catalog
        if (
            (attrs.get("gameType") or "").upper() == "EMPAREJA2"
            and "validation" in prepared_prize_catalog
        ):
            current_type = dict(attrs.get("type") or {})
            empareja2 = dict(current_type.get("EMPAREJA2") or {})
            validation_limit = prepared_prize_catalog["validation"]["limit"]
            if validation_limit is None:
                empareja2.pop("maxValidations", None)
            else:
                empareja2["maxValidations"] = validation_limit
            current_type["EMPAREJA2"] = empareja2
            attrs["type"] = current_type
        payload["prizeCatalog"] = prepared.response
    if prize_image_cleanup_pending:
        payload["warnings"] = ["PrizeImageCleanupPending"]
    return _resp(200, payload)
