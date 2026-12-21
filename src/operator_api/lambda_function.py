from stand_common import (
    clients_api, game_lifecycle, instagram, kivly_registration_api, kivly_settings,
    prize_inventory, reward_api as stack_prize_api, rewards as stack_prizes,
)
from stand_common.http_api import RequestError, endpoint, resource
from stand_common.utils import _get_claims, _get_http_method, _resp

from operator_api import catalog_api, event_prizes, event_read, event_thumbnail, event_update, events, resources, roster


def _owned(event):
    item = resources.games_table.get_item(
        Key={"gameId": event["body"]["gameId"]}, ConsistentRead=True,
    ).get("Item")
    if not item or item.get("deletedAt"):
        raise RequestError("GameNotFound", 404)
    if item.get("ownerUserId") != _get_claims(event)["sub"]:
        raise RequestError("Forbidden", 403)
    return item


def _operation(event, cycle):
    item = _owned(event)
    if not cycle or item.get("closeCycle") != cycle:
        raise RequestError("OperationNotFound", 404)
    if game_lifecycle.state(item) == "closing":
        task = stack_prizes.task_table(resources.dynamodb).get_item(
            Key={"gameId": item["gameId"], "id": "lifecycle_" + cycle}, ConsistentRead=True,
        ).get("Item")
        if not task or task.get("lastError"):
            return _resp(200, {"ok": True, "operationId": cycle, "game": item, "status": "failed",
                               "retryScheduled": bool(task and task.get("work"))})
    return event_update.close_response(item, 200)


def _play(event, action):
    from stand_common.game_runtime import scoring, validation
    from stand_common.game_runtime.registry import GAMES
    item = _owned(event)
    plugin = GAMES.get(item.get("gameType"))
    if item.get("archivedAt"):
        raise RequestError("GameArchived", 409)
    if not plugin or action not in plugin.operator:
        raise RequestError("UnsupportedAction")
    if action == "validate":
        return validation.operator(event, item)
    if action in ("score", "spin"):
        return scoring.operator(event)
    return plugin.moderate(item, action, event["body"])


@endpoint
def lambda_handler(event, context):
    method = _get_http_method(event)
    if method == "OPTIONS":
        return _resp(204, "")
    if not _get_claims(event).get("sub"):
        raise RequestError("Unauthorized", 401)
    try:
        return dispatch(event, method)
    except stack_prizes.PrizeError as exc:
        return _resp(exc.status, {"error": exc.code})


def dispatch(event, method):
    route, event = resource(event)
    body = event["body"]
    if route == "event/thumbnail" and method in ("POST", "PUT"):
        return event_thumbnail.handle(_owned(event), method, body)
    if route == "event/catalog":
        return catalog_api.list_pairs(event) if method == "GET" else catalog_api.contribute(event, method)
    if route == "clients" or route.startswith("clients/"):
        return clients_api.handle(event, method, resources.dynamodb, resources.games_table, resources.gp_table)
    if route == "event/kivly/registrations":
        return kivly_registration_api.handle(event, method, resources.dynamodb)
    if route == "prizes/catalog":
        return event_prizes.shared_catalog(event, method)
    if route == "prizes/inventory":
        return prize_inventory.handle(event, method, resources.dynamodb)
    if route == "event/rewards":
        return stack_prize_api.handle(
            event, method, resources.dynamodb, lambda owner: resources.is_user_pro(resources.get_user(owner)),
            event_prizes.read_verified_prize_image,
        )
    if route == "kivly":
        return kivly_settings.handle_account(event, method, resources.dynamodb)
    if route in ("instagram", "instagram/connect"):
        return instagram.handle_account(event, method, resources.dynamodb)
    if route == "event/instagram/analytics" and method == "GET":
        return instagram.handle_game_analytics(event, resources.dynamodb)
    if route in ("event/kivly", "event/kivly/rewards"):
        return kivly_settings.handle_game(event, method, resources.dynamodb, resources.games_table,
                                          catalog=route.endswith("/rewards"))
    if route == "event/participants":
        if method == "GET":
            return roster.get_players(event)
        if method == "DELETE":
            return roster.delete_player(event)
    if method == "GET":
        if route in ("events", "events/by-name", "event/"):
            return event_read.get(event)
        if route in ("event/configuration", "event/home", "event/form"):
            event["queryStringParameters"][route.split("/")[1]] = "true"
            return event_read.get(event)
        if route == "event/leaderboard":
            from stand_common.game_runtime import scoring
            return scoring.ranking(event)
        if route.startswith("event/operations/"):
            return _operation(event, route.removeprefix("event/operations/"))
    if method == "POST":
        if route == "events":
            return events.create(event)
        if route == "event/prizes":
            if event["queryStringParameters"].get("action") != "upload-url":
                raise RequestError("UnsupportedPrizeAction")
            return event_prizes.upload_url(event)
        if route.startswith("event/play/"):
            return _play(event, route.removeprefix("event/play/"))
        if route in ("event/archive", "event/unarchive", "event/close", "event/reopen"):
            if set(body) != {"gameId"}:
                raise RequestError("InvalidCommand")
            if route == "event/archive":
                return events.delete(event)
            body.update({"archived": False} if route == "event/unarchive" else {"isActive": route == "event/reopen"})
            return event_update.update(event)
    if method == "DELETE" and route == "event/":
        if body.get("permanent") is not True:
            raise RequestError("InvalidDeletionConfirmation")
        return events.delete(event)
    if method in ("PUT", "PATCH"):
        return event_update.command(event, route, method)
    raise RequestError("NotFound", 404)
