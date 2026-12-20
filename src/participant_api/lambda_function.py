import json
import re

from stand_common import game_forms, instagram, kivly_registration, rewards as stack_prizes
from stand_common.http_api import RequestError, endpoint, resource
from stand_common.utils import _get_http_method, _resp, is_valid_join_code, verify_player_token, verify_prize_token

from participant_api import (
    gameplay, overview, participants, photos, player_api, public_catalog, registration_api, reward_api,
)


def _play(event, action):
    body = event["body"]
    if not is_valid_join_code(body["gameId"]):
        raise RequestError("InvalidGameId")
    if action == "play":
        body["action"] = "play"
        return player_api.get_player_state(event)
    if action in ("start", "finish"):
        if body.get("action", action) != action:
            raise RequestError("InvalidAction")
        body["action"] = action
        return gameplay.score(event)
    if action == "score":
        if body.get("action") is not None:
            raise RequestError("InvalidAction")
        return gameplay.score(event)
    if action == "spin":
        return gameplay.ruleta_spin(event)
    if action == "validate":
        return gameplay.validate(event)
    raise RequestError("UnsupportedAction")


def _awards(event):
    response = player_api.get_player_state(event)
    if response["statusCode"] != 200:
        return response
    data = json.loads(response["body"])
    return _resp(200, {"ok": True, "prizes": data["prizes"],
                       "items": data.get("nativePrizes", []) + (data.get("rewardSummary") or {}).get("awards", [])})


def _redeem(event, award_id):
    body = event["body"]
    session = verify_player_token(body["playerToken"], participants.PLAYER_TOKEN_SECRET)
    award = verify_prize_token(body.get("prizeToken", ""), participants.PLAYER_TOKEN_SECRET)
    if (not session or not award or session["gameId"] != body["gameId"] or award["gameId"] != body["gameId"]
            or session["playerId"] != award["playerId"] or award.get("awardId") != award_id):
        raise RequestError("InvalidPrizeToken", 403)
    return reward_api.redeem(event)


@endpoint
def lambda_handler(event, context):
    method = _get_http_method(event)
    if method == "OPTIONS":
        return _resp(204, "")
    route, event = resource(event, public=True)
    try:
        if method == "GET":
            handler = {
                "event/": overview.get_game_info, "event/catalog": public_catalog.list_pairs,
                "event/leaderboard": overview.leaderboard, "wallet/pass": reward_api.wallet_pass,
                "event/me": player_api.get_player_state, "me": player_api.get_player_state,
                "event/me/awards": _awards,
            }.get(route)
            if handler:
                return handler(event)
        if method == "POST":
            handler = {
                "event/sessions": registration_api.join, "event/email/request": registration_api.email_request,
                "event/me/reward-email/retry": reward_api.reward_email_retry, "me/photo": photos.handle,
                "event/me/photo": photos.handle, "redeem": reward_api.redeem,
                "event/me/kivly/reward": reward_api.kivly_reward, "event/me/instagram/link": reward_api.instagram_link,
                "event/me/instagram/check": reward_api.instagram_check,
            }.get(route)
            if handler:
                return handler(event)
            if route == "event/me/quiz":
                event["body"]["action"] = "quiz"
                return player_api.get_player_state(event)
            if route.startswith("event/me/play/"):
                action = route.removeprefix("event/me/play/")
                if action in ("start", "finish"):
                    raise RequestError("UseAttemptResource")
                return _play(event, action)
            if route == "event/me/attempts":
                return _play(event, "start")
            if match := re.fullmatch(r"event/me/awards/([^/]+)/redeem", route):
                return _redeem(event, match[1])
            if match := re.fullmatch(r"event/me/attempts/([^/]+)/finish", route):
                if event["body"].setdefault("attemptId", match[1]) != match[1]:
                    raise RequestError("AttemptMismatch")
                return _play(event, "finish")
        raise RequestError("NotFound", 404)
    except (game_forms.FormError, stack_prizes.PrizeError, instagram.InstagramError) as exc:
        return _resp(exc.status, {"ok": False, "error": exc.code})
    except (kivly_registration.RegistrationError, kivly_registration.KivlyError) as exc:
        status, payload = kivly_registration.error_response(exc)
        return _resp(status, payload)
