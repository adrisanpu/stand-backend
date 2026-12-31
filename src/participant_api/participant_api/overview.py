import os

import boto3

from stand_common import custom_assets, event_runtime, game_forms, game_styles, kivly_registration, kivly_rewards, auto_close as stack_auto_close, rewards as stack_prizes
from stand_common.games.basket import rules as basket_rules
from stand_common.games.cross import rules as cross_rules
from stand_common.games.drive import rules as drive_rules
from stand_common.games.t1mer import rules as t1mer
from stand_common.game_access import ATTEMPT_GAMES, DISTANCE_GAMES, RANKING_GAMES, resolve_game_access
from stand_common.game_runtime.registry import GAMES
from stand_common.games.letras.word import letras_public_config
from stand_common.games.ruleta.rules import game_config as ruleta_game_config, public_config as ruleta_public_config
from stand_common.games.stack.rules import game_config as stack_game_config, get_ranking as stack_ranking
from stand_common.utils import _json_sanitize, _resp, effective_participant_fields, is_valid_join_code, log

from participant_api import participants


def _public_join_url(game_id: str, join_channel: str) -> str:
    """QR/link target for supported games."""
    return f"/play/{game_id}"


def _ranking(game_id, game_type, limit, meta):
    if game_type == "T1MER":
        return t1mer.get_ranking(
            game_id, game_type, participants.gp_table, limit, label=participants.player_display_label,
            profile_pic_url_fn=participants.player_profile_pic_url, meta=meta,
        )
    return stack_ranking(
        game_id, participants.gp_table, limit, profile_pic_url_fn=participants.player_profile_pic_url,
        game_type=game_type, meta=meta,
    )


def _t1mer_ranking(game_id, limit=10, meta=None):
    return _ranking(game_id, "T1MER", limit, meta)["results"]


def _public_game(game_id):
    if not game_id or not is_valid_join_code(game_id):
        return None, _resp(400, {"ok": False, "error": "InvalidGameId"})
    item = participants.get_game(game_id)
    if not item:
        return None, _resp(404, {"ok": False, "error": "GameNotFound"})
    closed_stack = (item.get("gameType") in {"STACK", *DISTANCE_GAMES} and "rewardProgram" in item
                    and item.get("rewardState") in ("closing", "closed"))
    if not item.get("isActive", True) and not closed_stack and not item.get("lifecycleState"):
        return None, _resp(403, {"ok": False, "error": "GameInactive"})
    return item, None


def leaderboard(event):
    params = event.get("queryStringParameters") or {}
    game_id = (params.get("gameId") or "").strip()
    try:
        limit = int(params.get("limit", 10))
    except (TypeError, ValueError):
        limit = 0
    if not 1 <= limit <= 100:
        return _resp(400, {"ok": False, "error": "InvalidLimit"})
    meta, error = _public_game(game_id)
    if error:
        return error
    game_type = (meta.get("gameType") or "").upper()
    if game_type not in RANKING_GAMES:
        return _resp(400, {"ok": False, "error": "UnsupportedGame"})
    return _resp(200, {"gameId": game_id, "gameType": game_type, "limit": limit,
                       **_ranking(game_id, game_type, limit, meta)})


def _client_appearance(game: dict) -> dict:
    result = {"clientLogoUrl": None, "appearance": {"colors": None, "themeMode": "dark"}}
    owner = game.get("ownerUserId")
    bucket = os.environ.get("USER_MEDIA_BUCKET")
    if not owner:
        return result
    user = participants.dynamo_r.Table(os.environ["USERS_TABLE"]).get_item(
        Key={"userId": owner}, ProjectionExpression="media",
    ).get("Item") or {}
    media = user.get("media") or {}
    result["appearance"] = media.get("appearance") or result["appearance"]
    logo = media.get("logo") or {}
    selected = logo.get("selectedId")
    if not selected:
        return result
    item = next((item for item in logo.get("items", []) if item.get("id") == selected), None)
    key = item.get("key") if item else None
    if not key or not key.startswith(f"users/{owner}/logos/"):
        log("public_client_logo_invalid", {"gameId": game.get("gameId")})
        return result
    if not bucket:
        raise ValueError("Missing USER_MEDIA_BUCKET for selected client logo")
    result["clientLogoUrl"] = boto3.client("s3").generate_presigned_url(
        "get_object", Params={"Bucket": bucket, "Key": key}, ExpiresIn=3600,
    )
    return result


def get_game_info(event):
    params = event.get("queryStringParameters") or {}
    game_id = (params.get("gameId") or "").strip()
    item, error = _public_game(game_id)
    if error:
        return error

    game_type = (item.get("gameType") or "").upper()
    if game_type not in GAMES:
        return _resp(400, {"error": "UnsupportedGameType"})
    try:
        style = game_styles.resolve(game_type, item)
    except ValueError as exc:
        return _resp(400, {"ok": False, "error": str(exc)})
    try:
        configured_fields = effective_participant_fields(item)
    except ValueError:
        return _resp(400, {"ok": False, "error": "InvalidParticipantFields"})
    pf = {name: value for name, value in configured_fields.items() if name != "instagram"}
    recent = item.get("recentPairs") or []
    if not isinstance(recent, list):
        recent = []
    access = resolve_game_access(item)

    payload = {
        "ok": True,
        "gameId": game_id,
        "gameName": item.get("gameName"),
        "gameType": item.get("gameType"),
        "capabilities": GAMES[game_type].capabilities(),
        **style,
        "isActive": bool(item.get("isActive", True)),
        **({"lifecycleState": item["lifecycleState"]} if item.get("lifecycleState") else {}),
        "playMode": access["playMode"],
        "joinChannel": access["joinChannel"],
        "participantFields": pf,
        **event_runtime.counts(participants.dynamo_r, game_id),
        "recentPairs": recent[-10:],
        "joinUrl": _public_join_url(game_id, access["joinChannel"]),
        **game_forms.public_config(item),
    }
    if item.get("visualScenario") is not None or item.get("visualAssets"):
        try:
            payload.update(custom_assets.present_visuals(
                item, item.get("ownerUserId"), boto3.client("s3"), os.environ.get("USER_MEDIA_BUCKET"), public=True,
            ))
        except ValueError as exc:
            return _resp(409, {"ok": False, "error": str(exc)})
    try:
        loyalty = kivly_registration.game_settings(item)
    except (kivly_registration.RegistrationError, kivly_registration.KivlyError) as exc:
        status, error = kivly_registration.error_response(exc)
        return _resp(status, error)
    if loyalty["enabled"]:
        payload["loyalty"] = {key: loyalty[key] for key in (
            "clubName", "privacyUrl", "termsUrl", "consentVersion",
        )}
    if "prizeCatalog" in item:
        payload["prizeCatalog"] = participants.public_prize_catalog(item)
    raffle_prize = (item.get("prizeCatalog") or {}).get("raffle") or {}
    if not isinstance(raffle_prize, dict):
        raffle_prize = {}
    program = item.get("rewardProgram")
    raffle_rules = program.get("rules") if isinstance(program, dict) else []
    if not isinstance(raffle_rules, list):
        raffle_rules = []
    raffle_configured = (bool(raffle_prize.get("name")) and raffle_prize.get("limit") != 0
                         or any(isinstance(rule, dict) and rule.get("condition") == "raffle"
                                for rule in raffle_rules))
    if raffle_configured and item.get("isActive", True):
        from stand_common import instagram
        notification = item.get("prizeNotification")
        is_instagram = isinstance(notification, dict) and notification.get("instagram") is True
        if not is_instagram or instagram.raffle_enabled(item):
            payload["raffleEntry"] = {
                "mode": "instagram" if is_instagram else "automatic",
                "prizeName": raffle_prize.get("name"),
                "followRequired": instagram.raffle_requires_follow(item),
            }
            if instagram.raffle_requires_follow(item):
                ig_promo = instagram.public_game_instagram(item)
                if ig_promo:
                    payload["instagram"] = ig_promo
    if game_type in RANKING_GAMES:
        standings = _ranking(game_id, game_type, 10, item)
        payload["ranking"] = standings["results"]
        for field in ("provisional", "closeCycle", "finalizedAt"):
            if field in standings:
                payload[field] = standings[field]
    if game_type in ATTEMPT_GAMES:
        if game_type == "STACK":
            try:
                payload["stackConfig"] = stack_game_config(item)
            except ValueError:
                return _resp(400, {"ok": False, "error": "InvalidStackConfig"})
        elif game_type == "BASKET":
            try:
                payload["basketConfig"] = basket_rules.game_config(item)
            except ValueError:
                return _resp(400, {"ok": False, "error": "InvalidBasketConfig"})
            payload["basketStartSnapshot"] = True
            payload["basketFinishSupported"] = True
        elif game_type == "CROSS":
            try:
                payload["crossConfig"] = cross_rules.game_config(item)
            except ValueError:
                return _resp(400, {"ok": False, "error": "InvalidCrossConfig"})
            payload["type"] = {"CROSS": payload["crossConfig"]}
            payload["crossStartSnapshot"] = True
            payload["crossFinishSupported"] = True
        elif game_type == "DRIVE":
            try:
                payload["driveConfig"] = drive_rules.game_config(item)
            except ValueError:
                return _resp(400, {"ok": False, "error": "InvalidDriveConfig"})
            payload["driveStartSnapshot"] = True
            payload["driveFinishSupported"] = True
        if game_type == "STACK":
            payload["stackStartSnapshot"] = True
            payload["stackFinishSupported"] = True
        if "rewardProgram" in item:
            payload["prizeCatalog"] = {}
            payload["rewardState"] = item.get("rewardState", "open")
            payload["rewardRules"] = stack_prizes.promotional_rules(item)
            closes_at = stack_auto_close.scheduled_at(item)
            if closes_at is not None:
                payload["autoCloseAt"] = closes_at
            from stand_common import instagram
            ig_promo = instagram.public_game_instagram(item)
            if ig_promo:
                payload["instagram"] = ig_promo
        reward = item.get("kivlyReward")
        if reward and item.get("ownerUserId"):
            reward = kivly_rewards.configured_reward(
                item, kivly_registration.connection(participants.dynamo_r, item["ownerUserId"]),
            )
        if loyalty["enabled"] and reward:
            payload["kivlyReward"] = {"name": reward["name"]}
    if game_type == "RULETA":
        try:
            payload["ruletaConfig"] = ruleta_public_config(ruleta_game_config(item))
        except ValueError:
            return _resp(400, {"ok": False, "error": "InvalidRuletaConfig"})
    if game_type == "LETRAS":
        payload["letrasConfig"] = letras_public_config(item)
    if game_type in {"EMPAREJA2", "T1MER", "STACK", "RULETA", *DISTANCE_GAMES, "LETRAS"}:
        payload.update(_client_appearance(item))

    return _resp(200, _json_sanitize(payload))
