import os
from decimal import Decimal

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from stand_common.games.basket import rules as basket_rules
from stand_common.games.cross import rules as cross_rules
from stand_common.games.drive import rules as drive_rules
from stand_common import game_forms, game_lifecycle, kivly_registration, leaderboard, rewards as stack_prizes
from stand_common.games.letras import commands as mobile_gameplay
from stand_common.games.t1mer import rules as t1mer
from stand_common.game_access import ATTEMPT_GAMES, DISTANCE_GAMES, RANKING_GAMES
from stand_common.games.ruleta.commands import public_assignment as ruleta_assignment
from stand_common.games.stack.rules import public_assignment as stack_public_assignment
from stand_common.utils import (
    _get_http_method, _json_sanitize, _read_json_body, _resp, get_game_type_blob, issue_prize_token,
    log, verify_player_token,
)

from stand_common.game_runtime.registry import GAMES
from stand_common.games.impostor.view import private_view
from participant_api import outcomes, participants


def _empareja2_assignment_from_player(player: dict) -> dict | None:
    blob = (player.get("type") or {}).get("EMPAREJA2") or {}
    if not blob:
        return None
    cname = blob.get("characterName")
    code = player.get("validationCode")
    images = {}
    bucket = os.environ.get("CHAR_BUCKET", "")
    if bucket:
        s3 = boto3.client("s3")
        for field, name, key in (
            ("character", cname, blob.get("characterImageKey")),
            ("partner", blob.get("partnerCharacterName"), blob.get("partnerCharacterImageKey")),
        ):
            if not name:
                continue
            try:
                images[field] = s3.generate_presigned_url(
                    "get_object",
                    Params={"Bucket": bucket, "Key": key or f"{name}.png"},
                    ExpiresIn=int(os.environ.get("CHAR_URL_TTL", "120")),
                )
            except (ClientError, BotoCoreError, ValueError) as exc:
                log("character_image_url_error", {"error": str(exc)})
    return {
        "playerId": player.get("playerId"),
        "participantName": participants.player_display_label(player),
        "profilePicUrl": participants.player_profile_pic_url(player),
        "characterId": blob.get("characterId"),
        "characterName": cname,
        "partnerCharacterName": blob.get("partnerCharacterName"),
        "characterImageUrl": images.get("character"),
        "partnerCharacterImageUrl": images.get("partner"),
        "validationCode": int(code) if isinstance(code, Decimal) else code,
        "validated": bool(player.get("validated")),
    }


def _empareja2_prizes(player: dict, game_id: str, player_id: int) -> list[dict]:
    """Build prize claim entries for EMPAREJA2 (validation and/or raffle)."""
    blob = (player.get("type") or {}).get("EMPAREJA2") or {}
    prizes = []
    if player.get("validated"):
        prizes.append({
            "kind": "validation",
            "token": issue_prize_token(game_id, player_id, "v", participants.PLAYER_TOKEN_SECRET),
            "delivered": bool(blob.get("validationPrizeDelivered")),
        })
    if blob.get("raffleWin"):
        prizes.append({
            "kind": "raffle",
            "token": issue_prize_token(game_id, player_id, "r", participants.PLAYER_TOKEN_SECRET),
            "delivered": bool(blob.get("prizeDelivered")),
        })
    return prizes


def _stack_prizes(meta: dict, player: dict, rank) -> list[dict]:
    blob = get_game_type_blob(player, "STACK")
    delivered = bool(blob.get("rankingPrizeDelivered"))
    if not delivered and not outcomes.stack_ranking_prize_eligible(meta, rank):
        return []
    return [{
        "kind": "ranking",
        "token": issue_prize_token(player["gameId"], player["playerId"], "k", participants.PLAYER_TOKEN_SECRET),
        "delivered": delivered,
    }]


def _t1mer_assignment_from_player(player: dict) -> dict:
    assignment = t1mer.public_assignment(player, participants.player_display_label(player))
    assignment["profilePicUrl"] = participants.player_profile_pic_url(player)
    return assignment


def _player_response(meta: dict, player: dict, game_id: str, player_id: int, token: str):
    """Shared PlayerResponse: {ok, gameId, gameType, playerToken, assignment, prizes}."""
    game_type = (meta.get("gameType") or "").upper()
    managed_result = (game_type in ATTEMPT_GAMES
                      and ("rewardProgram" in meta
                           or "prizeProgram" in get_game_type_blob(player, game_type).get("attempt", {}))
                      and get_game_type_blob(player, game_type).get("attempt", {}).get("status") == "finished")
    if not managed_result:
        kivly_registration.require_player(participants.dynamo_r, meta, player)
    if game_type == "EMPAREJA2":
        assignment = _empareja2_assignment_from_player(player)
        prizes = _empareja2_prizes(player, game_id, player_id)
    elif game_type == "T1MER":
        assignment = _t1mer_assignment_from_player(player)
        prizes = []
    elif game_type == "IMPOSTOR":
        assignment = private_view(meta, player, game_id, participants)
        prizes = []
    elif game_type in ATTEMPT_GAMES:
        if (not meta.get("isActive", True) and meta.get("rewardState") not in ("closing", "closed")
                and not (game_type in DISTANCE_GAMES and meta.get("lifecycleState"))):
            return _resp(403, {"ok": False, "error": "GameInactive"})
        assignment = GAMES[game_type].projection(player, None, participants.player_profile_pic_url)
        prizes = []
    elif game_type == "RULETA":
        assignment = ruleta_assignment(player, participants.player_display_label(player), participants.player_profile_pic_url(player))
        prizes = []
    elif game_type in mobile_gameplay.TYPES:
        try:
            game_forms.require(meta, player, "after_registration")
            mobile_gameplay.reconcile_awards(participants.dynamo_r, meta, player)
            assignment = mobile_gameplay.assignment(meta, player)
        except game_forms.FormError:
            assignment = {
                "gameType": game_type, "playerId": player_id,
                "displayName": participants.player_display_label(player),
                "validationCode": player.get("validationCode"), "validated": bool(player.get("validated")),
                "play": {"revision": 0, "phase": "idle"},
            }
        except mobile_gameplay.PlayError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        prizes = []
    else:
        return _resp(400, {"ok": False, "error": "UnsupportedGameType"})

    if game_type in RANKING_GAMES and assignment.get("score") is not None:
        assignment.update(leaderboard.position(game_id, game_type, participants.gp_table, player_id, meta=meta))
    if game_type == "STACK":
        prizes = _stack_prizes(meta, player, assignment.get("rank"))
    payload = {
        "ok": True,
        "gameId": game_id,
        "gameType": game_type,
        "playerToken": token,
        "assignment": assignment,
        "prizes": prizes,
        "quiz": game_forms.participant_state(meta, player),
    }
    from stand_common import instagram
    if instagram.raffle_enabled(meta):
        payload["raffleEnrollment"] = {"enrolled": instagram.raffle_enrolled(meta, player)}
    from stand_common import prize_inventory
    if prize_inventory.enabled() and meta.get("prizeCatalog"):
        payload["prizeUnavailable"] = prize_inventory.native_unavailable(participants.dynamo_r, meta, player)
    if "prizeCatalog" in meta:
        payload["prizeCatalog"] = participants.public_prize_catalog(meta)
    if game_type in ATTEMPT_GAMES and "rewardProgram" in meta:
        payload["rewardSummary"] = stack_prizes.public_awards(
            participants.dynamo_r, meta, player,
            lambda aid: issue_prize_token(game_id, player_id, "a", participants.PLAYER_TOKEN_SECRET, award_id=aid),
        )
        if meta.get("lifecycleState") or "prizeProgram" in get_game_type_blob(player, game_type).get("attempt", {}):
            payload["prizes"] = []
        from stand_common import instagram
        ig_state = instagram.public_player_instagram(meta, player)
        if ig_state:
            payload["instagram"] = ig_state
    elif (meta.get("lifecycleState") or prize_inventory.enabled()
          or (game_type in mobile_gameplay.TYPES and meta.get("prizeCatalog"))
          or (game_type == "RULETA" and outcomes.has_ruleta_panel_prizes(meta))):
        from stand_common import instagram
        ig_state = instagram.public_player_instagram(meta, player)
        if ig_state:
            payload["instagram"] = ig_state
        awards = [row for row in stack_prizes.player_records(participants.dynamo_r, game_id, player_id)
                  if row.get("playerId") == player_id and row.get("id", "").startswith("award_")
                  and row["prize"].get("source") == "stand"]
        from stand_common import prize_visuals
        payload["nativePrizes"] = [{
            "id": row["id"], "name": row["prize"]["name"], "condition": row["condition"],
            "source": "stand", "state": row["state"],
            "instagramFollowRequired": row.get("instagramFollowRequired", True) is True,
            "deliveryChannels": stack_prizes.award_notification_channels(meta, row),
            **({"instagramDmState": row["instagramDmState"]} if row.get("instagramDmState") else {}),
            "emailState": stack_prizes.email_delivery_state(row),
            "emailError": row.get("emailError"),
            "imageUrl": stack_prizes.image_url(row["prize"], meta),
            **prize_visuals.present(row["prize"], meta.get("ownerUserId")),
            "token": issue_prize_token(game_id, player_id, "a", participants.PLAYER_TOKEN_SECRET, award_id=row["id"])
            if row["state"] == "available" and stack_prizes.award_available_on_web(meta, row) else None,
        } for row in awards]
        payload["instagramDm"] = any(row.get("state") == "instagram_required"
                                     and stack_prizes.award_uses_instagram_dm(meta, row) for row in awards)
        payload["prizes"] = []
    def pending_calculations():
        if meta.get("lifecycleState") == "closing":
            return True
        if meta.get("closeCycle") and meta.get("settledCycle") == meta["closeCycle"]:
            return False
        return game_lifecycle.pending_calculations(participants.dynamo_r, game_id)

    if game_type == "T1MER":
        t1mer_awards = payload.get("nativePrizes") or []
        payload["prizeOutcome"] = outcomes.t1mer_prize_outcome(
            meta, t1mer_awards, pending_calculations,
        )
    elif game_type == "RULETA":
        ruleta_awards = payload.get("nativePrizes") or []
        payload["prizeOutcome"] = outcomes.ruleta_prize_outcome(meta, player, ruleta_awards)
    elif game_type in DISTANCE_GAMES:
        payload["prizeOutcome"] = outcomes.drive_prize_outcome(
            meta,
            payload.get("rewardSummary"),
            payload.get("nativePrizes") or [],
            pending_calculations,
        )
    elif game_type == "LETRAS":
        letras_awards = payload.get("nativePrizes") or []
        payload["prizeOutcome"] = outcomes.letras_prize_outcome(
            meta,
            player,
            letras_awards,
            payload.get("prizeUnavailable") or [],
            pending_calculations,
        )
    channels = stack_prizes.notification_channels(meta)
    payload["prizeNotification"] = channels
    if game_forms.pending(meta, player, "prize"):
        payload["quiz"]["prizePending"] = bool(
            payload.get("nativePrizes") or payload.get("rewardSummary", {}).get("awards") or payload.get("prizes"))
        for award in payload.get("nativePrizes", []) + payload.get("rewardSummary", {}).get("awards", []) + payload.get("prizes", []):
            award["token"] = None
        if payload.get("rewardSummary"):
            payload["rewardSummary"]["walletUrl"] = None
    return _resp(200, _json_sanitize(payload))


def get_player_state(event):
    """Session credentials have already been extracted from the bearer header."""
    if _get_http_method(event) == "POST":
        body = _read_json_body(event)
        if not isinstance(body, dict):
            return _resp(400, {"ok": False, "error": "InvalidJson"})
        params = body
    else:
        params = event.get("queryStringParameters") or {}
    token = params.get("playerToken")
    game_id = params.get("gameId")
    token = token.strip() if isinstance(token, str) else ""
    game_id = game_id.strip() if isinstance(game_id, str) else ""

    claims = verify_player_token(token, participants.PLAYER_TOKEN_SECRET)
    if not claims:
        return _resp(403, {"ok": False, "error": "InvalidPlayerToken"})
    if game_id and claims.get("gameId") != game_id:
        return _resp(403, {"ok": False, "error": "TokenGameMismatch"})

    player = participants.get_player(claims["gameId"], claims["playerId"])
    if not player:
        return _resp(404, {"ok": False, "error": "PlayerNotFound"})

    meta = participants.get_game(claims["gameId"]) or {}
    if not meta:
        return _resp(404, {"ok": False, "error": "GameNotFound"})
    if params.get("action") == "quiz":
        kivly_registration.require_player(participants.dynamo_r, meta, player)
        if game_forms.moment(meta) == "after_game" and (player.get("mobilePlay") or {}).get("phase") == "quiz":
            return _resp(409, {"ok": False, "error": "GameNotFinished"})
        game_forms.submit(participants.dynamo_r, meta, player, params.get("answers"), params.get("revision"))
        player = participants.get_player(claims["gameId"], claims["playerId"])
    elif params.get("action") == "play":
        plugin = GAMES.get(meta.get("gameType"))
        if not plugin or "play" not in plugin.participant:
            return _resp(400, {"ok": False, "error": "UnsupportedAction"})
        if not participants.is_mobile_play(meta):
            return _resp(403, {"ok": False, "error": "MobilePlayDisabled"})
        try:
            mobile_gameplay.act(participants.dynamo_r, meta, player, params)
        except mobile_gameplay.PlayError as exc:
            return _resp(exc.status, {"ok": False, "error": exc.code})
        player = participants.get_player(claims["gameId"], claims["playerId"])
    return _player_response(meta, player, claims["gameId"], claims["playerId"], token)
