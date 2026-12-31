"""Process explicit STACK prize requests in the existing delivery worker."""
import os
import secrets
import time

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from stand_common import game_forms, instagram, rewards as stack_prizes
from stand_common.reward_email import qr_png
from stand_common.utils import issue_prize_token, log


_ERROR_MESSAGES = {
    "form_pending": ("Completa el formulario pendiente en la página del juego y vuelve a enviar PREMIO. "
                     "Tu premio sigue reservado."),
    "no_consent": ("Instagram no nos deja comprobar el seguimiento. Tu premio sigue reservado. "
                   "Reabre el chat desde la página del juego y envía PREMIO. Si continúa, avisa al equipo."),
    "conflict": ("Esta cuenta de Instagram ya está vinculada a otro participante. "
                 "Abre tu enlace de premio con la cuenta correcta o avisa al equipo."),
    "account_disconnected": ("No podemos comprobar Instagram ahora mismo. "
                             "Tu premio sigue reservado. Avisa al equipo del evento."),
    "verification_failed": ("No hemos podido verificar tu cuenta. Reabre el chat desde la página del juego "
                            "y envía PREMIO. Si continúa, avisa al equipo."),
    "retrying": ("No hemos podido completar la solicitud. Estamos reintentando automáticamente. "
                 "Si no recibes el premio, avisa al equipo."),
    "preparation_failed": ("No hemos podido preparar tu premio. No se ha marcado como recogido. "
                           "Consulta al equipo del evento para recibir ayuda."),
    "delivery_failed": ("No hemos podido confirmar el envío del premio. Si no lo ves en el chat, "
                        "revisa tu premio en la página del juego o consulta al equipo."),
}


def _claim_chat_message(dynamo, job: dict, field: str) -> bool:
    condition = "attribute_exists(id) AND attribute_not_exists(#notice)"
    values = {":sent": True}
    if job.get("leaseOwner"):
        condition += " AND leaseOwner = :owner"
        values[":owner"] = job["leaseOwner"]
    else:
        condition += " AND attribute_not_exists(leaseOwner)"
    try:
        stack_prizes.task_table(dynamo).update_item(
            Key={"gameId": job["gameId"], "id": job["id"]},
            UpdateExpression="SET #notice = :sent",
            ConditionExpression=condition,
            ExpressionAttributeNames={"#notice": field},
            ExpressionAttributeValues=values,
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return False
        raise
    return True


def _notify_error(dynamo, job: dict, reason: str) -> None:
    """Best-effort feedback, once per reason and job, only to the current bound chat."""
    try:
        if job["expiresAt"] <= time.time():
            return
        game = instagram._games_table(dynamo).get_item(
            Key={"gameId": job["gameId"]}, ConsistentRead=True,
        ).get("Item", {})
        player = instagram._players_table(dynamo).get_item(
            Key={"gameId": job["gameId"], "playerId": job["playerId"]}, ConsistentRead=True,
        ).get("Item", {})
        linked = player.get("instagram") or {}
        if (not instagram.dm_enabled(game)
                or any(game.get(k) for k in ("archivedAt", "deletionStartedAt", "deletedAt"))
                or (game.get("instagram") or {}).get("igAccountId") != job["igAccountId"]
                or linked.get("ref") != job["ref"] or linked.get("igsid") != job["igsid"]):
            return
        reason = reason if reason in _ERROR_MESSAGES else "verification_failed"
        # Claim before sending: an uncertain response must not trigger duplicate notices.
        if not _claim_chat_message(dynamo, job, "chatNotice_" + reason):
            return
        instagram.send_message(dynamo, game, job["igsid"], {
            "text": "Respuesta automática · " + _ERROR_MESSAGES[reason],
        })
    except (instagram.InstagramError, BotoCoreError, ClientError) as exc:
        if isinstance(exc, ClientError) and exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return
        log("instagram_error_notice_failed", {
            "gameId": job["gameId"], "reason": reason, "code": getattr(exc, "code", type(exc).__name__),
        })


def _send_prompt(dynamo, game, job, *, claim=False):
    if not _claim_chat_message(dynamo, job, "claimPromptAttempted" if claim else "followPromptAttempted"):
        return
    prompt = secrets.token_urlsafe(24)
    instagram._verification_table(dynamo).put_item(Item={
        "id": "ig_prompt#" + prompt, "ref": job["ref"], "igsid": job["igsid"],
        "igAccountId": job["igAccountId"], "awardIds": job["awardIds"], "expiresAt": job["expiresAt"],
        "action": "claim" if claim else "follow",
    })
    text = ("Respuesta automática · Pulsa «Recoger mi premio» para comprobarlo y recibirlo aquí."
            if claim else "Respuesta automática · Premio reservado. "
            f"Sigue a @{game['instagram']['username']} y pulsa «Ya sigo».")
    if job.get("help"):
        text = ("Respuesta automática · Tu premio está reservado. Pulsa «Recoger mi premio» y te llegará aquí. "
                f"Si te lo pide, sigue a @{game['instagram']['username']} y pulsa «Ya sigo». "
                "¿Problemas? Avisa al equipo del evento.")
    instagram.send_message(dynamo, game, job["igsid"], {
        "attachment": {"type": "template", "payload": {
            "template_type": "button",
            "text": text,
            "buttons": [{
                "type": "postback", "title": "Recoger mi premio" if claim else "Ya sigo",
                "payload": ("stand_claim:" if claim else "stand_follow:") + prompt,
            }],
        }},
    })


def _qr_url(job, award_id):
    token = issue_prize_token(job["gameId"], job["playerId"], "a", os.environ["PLAYER_TOKEN_SECRET"],
                              award_id=award_id)
    s3 = boto3.client("s3")
    obj = {"Bucket": os.environ["USER_MEDIA_BUCKET"], "Key": f"instagram-qr/{secrets.token_hex(24)}.png"}
    s3.put_object(**obj, Body=qr_png(token), ContentType="image/png", CacheControl="private, no-store")
    return s3.generate_presigned_url("get_object", Params=obj, ExpiresIn=300)


def _send_qr(dynamo, game, job, award_id):
    table = stack_prizes.table(dynamo)
    key = {"gameId": job["gameId"], "id": award_id}
    award = table.get_item(Key=key, ConsistentRead=True).get("Item", {})
    if (award.get("instagramDmJob") != job["id"] or award.get("state") != "available"
            or award.get("instagramDmState") != "pending"):
        return
    url = _qr_url(job, award_id)
    # Do not retry a send that Meta may have accepted before a timeout.
    try:
        table.update_item(
            Key=key, UpdateExpression="SET instagramDmState = :unknown",
            ConditionExpression="instagramDmJob = :job AND instagramDmState = :pending AND #s = :available",
            ExpressionAttributeNames={"#s": "state"},
            ExpressionAttributeValues={":job": job["id"], ":pending": "pending",
                                       ":available": "available", ":unknown": "uncertain"},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return
        raise
    try:
        instagram.send_message(dynamo, game, job["igsid"], {
            "text": (f"🎉 ¡Enhorabuena! Tu premio: {award['prize']['name']}\n\n"
                     "Para recogerlo, muestra el siguiente código QR al personal del evento."),
        })
    except (instagram.InstagramError, BotoCoreError, ClientError) as exc:
        log("instagram_prize_message_failed", {"gameId": job["gameId"], "code": getattr(exc, "code", type(exc).__name__)})
    try:
        instagram.send_message(dynamo, game, job["igsid"], {
            "attachment": {"type": "image", "payload": {"url": url}},
        })
        state = "accepted"
    except instagram.InstagramError as exc:
        state = "uncertain" if isinstance(exc, instagram.InstagramTransientError) else "failed"
        log("instagram_qr_send_failed", {"gameId": job["gameId"], "code": exc.code, "state": state})
    table.update_item(
        Key=key, UpdateExpression="SET instagramDmState = :state",
        ConditionExpression="instagramDmJob = :job",
        ExpressionAttributeValues={":job": job["id"], ":state": state},
    )
    if state != "accepted":
        _notify_error(dynamo, job, "delivery_failed")


def _send_wallet(dynamo, game, player, job, award, wallet_resolver):
    table = stack_prizes.table(dynamo)
    key = {"gameId": job["gameId"], "id": award["id"]}
    if (award.get("instagramDmJob") != job["id"] or award.get("state") != "confirmed"
            or award.get("instagramDmState") != "pending"):
        return
    url = wallet_resolver(award, game, player)
    try:
        table.update_item(
            Key=key, UpdateExpression="SET instagramDmState = :unknown",
            ConditionExpression="instagramDmJob = :job AND instagramDmState = :pending AND #s = :confirmed",
            ExpressionAttributeNames={"#s": "state"},
            ExpressionAttributeValues={":job": job["id"], ":pending": "pending",
                                       ":confirmed": "confirmed", ":unknown": "uncertain"},
        )
    except ClientError as exc:
        if exc.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return
        raise
    try:
        instagram.send_message(dynamo, game, job["igsid"], {
            "text": f"🎉 ¡Enhorabuena! Tu premio: {award['prize']['name']}\n\nAñádelo a tu cartera: {url}",
        })
        state = "accepted"
    except instagram.InstagramError as exc:
        state = "uncertain" if isinstance(exc, instagram.InstagramTransientError) else "failed"
        log("instagram_wallet_send_failed", {"gameId": job["gameId"], "code": exc.code, "state": state})
    table.update_item(
        Key=key, UpdateExpression="SET instagramDmState = :state",
        ConditionExpression="instagramDmJob = :job AND instagramDmState = :unknown",
        ExpressionAttributeValues={":job": job["id"], ":state": state, ":unknown": "uncertain"},
    )
    if state != "accepted":
        _notify_error(dynamo, job, "delivery_failed")


def _refresh_username(dynamo, game, player, job):
    try:
        instagram.refresh_linked_username(dynamo, game, player)
    except (instagram.InstagramError, BotoCoreError, ClientError) as exc:
        log("instagram_claim_profile_deferred", {
            "gameId": job["gameId"], "code": getattr(exc, "code", type(exc).__name__),
        })


def _process(dynamo, job, wallet_resolver):
    game = instagram._games_table(dynamo).get_item(
        Key={"gameId": job["gameId"]}, ConsistentRead=True,
    ).get("Item", {})
    player = instagram._players_table(dynamo).get_item(
        Key={"gameId": job["gameId"], "playerId": job["playerId"]}, ConsistentRead=True,
    ).get("Item", {})
    linked = player.get("instagram") or {}
    if (not instagram.dm_enabled(game)
            or any(game.get(k) for k in ("archivedAt", "deletionStartedAt", "deletedAt"))
            or (game.get("instagram") or {}).get("igAccountId") != job["igAccountId"]
            or linked.get("ref") != job["ref"] or linked.get("igsid") != job["igsid"]):
        return "blocked"
    if linked.get("followStatus") == "conflict":
        _notify_error(dynamo, job, "conflict")
        _refresh_username(dynamo, game, player, job)
        return "blocked"
    if game_forms.pending(game, player, "prize"):
        _notify_error(dynamo, job, "form_pending")
        return "blocked"
    if job["expiresAt"] <= time.time():
        table = stack_prizes.table(dynamo)
        waiting = False
        for award_id in job["awardIds"]:
            key = {"gameId": job["gameId"], "id": award_id}
            award = table.get_item(Key=key, ConsistentRead=True).get("Item", {})
            if (award.get("instagramDmJob") == job["id"] and award.get("instagramDmState") == "pending"
                    and award.get("state") in ("queued", "sending")):
                waiting = True
            if (award.get("instagramDmJob") == job["id"] and award.get("instagramDmState") == "pending"
                    and award.get("state") in ("available", "confirmed")):
                try:
                    table.update_item(
                        Key=key, UpdateExpression="SET instagramDmState = :expired",
                        ConditionExpression="instagramDmJob = :job AND instagramDmState = :pending",
                        ExpressionAttributeValues={":job": job["id"], ":pending": "pending", ":expired": "expired"},
                    )
                except ClientError as exc:
                    if exc.response["Error"]["Code"] != "ConditionalCheckFailedException":
                        raise
        return "waiting" if waiting else "expired"
    if job.get("action") == "prompt":
        if not instagram.claim_buttons_enabled(game):
            return "blocked"
        awards = (stack_prizes.table(dynamo).get_item(
            Key={"gameId": job["gameId"], "id": award_id}, ConsistentRead=True,
        ).get("Item", {}) for award_id in job["awardIds"])
        if not any(award.get("playerId") == job["playerId"] and award.get("state") == "instagram_required"
                   and stack_prizes.award_uses_instagram_dm(game, award) for award in awards):
            return "processed"
        try:
            _send_prompt(dynamo, game, job, claim=True)
        except instagram.InstagramError as exc:
            log("instagram_claim_prompt_failed", {"gameId": job["gameId"], "code": exc.code})
            _notify_error(dynamo, job, "verification_failed")
            return "prompt_failed"
        _refresh_username(dynamo, game, player, job)
        return "prompted"
    stack_prizes.release_instagram_awards(dynamo, game, player, dm_job=job, follow_required=False)
    waiting = False

    def send_released():
        nonlocal waiting
        for award_id in job["awardIds"]:
            award = stack_prizes.table(dynamo).get_item(
                Key={"gameId": job["gameId"], "id": award_id}, ConsistentRead=True,
            ).get("Item", {})
            if award.get("instagramDmJob") != job["id"]:
                continue
            if (award.get("prize") or {}).get("source") == "kivly":
                if award.get("state") == "confirmed":
                    _send_wallet(dynamo, game, player, job, award, wallet_resolver)
                elif award.get("state") in ("queued", "sending"):
                    waiting = True
            else:
                _send_qr(dynamo, game, job, award_id)

    send_released()
    check = stack_prizes.release_instagram_awards(dynamo, game, player, dm_job=job, follow_required=True)
    if check and not check["eligible"]:
        if check["status"] == "not_following":
            try:
                _send_prompt(dynamo, game, job)
            except instagram.InstagramError as exc:
                log("instagram_prompt_send_failed", {"gameId": job["gameId"], "code": exc.code})
                stack_prizes.release_instagram_awards(dynamo, game, player, dm_job=job, technical_failure=True)
                _notify_error(dynamo, job, "delivery_failed")
                return "prompt_failed"
        else:
            _notify_error(dynamo, job, check["status"])
        return "waiting" if waiting else check["status"]
    # A retry can resume after release, without granting or reserving another unit.
    send_released()
    return "waiting" if waiting else "processed"


def process(dynamo, job, wallet_resolver):
    attempt = int(job.get("claimErrors", 0)) + 1
    try:
        result = _process(dynamo, job, wallet_resolver) if attempt <= 3 else "attempts_exhausted"
    except (instagram.InstagramError, BotoCoreError, ClientError, stack_prizes.PrizeError) as exc:
        result = getattr(exc, "code", type(exc).__name__)
        log("instagram_claim_error", {"gameId": job["gameId"], "code": result, "attempt": attempt})
        if attempt < 3 and (not isinstance(exc, instagram.InstagramError)
                            or isinstance(exc, instagram.InstagramTransientError)):
            _notify_error(dynamo, job, "retrying")
            stack_prizes.task_checkpoint(dynamo, job, changes={"claimErrors": attempt},
                                         due_at=int(time.time()) + 60, error=result)
            return
        for award_id in job["awardIds"]:
            key = {"gameId": job["gameId"], "id": award_id}
            award = stack_prizes.table(dynamo).get_item(Key=key, ConsistentRead=True).get("Item") or {}
            if award.get("state") not in ("available", "confirmed"):
                continue
            try:
                stack_prizes.table(dynamo).update_item(
                    Key=key,
                    UpdateExpression="SET instagramDmState = :error",
                    ConditionExpression="instagramDmJob = :job AND instagramDmState = :pending AND #s = :expected",
                    ExpressionAttributeNames={"#s": "state"},
                    ExpressionAttributeValues={":job": job["id"], ":pending": "pending",
                                               ":expected": award["state"], ":error": "resolution_failed"},
                )
            except ClientError as update_error:
                if update_error.response["Error"]["Code"] != "ConditionalCheckFailedException":
                    raise
        _notify_error(dynamo, job, "preparation_failed")
    if result == "attempts_exhausted":
        _notify_error(dynamo, job, "preparation_failed")
    if result == "waiting":
        stack_prizes.task_checkpoint(dynamo, job, due_at=int(time.time()) + 30)
        return
    stack_prizes.task_checkpoint(
        dynamo, job, changes={"claimResult": result}, remove=("ref", "igsid"),
    )
    log("instagram_claim_finished", {"gameId": job["gameId"], "result": result})


def _raffle_message(dynamo, game, job, field, message):
    if _claim_chat_message(dynamo, job, "raffleNotice_" + field):
        instagram.send_message(dynamo, game, job["igsid"], message)


def _raffle_prompt(dynamo, game, job, *, following=False):
    prompt = secrets.token_urlsafe(24)
    instagram._verification_table(dynamo).put_item(Item={
        "id": "ig_prompt#" + prompt, "ref": job["ref"], "igsid": job["igsid"],
        "igAccountId": job["igAccountId"], "expiresAt": job["expiresAt"], "action": "raffle",
    })
    text = (f"Respuesta automática · Sigue a @{game['instagram']['username']} y pulsa «Ya sigo»."
            if following else "Respuesta automática · Pulsa «Participar sorteo» para inscribirte.")
    _raffle_message(dynamo, game, job, "follow" if following else "prompt", {
        "attachment": {"type": "template", "payload": {
            "template_type": "button", "text": text,
            "buttons": [{"type": "postback", "title": "Ya sigo" if following else "Participar sorteo",
                         "payload": "stand_raffle:" + prompt}],
        }},
    })


def _process_raffle(dynamo, job):
    game = instagram._games_table(dynamo).get_item(
        Key={"gameId": job["gameId"]}, ConsistentRead=True,
    ).get("Item", {})
    player = instagram._players_table(dynamo).get_item(
        Key={"gameId": job["gameId"], "playerId": job["playerId"]}, ConsistentRead=True,
    ).get("Item", {})
    linked = player.get("instagram") if isinstance(player.get("instagram"), dict) else {}
    if (not instagram.raffle_enabled(game) or not game.get("isActive", True)
            or any(game.get(k) for k in ("archivedAt", "deletionStartedAt", "deletedAt"))
            or (game.get("instagram") or {}).get("igAccountId") != job["igAccountId"]
            or linked.get("raffleRef") != job["ref"]
            or (linked.get("igsid") and linked["igsid"] != job["igsid"])):
        return "blocked"
    if job["expiresAt"] <= time.time():
        return "expired"
    if job["action"] == "prompt":
        _raffle_prompt(dynamo, game, job)
        return "prompted"
    if not instagram._claim_igsid_for_event(dynamo, job["gameId"], job["igAccountId"],
                                            job["igsid"], job["playerId"]):
        _raffle_message(dynamo, game, job, "conflict", {
            "text": "Respuesta automática · Esta cuenta ya está vinculada a otro participante. Avisa al equipo.",
        })
        return "conflict"
    next_ig = {**linked, "igsid": job["igsid"], "igAccountId": job["igAccountId"]}
    if linked.get("igsid") != job["igsid"]:
        for field in ("username", "verifiedAt", "firstVerifiedAt"):
            next_ig.pop(field, None)
    instagram._players_table(dynamo).update_item(
        Key={"gameId": job["gameId"], "playerId": job["playerId"]},
        UpdateExpression="SET instagram = :next", ConditionExpression="instagram = :previous",
        ExpressionAttributeValues={":next": next_ig, ":previous": linked},
    )
    player["instagram"] = next_ig
    result = (instagram.verify_player_follow(dynamo, game, player, force_live=True)
              if instagram.raffle_requires_follow(game) else {"eligible": True})
    if not result.get("eligible"):
        if result.get("status") == "not_following":
            _raffle_prompt(dynamo, game, job, following=True)
        else:
            _raffle_message(dynamo, game, job, "unavailable", {
                "text": "Respuesta automática · No podemos verificar tu seguimiento ahora. Vuelve a intentarlo o avisa al equipo.",
            })
        return result.get("status", "unavailable")
    instagram._players_table(dynamo).update_item(
        Key={"gameId": job["gameId"], "playerId": job["playerId"]},
        UpdateExpression="SET raffleEnrollment = :enrollment",
        ConditionExpression="instagram.igsid = :sender AND instagram.raffleRef = :ref",
        ExpressionAttributeValues={
            ":enrollment": {"igAccountId": job["igAccountId"], "igsid": job["igsid"],
                            "enrolledAt": instagram._iso_now()},
            ":sender": job["igsid"], ":ref": job["ref"],
        },
    )
    _raffle_message(dynamo, game, job, "joined", {
        "text": ("Respuesta automática · Seguimiento verificado. Estás inscrito en el sorteo, sujeto a las condiciones del evento."
                 if instagram.raffle_requires_follow(game)
                 else "Respuesta automática · Estás inscrito en el sorteo, sujeto a las condiciones del evento."),
    })
    return "joined"


def process_raffle(dynamo, job):
    try:
        result = _process_raffle(dynamo, job)
    except (instagram.InstagramError, BotoCoreError, ClientError) as exc:
        code = getattr(exc, "code", type(exc).__name__)
        log("instagram_raffle_error", {"gameId": job["gameId"], "code": code})
        if isinstance(exc, instagram.InstagramTransientError) and int(job.get("attempts", 1)) < 3:
            stack_prizes.task_checkpoint(dynamo, job, due_at=int(time.time()) + 60, error=code)
            return
        result = "error"
    stack_prizes.task_checkpoint(dynamo, job, changes={"raffleResult": result}, remove=("ref", "igsid"))
