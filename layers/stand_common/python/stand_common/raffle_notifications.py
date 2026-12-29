"""Durable, conservative delivery of raffle winner notifications."""
import os
import time
import uuid
from email.message import EmailMessage

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from stand_common import game_lifecycle, instagram, rewards
from stand_common.email_sender import format_sender
from stand_common.utils import _iso_now, is_valid_email


def job(game, winners, grant_job_id=None):
    return {
        "gameId": game["gameId"], "id": "raffle_notice_" + uuid.uuid4().hex,
        "kind": "raffle_notice", "work": "raffle_notice", "dueAt": 0,
        "createdAt": _iso_now(), "ownerUserId": game["ownerUserId"],
        "entries": [{"playerId": int(winner["playerId"]), "state": "pending"} for winner in winners],
        "cursor": 0, "stage": "pending", "grantJobId": grant_job_id,
    }


def _stage(dynamo, row, stage):
    rewards.task_table(dynamo).update_item(
        Key={"gameId": row["gameId"], "id": row["id"]},
        UpdateExpression="SET stage = :stage",
        ConditionExpression="leaseOwner = :owner",
        ExpressionAttributeValues={":stage": stage, ":owner": row["leaseOwner"]},
    )


def _publish(dynamo, row, player_id, status):
    dynamo.Table(os.environ["GAMES_TABLE"]).update_item(
        Key={"gameId": row["gameId"]},
        UpdateExpression="SET raffleNotices.#player = :status",
        ConditionExpression="ownerUserId = :owner AND attribute_exists(raffleNotices)",
        ExpressionAttributeNames={"#player": str(player_id)},
        ExpressionAttributeValues={":status": status, ":owner": row["ownerUserId"]},
    )


def _finish(dynamo, row, entries, cursor, status):
    player_id = entries[cursor]["playerId"]
    _publish(dynamo, row, player_id, status)
    entries[cursor] = {"playerId": player_id, "state": status}
    cursor += 1
    changes = {"entries": entries, "cursor": cursor, "stage": "pending"}
    if cursor == len(entries):
        rewards.task_checkpoint(dynamo, row, changes={**changes, "state": "complete"})
    else:
        rewards.task_checkpoint(dynamo, row, changes=changes, due_at=0)
        rewards.enqueue(row)


def _defer(dynamo, row):
    rewards.task_checkpoint(dynamo, row, due_at=int(time.time()) + 30)


def _mark_native_winner(dynamo, game, player, won_at):
    game_type = (game.get("gameType") or "").upper()
    if not game_type:
        return
    table = dynamo.Table(os.environ["GAMEPLAYER_TABLE"])
    key = {"gameId": game["gameId"], "playerId": player["playerId"]}
    table.update_item(
        Key=key, UpdateExpression="SET #type = if_not_exists(#type, :empty)",
        ConditionExpression="attribute_exists(playerId)",
        ExpressionAttributeNames={"#type": "type"}, ExpressionAttributeValues={":empty": {}},
    )
    table.update_item(
        Key=key, UpdateExpression="SET #type.#game = if_not_exists(#type.#game, :empty)",
        ConditionExpression="attribute_exists(playerId)",
        ExpressionAttributeNames={"#type": "type", "#game": game_type}, ExpressionAttributeValues={":empty": {}},
    )
    table.update_item(
        Key=key,
        UpdateExpression=("SET #type.#game.raffleEligible = :false, #type.#game.raffleWin = :true, "
                          "#type.#game.raffleWinAt = :won, "
                          "#type.#game.prizeDelivered = if_not_exists(#type.#game.prizeDelivered, :false)"),
        ConditionExpression="attribute_exists(playerId)",
        ExpressionAttributeNames={"#type": "type", "#game": game_type},
        ExpressionAttributeValues={":false": False, ":true": True, ":won": won_at},
    )


def _winner_award(dynamo, game, player, row):
    if row.get("grantJobId"):
        awards = [award for award in rewards.player_records(dynamo, row["gameId"], player["playerId"])
                  if award.get("condition") == "raffle" and award.get("grantJobId") == row["grantJobId"]]
        return next((award for award in awards
                     if award.get("state") in ("available", "confirmed", "delivered")
                     or (award.get("state") == "instagram_required"
                         and (award.get("prize") or {}).get("source") == "stand")), None)
    return game_lifecycle.issue_native_award(dynamo, game, player, "raffle")


def _email_message(game, player, award, sender):
    message = EmailMessage()
    message["From"] = format_sender(sender, os.environ.get("EMAIL_SENDER_NAME", ""))
    message["To"] = player["email"]
    message["Subject"] = "Resultado del sorteo"
    message.set_content(
        f"¡Enhorabuena! Has ganado {award['prize']['name']} en el sorteo de "
        f"{game.get('gameName') or 'tu partida'}.\n\n"
        "Vuelve a abrir la página de la partida para consultar cómo recoger tu premio."
    )
    return message.as_bytes()


def process(dynamo, row):
    entries = [dict(entry) for entry in row["entries"]]
    cursor = int(row.get("cursor", 0))
    if cursor >= len(entries):
        rewards.task_checkpoint(dynamo, row, changes={"state": "complete"})
        return
    pid = entries[cursor]["playerId"]
    if row.get("stage") in ("sending_instagram", "sending_email"):
        _finish(dynamo, row, entries, cursor, "uncertain")
        return
    game = dynamo.Table(os.environ["GAMES_TABLE"]).get_item(
        Key={"gameId": row["gameId"]}, ConsistentRead=True,
    ).get("Item") or {}
    player = dynamo.Table(os.environ["GAMEPLAYER_TABLE"]).get_item(
        Key={"gameId": row["gameId"], "playerId": pid}, ConsistentRead=True,
    ).get("Item") or {}
    if (not game or game.get("ownerUserId") != row["ownerUserId"] or not player
            or not any(w.get("playerId") == pid for w in game.get("raffleWinners", []) if isinstance(w, dict))):
        _finish(dynamo, row, entries, cursor, "manual")
        return
    if not row.get("grantJobId"):
        winner = next(w for w in game["raffleWinners"] if isinstance(w, dict) and w.get("playerId") == pid)
        _mark_native_winner(dynamo, game, player, winner.get("wonAt") or row["createdAt"])
    award = _winner_award(dynamo, game, player, row)
    if not award:
        created = instagram._parse_iso(row.get("createdAt"))
        if created and time.time() - created.timestamp() < 300:
            _defer(dynamo, row)
        else:
            _finish(dynamo, row, entries, cursor, "prize_unavailable")
        return
    channels = rewards.award_notification_channels(game, award)
    if channels.get("email"):
        state = award.get("emailState")
        if state == "accepted":
            _finish(dynamo, row, entries, cursor, "email_sent")
        elif state in ("pending", "sending"):
            _defer(dynamo, row)
        else:
            _finish(dynamo, row, entries, cursor, "manual")
        return
    if channels.get("play"):
        _finish(dynamo, row, entries, cursor, "on_screen")
        return
    linked = player.get("instagram") if isinstance(player.get("instagram"), dict) else {}
    if row.get("stage") != "email_fallback" and instagram.dm_enabled(game) and instagram.raffle_message_window_open(dynamo, game, player):
        _stage(dynamo, row, "sending_instagram")
        try:
            instagram.send_message(dynamo, game, linked["igsid"], {
                "text": f"Respuesta automática · ¡Enhorabuena! Has ganado {award['prize']['name']} en el sorteo. "
                        "Vuelve a la página de la partida para recoger tu premio.",
            })
        except instagram.InstagramTransientError:
            _finish(dynamo, row, entries, cursor, "uncertain")
            return
        except instagram.InstagramError:
            _stage(dynamo, row, "email_fallback")
        else:
            _finish(dynamo, row, entries, cursor, "instagram_sent")
            return
    email = player.get("email")
    sender = os.environ.get("EMAIL_SENDER_ADDRESS")
    if (not player.get("verifiedAt") or player.get("verificationMethod") != "email-code"
            or not is_valid_email(email or "") or not sender
            or os.environ.get("REWARD_EMAIL_ENABLED", os.environ.get("STACK_REWARD_EMAIL_ENABLED", "false")).lower() != "true"):
        _finish(dynamo, row, entries, cursor, "manual")
        return
    try:
        message = _email_message(game, player, award, sender)
    except (KeyError, TypeError, ValueError):
        _finish(dynamo, row, entries, cursor, "manual")
        return
    _stage(dynamo, row, "sending_email")
    try:
        result = boto3.client(
            "ses", region_name="us-east-1",
            config=Config(retries={"mode": "standard", "total_max_attempts": 1}, connect_timeout=5, read_timeout=10),
        ).send_raw_email(Source=sender, Destinations=[email], RawMessage={"Data": message})
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code")
        status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        rejected = code in ("MessageRejected", "MailFromDomainNotVerifiedException",
                            "AccessDenied", "AccessDeniedException", "InvalidParameterValue", "ValidationError")
        _finish(dynamo, row, entries, cursor, "manual" if rejected and status < 500 else "uncertain")
        return
    except BotoCoreError:
        _finish(dynamo, row, entries, cursor, "uncertain")
        return
    _finish(dynamo, row, entries, cursor, "email_sent" if result.get("MessageId") else "uncertain")
