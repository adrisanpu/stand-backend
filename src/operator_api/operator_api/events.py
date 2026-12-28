import random
import secrets

from boto3.dynamodb.conditions import Key
from botocore.exceptions import ClientError

from stand_common import game_deletion, game_lifecycle, game_styles, home_canvas, rewards as stack_prizes
from stand_common.game_access import GameAccessError, access_for_create
from stand_common.game_runtime.registry import GAMES
from stand_common.utils import (
    JOIN_CODE_ALPHABET, JOIN_CODE_LENGTH, _get_claims, _iso_now, _read_json_body, _resp, log,
    normalize_participant_fields, validate_participant_phone_requirement,
)

from operator_api import event_setup, game_settings, resources

JOIN_CODE_MAX_ATTEMPTS = 10


def _new_join_code(length: int = JOIN_CODE_LENGTH) -> str:
    return "".join(random.choice(JOIN_CODE_ALPHABET) for _ in range(length))


def _load_default_quiz_from_catalog(game_type: str, game_id: str):
    """
    Returns (quizOrder, quizQuestions) or (None, None)
    """
    # TODO: now hardcoded to use always v1
    catalog_id = f"{game_type}#QUIZ#v1"

    items = []
    last = None
    while True:
        kwargs = {
            "KeyConditionExpression": Key("catalogId").eq(catalog_id),
        }
        if last:
            kwargs["ExclusiveStartKey"] = last

        resp = resources.catalog_table.query(**kwargs)
        items.extend(resp.get("Items") or [])
        last = resp.get("LastEvaluatedKey")
        if not last:
            break

    if not items:
        return None, None

    # ordenar por orderIndex
    items.sort(key=lambda x: int(x.get("orderIndex", 0)))

    quiz_order = []
    quiz_questions = {}

    for it in items:
        qid = it.get("questionId")
        text = it.get("text")
        options = it.get("options") or []

        if not qid or not text or not options:
            continue

        quiz_order.append(qid)

        quiz_questions[qid] = {
            "text": text,
            "options": [
                {
                    "title": o["title"],
                    "payload": f"{game_id}_{qid}_{o['answerId']}",
                }
                for o in options
            ],
        }

    if not quiz_order:
        return None, None

    return quiz_order, quiz_questions


def create(event):
    """
    Create game (auth required).
    body: { "gameType": "...", "gameName": "..."? }
    - gameId is a 6-char alphanumeric join code (PK).
    - FREE plan: max 1 game (uses GSI_OWNER).
    - Optional uniqueness check for gameName if you created GSI_GAMENAME.
    """
    body = _read_json_body(event)
    if body is None:
        return _resp(400, {"error": "Invalid JSON body"})

    claims = _get_claims(event)
    owner_user_id = (claims.get("sub") or "").strip()
    if not owner_user_id:
        return _resp(401, {"error": "Missing sub claim (unauthorized)"})

    game_type_raw = (body.get("gameType") or "").strip()
    game_name = (body.get("gameName") or "").strip()

    if not game_type_raw:
        return _resp(400, {"error": "Missing required field 'gameType'."})

    game_type = game_type_raw.upper()
    if game_type not in resources.SUPPORTED_GAME_TYPES:
        return _resp(400, {
            "error": f"Unsupported gameType '{game_type_raw}'.",
            "supportedGameTypes": sorted(resources.SUPPORTED_GAME_TYPES),
        })

    if "showRaffleOnHome" in body and type(body["showRaffleOnHome"]) is not bool:
        return _resp(400, {"error": "showRaffleOnHome must be a boolean."})

    if ("playMode" in body and body["playMode"] is None) or (
        "joinChannel" in body and body["joinChannel"] is None
    ):
        return _resp(400, {"error": "playMode must be 'mobile' and joinChannel must be 'web'."})
    try:
        access = access_for_create(game_type, body.get("playMode"), body.get("joinChannel"))
    except GameAccessError as exc:
        return _resp(400, {"error": str(exc)})

    try:
        if "participantFields" in body and body["participantFields"] is None:
            raise ValueError("participantFields must be an object.")
        participant_fields = normalize_participant_fields(game_type, body.get("participantFields"), strict=True)
        if "participantFields" in body:
            from stand_common import kivly_registration
            resolved = kivly_registration.apply_account_settings(
                resources.dynamodb, {"gameType": game_type, "ownerUserId": owner_user_id},
            )
            validate_participant_phone_requirement(resolved, participant_fields)
    except ValueError as exc:
        return _resp(400, {"error": str(exc)})

    plugin = GAMES[game_type]
    try:
        style = game_styles.resolve(game_type, body)
        config = game_settings.configure(plugin, body.get("settings", {}), owner_user_id)
    except ValueError as exc:
        return _resp(400, {"error": str(exc)})

    # Plan enforcement: FREE => only 1 game
    user_item = resources.get_user(owner_user_id)
    is_pro = resources.is_user_pro(user_item)

    if not is_pro:
        try:
            q = resources.games_table.query(
                IndexName=resources.GSI_OWNER,
                KeyConditionExpression=Key("ownerUserId").eq(owner_user_id),
                Limit=1,
                ProjectionExpression="gameId",
            )
        except ClientError as e:
            log("Owner query failed", {"error": str(e)})
            return _resp(500, {"error": "OwnerQueryFailed", "detail": str(e)})

        if q.get("Items"):
            return _resp(403, {
                "error": "FREE plan limit reached",
                "detail": "On FREE you can only create 1 game. Upgrade to create more."
            })

    # Optional: enforce unique gameName (ONLY if you created gsi-gameName)
    if game_name:
        try:
            existing = resources.games_table.query(
                IndexName=resources.GSI_GAMENAME,
                KeyConditionExpression=Key("gameName").eq(game_name),
                Limit=1,
                ProjectionExpression="gameId",
            )
            if existing.get("Items"):
                return _resp(409, {"error": "Game name already exists.", "gameName": game_name})
        except ClientError as e:
            log("GameName uniqueness check failed", {"error": str(e)})
            return _resp(500, {"error": "GameNameCheckFailed", "detail": str(e)})

    now = _iso_now()
    max_players = 25 if not is_pro else 9000

    # Generate unique join code (gameId) with retries
    game_id = None
    last_err = None

    for _ in range(JOIN_CODE_MAX_ATTEMPTS):
        candidate = _new_join_code()
        item = {
            "gameId": candidate,
            "ownerUserId": owner_user_id,
            "gameType": game_type,
            "gameName": game_name or None,
            "isActive": True,
            "maxPlayers": max_players,
            "configRevision": 0,
            "gameVersion": plugin.version,
            **style,
            "raffleWinners": [],
            "showRaffleOnHome": body.get("showRaffleOnHome", True),
            "homeCanvas": home_canvas.initial(),
            "homeTemplateVersion": home_canvas.TEMPLATE_VERSION,
            "setupReview": event_setup.initial_setup_review(),
            "requiresValidation": not plugin.evidence,
            "playMode": access["playMode"],
            "joinChannel": access["joinChannel"],
            "createdAt": now,
            "updatedAt": now,
        }
        if config is not None:
            item["type"] = {game_type: config}
            if "maxPlayers" in config:
                item["maxPlayers"] = config["maxPlayers"]
        item = {k: v for k, v in item.items() if v is not None}

        quiz_order, quiz_questions = _load_default_quiz_from_catalog(game_type, candidate)

        if quiz_order:
            item["quizOrder"] = quiz_order
            item["quizQuestions"] = quiz_questions

        item["participantFields"] = participant_fields
        item["kivly"] = {"enabled": False}

        try:
            resources.games_table.put_item(
                Item=item,
                ConditionExpression="attribute_not_exists(gameId)",
            )
            game_id = candidate
            public_item = {
                key: value for key, value in item.items()
                if key not in {"validationCodes", "validationCodesInitialized", "validationCodeCounter", "validationCodeOffset",
                               "visualScenario", "visualAssets", "empareja2PackId",
                               "empareja2ScenarioPackId", "empareja2ElementsPackId"}
            }
            public_item["setupReview"] = event_setup.review_for_client(public_item["setupReview"], 1)
            return _resp(201, {"message": "Game created successfully", "game": public_item})
        except ClientError as e:
            code = e.response["Error"]["Code"]
            if code == "ConditionalCheckFailedException":
                # collision -> retry
                last_err = e
                continue
            last_err = e
            log("Create failed", {"error": str(e)})
            return _resp(500, {"error": "CreateFailed", "detail": str(e)})

    log("Join code generation exhausted", {"error": str(last_err) if last_err else "unknown"})
    return _resp(500, {
        "error": "GameIdGenerationFailed",
        "detail": "Unable to generate unique join code. Retry."
    })


def delete(event):
    """
    Archive, or explicitly permanently delete an archived event (owner only).
    """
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

    try:
        item = resources.games_table.get_item(Key={"gameId": game_id}, ConsistentRead=True).get("Item")
        if not item or item.get("ownerUserId") != owner_user_id:
            return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
        if "permanent" in body:
            if (body.get("permanent") is not True or set(body) != {"gameId", "permanent", "confirmation"}
                    or not isinstance(body.get("confirmation"), str) or not body["confirmation"]
                    or body.get("confirmation") != item.get("gameName")):
                return _resp(400, {"error": "PermanentDeletionConfirmationRequired"})
            game_deletion.permanent_delete(resources.dynamodb, item, resources.prize_s3, resources.PLAYER_TOKEN_SECRET)
            return _resp(200, {"message": "Game permanently deleted successfully", "gameId": game_id})
        if set(body) != {"gameId"}:
            return _resp(400, {"error": "Archive requires only gameId."})
        game_lifecycle.archive(resources.dynamodb, item)
    except stack_prizes.PrizeError as exc:
        return _resp(exc.status, {"error": exc.code})
    except ClientError as e:
        if e.response["Error"]["Code"] == "ConditionalCheckFailedException":
            return _resp(404, {"error": "Game not found (or not owner)", "gameId": game_id})
        log("Delete failed", {"error": str(e)})
        return _resp(500, {"error": "DeleteFailed", "detail": str(e)})

    return _resp(200, {"message": "Game archived successfully", "gameId": game_id})
