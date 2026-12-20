import importlib.util
import json
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError


ROOT = Path(__file__).parent.parent


def _load(name, *parts):
    path = ROOT.joinpath(*parts)
    import sys

    if str(path.parent) not in sys.path:
        sys.path.insert(0, str(path.parent))
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    assert spec and spec.loader
    spec.loader.exec_module(module)
    return module


def _http_event(method, body=None, *, sub="owner", query=None):
    return {
        "httpMethod": method, "rawPath": "/v2/events/GAME01/quiz",
        "queryStringParameters": query or {},
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": sub}}}},
        "body": json.dumps(body) if body is not None else None,
    }


def test_validation_preflight_does_not_require_a_game():
    validate = _load("audit_validate", "src", "participant_api", "lambda_function.py")
    response = validate.lambda_handler({"requestContext": {"http": {"method": "OPTIONS"}}}, None)
    assert response["statusCode"] == 204
    assert response["body"] == ""


def test_quiz_owner_only_for_http_reads_and_configuration(monkeypatch):
    quiz = _load("audit_quiz", "src", "forms_api", "lambda_function.py")
    monkeypatch.setattr(quiz, "_get_quiz_meta", lambda _game_id: ([], {}, {"ownerUserId": "owner"}))

    get_response = quiz.lambda_handler(_http_event("GET", sub="intruder", query={"gameId": "GAME01"}), None)
    post_response = quiz.lambda_handler(
        _http_event("POST", {"gameId": "GAME01", "questions": [{"id": "q1"}]}, sub="intruder"),
        None,
    )
    assert get_response["statusCode"] == post_response["statusCode"] == 403


def test_raffle_and_score_require_game_owner(monkeypatch):
    raffle = _load("audit_raffle", "src", "draws_api", "lambda_function.py")
    monkeypatch.setattr(raffle, "_get_game", lambda _game_id: {"ownerUserId": "owner"})
    raffle_response = raffle.draw(
        _http_event("POST", {"gameId": "GAME01", "numberOfWinners": 1}, sub="intruder"),
    )
    assert raffle_response["statusCode"] == 403

    from stand_common.game_runtime import scoring as score
    monkeypatch.setattr(score, "_get_game_meta", lambda _game_id: {"ownerUserId": "owner", "gameType": "T1MER"})
    monkeypatch.setattr(score.t1mer, "store_score", MagicMock())
    score_response = score.operator(
        _http_event("POST", {"gameId": "GAME01", "playerId": 1, "timer": 1, "score": 1}, sub="intruder"),
    )
    assert score_response["statusCode"] == 403
    score.t1mer.store_score.assert_not_called()



def test_user_media_bootstrap_preserves_concurrently_created_paid_user():
    media = _load("audit_user_media", "src", "media_api", "lambda_function.py")
    table = MagicMock()
    paid_user = {"userId": "user-1", "plan": "EVENT_24H", "activeUntil": "2099-01-01T00:00:00Z"}
    table.get_item.side_effect = [{}, {"Item": paid_user}]
    table.put_item.side_effect = ClientError(
        {"Error": {"Code": "ConditionalCheckFailedException"}},
        "PutItem",
    )

    user, _ = media._load_user_with_media(table, "user-1")
    assert user["plan"] == "EVENT_24H"
    assert user["activeUntil"] == paid_user["activeUntil"]
    table.put_item.assert_called_once()


def test_user_media_rejects_over_limit_upload_size():
    media = _load("audit_media_size", "src", "media_api", "lambda_function.py")
    media.USERS_TABLE = "users"
    media.USER_MEDIA_BUCKET = "bucket"
    media.dynamodb = MagicMock()
    table = MagicMock()
    table.get_item.return_value = {"Item": {"userId": "owner", "media": media._empty_media()}}
    media.dynamodb.Table.return_value = table
    media.s3 = MagicMock()

    response = media.lambda_handler(
        _http_event(
            "POST",
            {"files": [{"kind": "logo", "fileName": "logo.png", "contentType": "image/png", "sizeBytes": media.MAX_LOGO_SIZE + 1}]},
            query={"action": "upload-url"},
        ),
        None,
    )
    assert response["statusCode"] == 400
    media.s3.generate_presigned_post.assert_not_called()


def test_user_media_registration_rejects_foreign_s3_key(monkeypatch):
    media = _load("audit_media_key", "src", "media_api", "lambda_function.py")
    table = MagicMock()
    monkeypatch.setattr(media, "_load_user_with_media", lambda *_args: ({"userId": "owner"}, media._empty_media()))
    response = media._handle_register(
        {"body": json.dumps({"items": [{"id": "m1", "kind": "logo", "key": "users/other/logos/x.png"}]})},
        table,
        "owner",
    )
    assert response["statusCode"] == 400
    table.update_item.assert_not_called()




def test_t1mer_score_response_uses_submitted_timer():
    from stand_common.games.t1mer import scoring as t1mer
    table = MagicMock()
    table.get_item.return_value = {"Item": {"instagramUsername": "@one"}}
    table.query.return_value = {
        "Items": [
            {"playerId": 1, "type": {"T1MER": {"score": 50, "timer": 4.5}}},
            {"playerId": 2, "type": {"T1MER": {"score": 1, "timer": 99}}},
        ]
    }

    result = t1mer.store_score(
        "GAME01",
        "T1MER",
        table,
        {"playerId": 1, "timer": "4.5", "score": 50},
        lambda *_args: None,
    )
    assert result["timer"] == 4.5
    assert result["rank"] == 2


def test_t1mer_rejects_non_finite_timer_before_writing():
    from stand_common.games.t1mer import scoring as t1mer
    table = MagicMock()
    result = t1mer.store_score(
        "GAME01",
        "T1MER",
        table,
        {"playerId": 1, "timer": "NaN", "score": 1},
        lambda *_args: None,
    )
    assert result["error"] == "invalid_timer"
    table.update_item.assert_not_called()


def test_validation_codes_are_unique_and_reserved_atomically():
    from stand_common import event_runtime
    from tests.email_fake import FakeDynamo, FakeDynamoError

    db = FakeDynamo()
    first = {"gameId": "GAME01", "playerId": 1, "validationCode": 3500}
    second = {**first, "playerId": 2}
    commit = db.meta.client.transact_write_items
    commit(TransactItems=event_runtime.join_actions(first, 2, "first"))
    with pytest.raises(FakeDynamoError):
        commit(TransactItems=event_runtime.join_actions(second, 2, "second"))
    assert event_runtime.read(db, "GAME01")["playersCount"] == 1
    commit(TransactItems=event_runtime.removal_actions(db, first))
    assert event_runtime.read(db, "GAME01")["lastPlayerId"] == 1
    commit(TransactItems=event_runtime.join_actions(second, 2, "second"))
    with pytest.raises(FakeDynamoError):
        commit(TransactItems=event_runtime.removal_actions(db, first))
    assert event_runtime.read(db, "GAME01")["playersCount"] == 1
    assert db.Table("runtime").get_item(Key={"gameId": "GAME01", "key": "CODE#3500"})["Item"]["playerId"] == 2


def test_validation_code_lookup_wraps_and_finds_a_gap_after_a_full_page(monkeypatch):
    from stand_common import event_runtime
    from tests.email_fake import FakeDynamo

    db = FakeDynamo()
    monkeypatch.setattr(event_runtime.secrets, "randbelow", lambda _: 8999)
    for code in [9999, *range(1000, 1103)]:
        db.seed("runtime", {"gameId": "GAME01", "key": f"CODE#{code}", "playerId": code})
    assert event_runtime.available_code(db, "GAME01") == 1103


def test_score_rejects_participant_token_for_another_player(monkeypatch):
    from stand_common.utils import issue_player_token

    from stand_common.game_runtime import scoring as score
    monkeypatch.setattr(score, "_get_game_meta", lambda _: {"ownerUserId": "owner", "gameType": "T1MER"})
    monkeypatch.setattr(score.t1mer, "store_score", MagicMock())
    event = _http_event("POST", {"gameId": "GAME01", "playerId": 2, "timer": 1, "score": 1}, sub="")
    event["playerToken"] = issue_player_token("GAME01", 1, "test-secret")
    assert score.operator(event)["statusCode"] == 403
    score.t1mer.store_score.assert_not_called()


def test_stripe_grant_uses_atomic_dedupe_and_entitlement_transaction():
    webhook = _load("audit_stripe", "src", "stripe_webhook", "lambda_function.py")
    webhook.USERS_TABLE = "users"
    webhook.STRIPE_EVENTS_TABLE = "stripe-events"
    users = MagicMock()
    events = MagicMock()
    client = MagicMock()
    users.meta.client = client
    users.get_item.return_value = {"Item": {"userId": "u1"}}
    webhook.dynamodb = MagicMock()
    webhook.dynamodb.Table.side_effect = lambda name: {"users": users, "stripe-events": events}[name]

    assert webhook._grant_paid_access("u1", "evt_1", {"id": "cs_1"})
    transaction = client.transact_write_items.call_args.kwargs["TransactItems"]
    assert transaction[0]["Put"]["Item"]["eventId"] == {"S": "evt_1"}
    assert transaction[1]["Update"]["ConditionExpression"] == "attribute_not_exists(activeUntil)"
    assert transaction[1]["Update"]["ExpressionAttributeValues"][":lastCheckoutSessionId"] == {"S": "cs_1"}


def test_stripe_duplicate_event_is_acknowledged_without_second_grant():
    webhook = _load("audit_stripe_duplicate", "src", "stripe_webhook", "lambda_function.py")
    webhook.USERS_TABLE = "users"
    webhook.STRIPE_EVENTS_TABLE = "stripe-events"
    users = MagicMock()
    events = MagicMock()
    users.get_item.return_value = {"Item": {"userId": "u1"}}
    users.meta.client.transact_write_items.side_effect = ClientError(
        {"Error": {"Code": "TransactionCanceledException"}},
        "TransactWriteItems",
    )
    events.get_item.return_value = {"Item": {"eventId": "evt_1"}}
    webhook.dynamodb = MagicMock()
    webhook.dynamodb.Table.side_effect = lambda name: {"users": users, "stripe-events": events}[name]

    assert not webhook._grant_paid_access("u1", "evt_1", {})
    users.meta.client.transact_write_items.assert_called_once()


def test_checkout_passes_stripe_idempotency_key():
    checkout = _load("audit_checkout", "src", "billing_checkout", "lambda_function.py")
    checkout.USERS_TABLE = "users"
    checkout.STRIPE_SECRET_KEY = "sk_test"
    checkout.STRIPE_PRICE_ID = "price"
    checkout.STRIPE_SUCCESS_URL = "https://success"
    checkout.STRIPE_CANCEL_URL = "https://cancel"
    checkout.dynamodb = MagicMock()
    table = MagicMock()
    table.get_item.return_value = {"Item": {"userId": "u1", "plan": "FREE"}}
    checkout.dynamodb.Table.return_value = table
    checkout.stripe.checkout.Session.create.return_value = {"id": "cs_1", "url": "https://checkout"}
    event = _http_event("POST", sub="u1")
    event["requestContext"]["requestId"] = "request-1"

    response = checkout.handle_checkout(event)
    assert response["statusCode"] == 200
    assert checkout.stripe.checkout.Session.create.call_args.kwargs["idempotency_key"] == "checkout_u1_request-1"
