"""Unit tests for the lean Instagram integration (Meta Unified Login, webhooks, prizes, analytics)."""

import hashlib
import hmac
import importlib.util
import json
from pathlib import Path
import time
from urllib.parse import parse_qs, urlparse

import pytest

from stand_common import instagram, stack_prizes
from tests.email_fake import FakeDynamoError
from tests.stack_prize_fake import PrizeDynamo, PrizeTable

BACKEND_ROOT = Path(__file__).resolve().parents[1]


class InstagramTable(PrizeTable):
    """Extends PrizeTable with DynamoDB delete_item ConditionExpression/ReturnValues and OR/>= checks."""

    def _eval_clause(self, item, clause, names, values):
        clause = clause.strip()
        if not clause:
            return True
        if " OR " in clause:
            return any(self._eval_clause(item, part, names, values) for part in clause.split(" OR "))
        if clause.startswith("attribute_not_exists("):
            return self.read(item, clause[21:-1], names) is None
        if clause.startswith("attribute_exists("):
            return self.read(item, clause[17:-1], names) is not None
        if " >= " in clause:
            left, right = clause.split(" >= ")
            actual = self.read(item, left, names)
            return actual is not None and actual >= values[right]
        left, right = clause.split(" = ")
        return self.read(item, left, names) == values[right]

    def check(self, item, ConditionExpression, names, values):
        for test in ConditionExpression.split(" AND "):
            if not self._eval_clause(item, test, names, values):
                from botocore.exceptions import ClientError
                raise ClientError({"Error": {"Code": "ConditionalCheckFailedException"}}, "Check")

    def delete_item(self, Key, ConditionExpression="", ExpressionAttributeNames=None,
                    ExpressionAttributeValues=None, ReturnValues=None, **_):
        key = self.key(Key)
        existing = self.rows.get(key)
        if ConditionExpression:
            self.check(existing, ConditionExpression, ExpressionAttributeNames or {},
                       ExpressionAttributeValues or {})
        removed = self.rows.pop(key, None)
        if ReturnValues == "ALL_OLD" and removed is not None:
            return {"Attributes": removed}
        return {}


class InstagramDynamo(PrizeDynamo):
    def Table(self, name):
        if name not in self.tables:
            self.tables[name] = InstagramTable(self, name)
        return self.tables[name]


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, BACKEND_ROOT / rel_path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class FakeSecretsManager:
    def __init__(self):
        self.secrets = {}
        self.deleted = []

    def create_secret(self, Name, SecretString):
        arn = f"arn:aws:secretsmanager:us-east-1:123456789012:secret:{Name}"
        self.secrets[arn] = SecretString
        self.secrets[Name] = SecretString
        return {"ARN": arn}

    def get_secret_value(self, SecretId):
        if SecretId not in self.secrets:
            from botocore.exceptions import ClientError
            raise ClientError({"Error": {"Code": "ResourceNotFoundException"}}, "GetSecretValue")
        return {"SecretString": self.secrets[SecretId]}

    def delete_secret(self, SecretId, ForceDeleteWithoutRecovery=True):
        self.deleted.append(SecretId)
        self.secrets.pop(SecretId, None)
        return {}


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("STAGE", "test")
    monkeypatch.setenv("USERS_TABLE", "users")
    monkeypatch.setenv("GAMES_TABLE", "games")
    monkeypatch.setenv("GAMEPLAYER_TABLE", "players")
    monkeypatch.setenv("STACK_PRIZES_TABLE", "stack-prizes")
    monkeypatch.setenv("EMAIL_VERIFICATION_TABLE", "verifications")
    monkeypatch.setenv("META_CREDENTIALS_STORE", "secretsmanager")
    monkeypatch.setenv("INSTAGRAM_CREDENTIALS_STORE", "secretsmanager")

    dynamo = InstagramDynamo()
    sm = FakeSecretsManager()
    sm.secrets["stand/test/meta"] = json.dumps({
        "appId": "meta-app-123",
        "appSecret": "super-secret-app-key",
        "configId": "cfg-999",
        "webhookVerifyToken": "verify-tok-xyz",
        "redirectUri": "https://playstand.app/admin/integrations",
    })
    monkeypatch.setattr(instagram.boto3, "client", lambda service, **_: sm)
    return dynamo, sm


def _auth_event(owner="owner-1", path="/v1/instagram", body=None, qs=None):
    ev = {
        "rawPath": path,
        "requestContext": {"authorizer": {"jwt": {"claims": {"sub": owner}}}},
    }
    if body is not None:
        ev["body"] = json.dumps(body)
    if qs is not None:
        ev["queryStringParameters"] = qs
    return ev


def test_oauth_exchange_uses_same_redirect_uri(monkeypatch):
    config = {
        "appId": "app-id",
        "appSecret": "app-secret",
        "configId": "config-id",
    }
    redirect_uri = "https://dev.playstand.app/admin/integrations"
    authorize_url = instagram.build_oauth_url(config, "state", redirect_uri)
    calls = []

    def graph_request(path, **kwargs):
        calls.append((path, kwargs))
        return {"access_token": "test-token"}

    monkeypatch.setattr(instagram, "_graph_request", graph_request)
    assert instagram.exchange_oauth_code(config, "auth-code", redirect_uri) == "test-token"
    assert calls == [("/oauth/access_token", {
        "method": "GET",
        "params": {
            "client_id": "app-id",
            "client_secret": "app-secret",
            "redirect_uri": parse_qs(urlparse(authorize_url).query)["redirect_uri"][0],
            "code": "auth-code",
        },
    })]


def test_oauth_start_callback_select_and_disconnect(env, monkeypatch):
    dynamo, sm = env
    dynamo.Table("users").put_item(Item={"userId": "owner-1"})

    # 1. Start OAuth issues single-use state and Unified Login URL.
    start_resp = instagram.handle_account(_auth_event(path="/v1/instagram/connect", body={}), "POST", dynamo)
    assert start_resp["statusCode"] == 200
    start_body = json.loads(start_resp["body"])
    assert "config_id=cfg-999" in start_body["authorizeUrl"]
    assert "prompt=login" in start_body["authorizeUrl"]
    state = start_body["authorizeUrl"].split("state=")[1].split("&")[0]

    # Wrong owner cannot consume the state.
    wrong_owner = instagram.handle_account(
        _auth_event(owner="other-owner", path="/v1/instagram/connect", body={"code": "abc", "state": state}),
        "POST", dynamo,
    )
    assert wrong_owner["statusCode"] == 400
    assert json.loads(wrong_owner["body"])["error"] == "InvalidOrExpiredOAuthState"

    # 2. Complete OAuth with 2 assigned accounts -> pending_selection; token never exposed.
    exchange_calls = []
    def exchange_code(cfg, code, redirect_uri):
        exchange_calls.append((code, redirect_uri))
        return "SUAT_SECRET_TOKEN"
    monkeypatch.setattr(instagram, "exchange_oauth_code", exchange_code)
    monkeypatch.setattr(instagram, "fetch_client_business_id", lambda tok: "biz-1")
    monkeypatch.setattr(instagram, "fetch_assigned_accounts", lambda tok: [
        {"id": "17840001", "username": "brand_one"},
        {"id": "17840002", "username": "brand_two"},
    ])
    cb_resp = instagram.handle_account(
        _auth_event(path="/v1/instagram/connect", body={"code": "code-1", "state": state}),
        "POST", dynamo,
    )
    assert cb_resp["statusCode"] == 200
    assert exchange_calls == [("code-1", "https://playstand.app/admin/integrations")]
    assert "SUAT_SECRET_TOKEN" not in cb_resp["body"]
    cb_data = json.loads(cb_resp["body"])["connection"]
    assert cb_data["status"] == "pending_selection"
    assert cb_data["connected"] is False
    assert len(cb_data["accounts"]) == 2

    # Replay of same state fails (single-use).
    replay = instagram.handle_account(
        _auth_event(path="/v1/instagram/connect", body={"code": "code-1", "state": state}),
        "POST", dynamo,
    )
    assert replay["statusCode"] == 400

    # 3. Select one account -> subscribes webhooks & marks connected.
    subscribed = []
    monkeypatch.setattr(instagram, "fetch_account_profile", lambda ig_id, tok: {
        "id": ig_id, "username": "brand_two", "followersCount": 500,
    })
    monkeypatch.setattr(instagram, "subscribe_account_webhooks", lambda ig_id, tok: subscribed.append(ig_id) or True)
    sel_resp = instagram.handle_account(_auth_event(path="/v1/instagram", body={"igAccountId": "17840002"}), "PUT", dynamo)
    assert sel_resp["statusCode"] == 200
    sel_conn = json.loads(sel_resp["body"])["connection"]
    assert sel_conn["connected"] is True
    assert sel_conn["username"] == "brand_two"
    assert sel_conn["webhookSubscribed"] is True
    assert subscribed == ["17840002"]

    # 4. Disconnect removes connection and deletes stored secret.
    del_resp = instagram.handle_account(_auth_event(path="/v1/instagram"), "DELETE", dynamo)
    assert del_resp["statusCode"] == 200
    assert json.loads(del_resp["body"])["connection"]["connected"] is False
    assert len(sm.deleted) == 1


def _seed_connected_game(dynamo, sm, *, game_id="GAME01", owner="owner-1", ig_id="17840001", username="mi_marca", initial_followers=1000):
    secret = sm.create_secret("stand/test/instagram/owner-1/tok", json.dumps({"accessToken": "SUAT_TOKEN"}))
    dynamo.Table("users").put_item(Item={
        "userId": owner,
        "instagramConnection": {
            "status": "connected",
            "igAccountId": ig_id,
            "username": username,
            "secretType": "secretsmanager",
            "secretArn": secret["ARN"],
            "webhookSubscribed": True,
        },
    })
    game = {
        "gameId": game_id,
        "ownerUserId": owner,
        "gameType": "STACK",
        "isActive": True,
        "stackPrizeState": "open",
        "stackPrizeProgram": {
            "version": 3,
            "catalog": [{"id": "p1", "source": "stand", "name": "Camiseta", "stockTotal": 10}],
            "rules": [{
                "id": "r-ig",
                "condition": "completed",
                "requireInstagramFollow": True,
                "groups": [{"allocations": [{"prizeId": "p1", "quantity": 1}]}],
            }],
            "storefrontUrl": "",
        },
        "instagram": {
            "enabled": True,
            "igAccountId": ig_id,
            "username": username,
            "activatedAt": "2026-04-01T10:00:00Z",
            "initialFollowersCount": initial_followers,
            "initialFollowersStatus": "ok",
            "initialFollowersAt": "2026-04-01T10:00:00Z",
        },
    }
    dynamo.Table("games").put_item(Item=game)
    return game


def test_webhook_verification_signature_referral_and_uniqueness(env, monkeypatch):
    dynamo, sm = env
    webhook_mod = _load_module("ig_webhook", "src/stand_prod_webhook_fn_instagram/lambda_function.py")
    monkeypatch.setattr(webhook_mod, "dynamo", dynamo)

    game = _seed_connected_game(dynamo, sm)
    p1 = {"gameId": "GAME01", "playerId": 1, "username": "Ana"}
    p2 = {"gameId": "GAME01", "playerId": 2, "username": "Luis"}
    dynamo.Table("players").put_item(Item=p1)
    dynamo.Table("players").put_item(Item=p2)

    # GET verification challenge.
    bad_get = webhook_mod.lambda_handler({
        "requestContext": {"http": {"method": "GET"}},
        "queryStringParameters": {"hub.mode": "subscribe", "hub.verify_token": "wrong", "hub.challenge": "999"},
    }, None)
    assert bad_get["statusCode"] == 403

    ok_get = webhook_mod.lambda_handler({
        "requestContext": {"http": {"method": "GET"}},
        "queryStringParameters": {"hub.mode": "subscribe", "hub.verify_token": "verify-tok-xyz", "hub.challenge": "999"},
    }, None)
    assert ok_get["statusCode"] == 200
    assert ok_get["body"] == "999"

    # Generate participant links.
    link1 = instagram.create_participant_link(dynamo, game, p1)["instagram"]
    link2 = instagram.create_participant_link(dynamo, game, p2)["instagram"]
    ref1 = link1["chatUrl"].split("ref=")[1]
    ref2 = link2["chatUrl"].split("ref=")[1]
    assert link1["chatUrl"].startswith("https://ig.me/mi_marca?ref=")

    # POST invalid signature -> 403.
    raw_payload = json.dumps({
        "object": "instagram",
        "entry": [{
            "id": "17840001",
            "messaging": [{
                "sender": {"id": "90001"},
                "message": {"text": "hola", "referral": {"ref": ref1}},
            }],
        }],
    })
    bad_sig = webhook_mod.lambda_handler({
        "requestContext": {"http": {"method": "POST"}},
        "headers": {"X-Hub-Signature-256": "sha256=deadbeef"},
        "body": raw_payload,
    }, None)
    assert bad_sig["statusCode"] == 403

    # Interaction alone with is_user_follow_business=False MUST NOT mark following.
    monkeypatch.setattr(instagram, "fetch_user_follow_status", lambda igsid, tok: {
        "username": "ana_ig", "isFollowing": False,
    })
    sig1 = "sha256=" + hmac.new(b"super-secret-app-key", raw_payload.encode("utf-8"), hashlib.sha256).hexdigest()
    ok_post = webhook_mod.lambda_handler({
        "requestContext": {"http": {"method": "POST"}},
        "headers": {"x-hub-signature-256": sig1},
        "body": raw_payload,
    }, None)
    assert ok_post["statusCode"] == 200
    saved_p1 = dynamo.Table("players").get_item(Key={"gameId": "GAME01", "playerId": 1})["Item"]
    assert saved_p1["instagram"]["followStatus"] == "not_following"
    assert saved_p1["instagram"]["isFollowing"] is False

    # Same IGSID trying to link to player 2 in the SAME event -> conflict!
    raw_payload2 = json.dumps({
        "object": "instagram",
        "entry": [{
            "id": "17840001",
            "messaging": [{
                "sender": {"id": "90001"},
                "postback": {"referral": {"ref": ref2}},
            }],
        }],
    })
    sig2 = "sha256=" + hmac.new(b"super-secret-app-key", raw_payload2.encode("utf-8"), hashlib.sha256).hexdigest()
    conflict_post = webhook_mod.lambda_handler({
        "requestContext": {"http": {"method": "POST"}},
        "headers": {"X-Hub-Signature-256": sig2},
        "body": raw_payload2,
    }, None)
    assert conflict_post["statusCode"] == 200
    saved_p2 = dynamo.Table("players").get_item(Key={"gameId": "GAME01", "playerId": 2})["Item"]
    assert saved_p2["instagram"]["followStatus"] == "conflict"
    assert saved_p2["instagram"]["isFollowing"] is False


def test_prize_allocation_enforces_follow_and_defers_transient_errors(env, monkeypatch):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    program = game["stackPrizeProgram"]
    # Add a second rule WITHOUT Instagram requirement to verify it is never blocked.
    program["rules"].append({
        "id": "r-plain",
        "condition": "completed",
        "groups": [{"allocations": [{"prizeId": "p1", "quantity": 1}]}],
    })
    dynamo.Table("games").put_item(Item=game)
    monkeypatch.setattr(stack_prizes, "enqueue", lambda row: True)
    monkeypatch.setattr(stack_prizes.prize_inventory, "capacity", lambda *a, **k: None)

    # Player 1: not linked -> IG rule not_eligible, plain rule allocated.
    p1 = {"gameId": "GAME01", "playerId": 1, "type": {"STACK": {"attempt": {"status": "finished"}}}}
    dynamo.Table("players").put_item(Item=p1)
    stack_prizes.allocate_rule(dynamo, game, p1, program, program["rules"][0], "job_1")
    stack_prizes.allocate_rule(dynamo, game, p1, program, program["rules"][1], "job_1")
    rows = stack_prizes.records(dynamo, "GAME01")
    ig_ledger = next(r for r in rows if r.get("kind") == "allocation" and r.get("ruleId") == "r-ig")
    plain_ledger = next(r for r in rows if r.get("kind") == "allocation" and r.get("ruleId") == "r-plain")
    assert ig_ledger["state"] == "not_eligible"
    assert ig_ledger["ineligibleReason"] == "instagram_not_linked"
    assert plain_ledger["state"] == "allocated"

    # Player 2: linked + following=True -> IG rule allocated.
    p2 = {
        "gameId": "GAME01", "playerId": 2,
        "type": {"STACK": {"attempt": {"status": "finished"}}},
        "instagram": {"igAccountId": "17840001", "igsid": "90002", "followStatus": "linked_unverified"},
    }
    dynamo.Table("players").put_item(Item=p2)
    monkeypatch.setattr(instagram, "fetch_user_follow_status", lambda igsid, tok: {
        "username": "fan2", "isFollowing": True,
    })
    stack_prizes.allocate_rule(dynamo, game, p2, program, program["rules"][0], "job_2")
    rows2 = stack_prizes.records(dynamo, "GAME01")
    p2_ledger = next(r for r in rows2 if r.get("kind") == "allocation" and r.get("playerId") == 2)
    assert p2_ledger["state"] == "allocated"

    # Player 3: transient Meta 503 error -> raises InstagramTransientError (no ledger written).
    p3 = {
        "gameId": "GAME01", "playerId": 3,
        "type": {"STACK": {"attempt": {"status": "finished"}}},
        "instagram": {"igAccountId": "17840001", "igsid": "90003", "followStatus": "linked_unverified"},
    }
    dynamo.Table("players").put_item(Item=p3)
    def _raise_transient(igsid, tok):
        raise instagram.InstagramTransientError("InstagramRateOrServerError", http_status=503)
    monkeypatch.setattr(instagram, "fetch_user_follow_status", _raise_transient)
    with pytest.raises(instagram.InstagramTransientError):
        stack_prizes.allocate_rule(dynamo, game, p3, program, program["rules"][0], "job_3")
    rows3 = stack_prizes.records(dynamo, "GAME01")
    assert not any(r.get("kind") == "allocation" and r.get("playerId") == 3 for r in rows3)


def test_validate_program_backward_compat_and_require_instagram_follow():
    meta = {"gameType": "STACK"}
    raw = {
        "version": 3,
        "catalog": [{"id": "p1", "source": "stand", "name": "Premio", "stockTotal": 5}],
        "rules": [
            {"id": "r1", "condition": "completed", "requireInstagramFollow": True,
             "groups": [{"allocations": [{"prizeId": "p1", "quantity": 1}]}]},
            {"id": "r2", "condition": "score", "scoreOperator": ">=", "scoreValue": 10, "requireInstagramFollow": False,
             "groups": [{"allocations": [{"prizeId": "p1", "quantity": 1}]}]},
        ],
        "storefrontUrl": "",
    }
    validated = stack_prizes.validate_program(raw, meta, None, [], False, [])
    assert validated["rules"][0]["requireInstagramFollow"] is True
    # False is omitted for full backward compatibility with legacy rules.
    assert "requireInstagramFollow" not in validated["rules"][1]

    bad = {**raw, "rules": [{**raw["rules"][0], "requireInstagramFollow": "yes"}]}
    with pytest.raises(stack_prizes.PrizeError) as exc:
        stack_prizes.validate_program(bad, meta, None, [], False, [])
    assert exc.value.code == "InvalidStackPrizeRule"


def test_event_analytics_separates_account_growth_and_verified_participants_and_handles_missing(env, monkeypatch):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm, initial_followers=1000)
    dynamo.Table("players").put_item(Item={
        "gameId": "GAME01", "playerId": 1,
        "instagram": {"igsid": "91", "followStatus": "following", "isFollowing": True},
    })
    dynamo.Table("players").put_item(Item={
        "gameId": "GAME01", "playerId": 2,
        "instagram": {"igsid": "92", "followStatus": "not_following", "isFollowing": False},
    })
    dynamo.Table("players").put_item(Item={
        "gameId": "GAME01", "playerId": 3,
        "instagram": {"igsid": "91", "followStatus": "conflict", "isFollowing": False},
    })
    dynamo.Table("players").put_item(Item={"gameId": "GAME01", "playerId": 4})

    monkeypatch.setattr(instagram, "fetch_account_profile", lambda ig_id, tok: {
        "id": ig_id, "username": "mi_marca", "followersCount": 1037,
    })
    analytics = instagram.get_event_analytics(dynamo, game)
    assert analytics["enabled"] is True
    assert analytics["accountFollowers"]["initial"] == 1000
    assert analytics["accountFollowers"]["current"] == 1037
    assert analytics["accountFollowers"]["netChange"] == 37
    assert analytics["accountFollowers"]["netChangeBasis"] == "current"
    assert analytics["participants"] == {
        "total": 4, "linked": 3, "verifiedFollowers": 1, "notFollowing": 1, "conflicts": 1,
    }

    # Missing initial snapshot must yield netChange=None (never fake 0).
    game_missing = {
        **game,
        "instagram": {**game["instagram"], "initialFollowersCount": None, "initialFollowersStatus": "unavailable"},
    }
    analytics_missing = instagram.get_event_analytics(dynamo, game_missing)
    assert analytics_missing["accountFollowers"]["initial"] is None
    assert analytics_missing["accountFollowers"]["netChange"] is None

    # Close captures finalFollowersCount and computes final delta.
    monkeypatch.setattr(instagram, "fetch_account_profile", lambda ig_id, tok: {
        "id": ig_id, "username": "mi_marca", "followersCount": 1052,
    })
    closed_ig = instagram.capture_close_followers(dynamo, game)
    assert closed_ig["finalFollowersCount"] == 1052
    closed_game = {**game, "stackPrizeState": "closed", "isActive": False, "instagram": closed_ig}
    closed_analytics = instagram.get_event_analytics(dynamo, closed_game)
    assert closed_analytics["accountFollowers"]["final"] == 1052
    assert closed_analytics["accountFollowers"]["netChange"] == 52
    assert closed_analytics["accountFollowers"]["netChangeBasis"] == "final"


def test_delivery_grant_defers_only_ig_rule_on_transient_error(env, monkeypatch):
    dynamo, sm = env
    delivery_mod = _load_module("ig_delivery", "src/stand_stack_prize_delivery/lambda_function.py")
    monkeypatch.setattr(delivery_mod, "dynamo", dynamo)
    monkeypatch.setattr(stack_prizes, "enqueue", lambda row: True)
    monkeypatch.setattr(stack_prizes.prize_inventory, "capacity", lambda *a, **k: None)

    game = _seed_connected_game(dynamo, sm)
    game["stackPrizeProgram"]["rules"].append({
        "id": "r-plain",
        "condition": "completed",
        "groups": [{"allocations": [{"prizeId": "p1", "quantity": 1}]}],
    })
    dynamo.Table("games").put_item(Item=game)
    player = {
        "gameId": "GAME01", "playerId": 7,
        "type": {"STACK": {"attempt": {"status": "finished"}}},
        "instagram": {"igAccountId": "17840001", "igsid": "90007", "followStatus": "linked_unverified"},
    }
    dynamo.Table("players").put_item(Item=player)

    job = {
        "gameId": "GAME01", "id": "job#attempt#7", "kind": "job",
        "ownerUserId": "owner-1",
        "condition": "finish",
        "program": game["stackPrizeProgram"],
        "winners": [{"playerId": 7}],
        "work": "pending",
    }
    dynamo.Table("stack-prizes").put_item(Item=job)

    def _transient(igsid, tok):
        raise instagram.InstagramTransientError("InstagramTimeout", http_status=503)
    monkeypatch.setattr(instagram, "fetch_user_follow_status", _transient)

    delivery_mod.grant(job)

    rows = stack_prizes.records(dynamo, "GAME01")
    plain_alloc = [r for r in rows if r.get("kind") == "allocation" and r.get("ruleId") == "r-plain"]
    ig_alloc = [r for r in rows if r.get("kind") == "allocation" and r.get("ruleId") == "r-ig"]
    updated_job = dynamo.Table("stack-prizes").get_item(Key={"gameId": "GAME01", "id": "job#attempt#7"})["Item"]
    # Non-IG rule succeeded immediately; IG rule deferred and job remains pending for retry!
    assert len(plain_alloc) == 1 and plain_alloc[0]["state"] == "allocated"
    assert len(ig_alloc) == 0
    assert updated_job["work"] == "pending"
    assert updated_job["instagramRetryAttempts"] == 1


def test_template_wires_instagram_routes_and_webhook():
    template = (BACKEND_ROOT / "template.yaml").read_text(encoding="utf-8")
    assert "StandProdWebhookFnInstagram:" in template
    assert "Path: /webhook/instagram" in template
    assert "Path: /v1/instagram" in template
    assert "Path: /v1/instagram/connect" in template
    assert "Path: /v1/game/instagram/analytics" in template
    assert "Path: /v1/public/instagram/link" in template
    assert "Path: /v1/public/instagram/check" in template
