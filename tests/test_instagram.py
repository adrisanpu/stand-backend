"""Unit tests for the lean Instagram integration (Meta Unified Login, webhooks, prizes, analytics)."""

import hashlib
import hmac
import importlib.util
import json
from pathlib import Path
import time
from urllib.parse import parse_qs, urlparse

import pytest

from stand_common import instagram, rewards as stack_prizes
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
        if " <= " in clause:
            left, right = clause.split(" <= ")
            actual = self.read(item, left, names)
            return actual is not None and actual <= values[right]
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
    monkeypatch.setenv("AWARDS_TABLE", "stack-prizes")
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


def _auth_event(owner="owner-1", path="/v2/instagram", body=None, qs=None):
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
    start_resp = instagram.handle_account(_auth_event(path="/v2/instagram/connect", body={}), "POST", dynamo)
    assert start_resp["statusCode"] == 200
    start_body = json.loads(start_resp["body"])
    assert "config_id=cfg-999" in start_body["authorizeUrl"]
    assert "prompt=login" in start_body["authorizeUrl"]
    state = start_body["authorizeUrl"].split("state=")[1].split("&")[0]

    # Wrong owner cannot consume the state.
    wrong_owner = instagram.handle_account(
        _auth_event(owner="other-owner", path="/v2/instagram/connect", body={"code": "abc", "state": state}),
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
        _auth_event(path="/v2/instagram/connect", body={"code": "code-1", "state": state}),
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
        _auth_event(path="/v2/instagram/connect", body={"code": "code-1", "state": state}),
        "POST", dynamo,
    )
    assert replay["statusCode"] == 400

    # 3. Select one account -> subscribes webhooks & marks connected.
    subscribed = []
    monkeypatch.setattr(instagram, "fetch_account_profile", lambda ig_id, tok: {
        "id": ig_id, "username": "brand_two", "followersCount": 500,
    })
    monkeypatch.setattr(instagram, "subscribe_account_webhooks", lambda ig_id, tok: subscribed.append(ig_id) or True)
    sel_resp = instagram.handle_account(_auth_event(path="/v2/instagram", body={"igAccountId": "17840002"}), "PUT", dynamo)
    assert sel_resp["statusCode"] == 200
    sel_conn = json.loads(sel_resp["body"])["connection"]
    assert sel_conn["connected"] is True
    assert sel_conn["username"] == "brand_two"
    assert sel_conn["webhookSubscribed"] is True
    assert subscribed == ["17840002"]

    # 4. Disconnect removes connection and deletes stored secret.
    del_resp = instagram.handle_account(_auth_event(path="/v2/instagram"), "DELETE", dynamo)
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
        "rewardState": "open",
        "rewardProgram": {
            "version": 3,
            "catalog": [{"id": "p1", "source": "stand", "name": "Camiseta", "stockTotal": 10}],
            "rules": [{
                "id": "r-ig",
                "condition": "completed",
                "requireInstagramFollow": True,
                "instagramFollowRequired": True,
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
    webhook_mod = _load_module("ig_webhook", "src/instagram_webhook/lambda_function.py")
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
    assert link1["chatUrl"] == f"https://ig.me/m/mi_marca?ref={ref1}"
    saved = dynamo.Table("players").get_item(Key={"gameId": game["gameId"], "playerId": 1})["Item"]
    assert instagram.create_participant_link(dynamo, game, saved)["instagram"]["chatUrl"] == link1["chatUrl"]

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
    monkeypatch.setattr(instagram, "fetch_user_follow_status", lambda igsid, tok: {
        "username": None, "isFollowing": False,
    })
    relink = json.loads(raw_payload)
    relink["entry"][0]["messaging"][0]["sender"]["id"] = "90004"
    assert instagram.process_webhook_payload(dynamo, relink)["matched"] == 1
    relinked = dynamo.Table("players").get_item(Key={"gameId": "GAME01", "playerId": 1})["Item"]
    assert instagram.linked_username(relinked) is None


def test_follow_verification_does_not_overwrite_concurrent_raffle_link(env, monkeypatch):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    player = {"gameId": "GAME01", "playerId": 1,
              "instagram": {"igAccountId": "17840001", "igsid": "90001", "ref": "prize-ref"}}
    dynamo.Table("players").put_item(Item=player)

    def follow_status(*_):
        dynamo.Table("players").update_item(
            Key={"gameId": "GAME01", "playerId": 1},
            UpdateExpression="SET instagram = :ig",
            ExpressionAttributeValues={":ig": {**player["instagram"], "raffleRef": "new-raffle-ref"}},
        )
        return {"username": "ana", "isFollowing": True}

    monkeypatch.setattr(instagram, "fetch_user_follow_status", follow_status)
    with pytest.raises(instagram.InstagramTransientError, match="InstagramStateChanged"):
        instagram.verify_player_follow(dynamo, game, player)
    saved = dynamo.Table("players").get_item(Key={"gameId": "GAME01", "playerId": 1})["Item"]
    assert saved["instagram"]["raffleRef"] == "new-raffle-ref"
    assert "verifiedAt" not in saved["instagram"]


def test_webhook_does_not_overwrite_concurrent_raffle_link(env, monkeypatch):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    player = {"gameId": "GAME01", "playerId": 1, "username": "Ana"}
    dynamo.Table("players").put_item(Item=player)
    ref = instagram.create_participant_link(dynamo, game, player)["instagram"]["chatUrl"].split("ref=")[1]
    original_claim = instagram._claim_igsid_for_event

    def claim_with_concurrent_update(*args):
        table = dynamo.Table("players")
        key = {"gameId": "GAME01", "playerId": 1}
        saved = table.get_item(Key=key)["Item"]
        table.update_item(
            Key=key, UpdateExpression="SET instagram = :ig",
            ExpressionAttributeValues={":ig": {**saved["instagram"], "raffleRef": "new-raffle-ref"}},
        )
        return original_claim(*args)

    monkeypatch.setattr(instagram, "_claim_igsid_for_event", claim_with_concurrent_update)
    payload = {"object": "instagram", "entry": [{"id": "17840001", "messaging": [{
        "sender": {"id": "90001"}, "message": {"text": "hola", "referral": {"ref": ref}},
    }]}]}
    instagram.process_webhook_payload(dynamo, payload)
    saved = dynamo.Table("players").get_item(Key={"gameId": "GAME01", "playerId": 1})["Item"]
    assert saved["instagram"]["raffleRef"] == "new-raffle-ref"
    assert "igsid" not in saved["instagram"]


def test_referral_rejects_wrong_recipient_and_stale_reference(env, monkeypatch):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    player = {"gameId": "GAME01", "playerId": 1, "username": "Ana"}
    dynamo.Table("players").put_item(Item=player)
    ref = instagram.create_participant_link(dynamo, game, player)["instagram"]["chatUrl"].split("ref=")[1]
    monkeypatch.setattr(instagram, "fetch_user_follow_status", lambda *_: {
        "username": "ana_ig", "isFollowing": True,
    })

    def payload(entry_id, recipient_id):
        return {"object": "instagram", "entry": [{
            "id": entry_id,
            "messaging": [{
                "sender": {"id": "90001"}, "recipient": {"id": recipient_id},
                "postback": {"referral": {"ref": ref}},
            }],
        }]}

    assert instagram.process_webhook_payload(dynamo, payload("17840001", "17840002"))["matched"] == 0
    assert instagram.process_webhook_payload(dynamo, payload(None, "17840001"))["matched"] == 0
    saved = dynamo.Table("players").get_item(Key={"gameId": "GAME01", "playerId": 1})["Item"]
    assert "igsid" not in saved["instagram"]

    dynamo.Table("players").update_item(
        Key={"gameId": "GAME01", "playerId": 1},
        UpdateExpression="SET instagram = :ig",
        ExpressionAttributeValues={":ig": {**saved["instagram"], "ref": "new-reference"}},
    )
    assert instagram.process_webhook_payload(dynamo, payload("17840001", "17840001"))["matched"] == 0
    saved = dynamo.Table("players").get_item(Key={"gameId": "GAME01", "playerId": 1})["Item"]
    assert "igsid" not in saved["instagram"]


def test_raffle_referral_is_separate_from_prize_referral_and_disabled_by_default(dm):
    game = dm.game
    with pytest.raises(instagram.InstagramError):
        instagram.create_participant_link(dm.db, game, dm.player(), purpose="raffle")
    game["raffleInstagramEnabledAt"] = "2026-12-29T12:00:00Z"
    link = instagram.create_participant_link(dm.db, game, dm.player(), purpose="raffle")["chatUrl"]
    raffle_ref = parse_qs(urlparse(link).query)["ref"][0]
    saved = dm.player()
    assert raffle_ref != dm.ref
    assert saved["instagram"]["ref"] == dm.ref
    assert saved["instagram"]["raffleRef"] == raffle_ref
    ref_item = dm.db.Table("verifications").get_item(Key={"id": f"ig_ref#{raffle_ref}"})["Item"]
    assert ref_item["purpose"] == "raffle"
    assert instagram.create_participant_link(dm.db, game, saved, purpose="raffle")["chatUrl"] == link


def test_prizes_are_reserved_until_follow_is_verified_at_claim(env, monkeypatch):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    program = game["rewardProgram"]
    # Add a second rule WITHOUT Instagram requirement to verify it is never blocked.
    program["rules"].append({
        "id": "r-plain",
        "condition": "completed",
        "groups": [{"allocations": [{"prizeId": "p1", "quantity": 1}]}],
    })
    dynamo.Table("games").put_item(Item=game)
    monkeypatch.setattr(stack_prizes, "enqueue", lambda row: True)
    monkeypatch.setattr(stack_prizes.prize_inventory, "capacity", lambda *a, **k: None)

    # Playing reserves stock, but cannot expose a QR or start delivery.
    p1 = {"gameId": "GAME01", "playerId": 1, "type": {"STACK": {"attempt": {"status": "finished"}}}}
    dynamo.Table("players").put_item(Item=p1)
    stack_prizes.allocate_rule(dynamo, game, p1, program, program["rules"][0], "job_1")
    stack_prizes.allocate_rule(dynamo, game, p1, program, program["rules"][1], "job_1")
    rows = stack_prizes.records(dynamo, "GAME01")
    ig_ledger = next(r for r in rows if r.get("kind") == "allocation" and r.get("ruleId") == "r-ig")
    plain_ledger = next(r for r in rows if r.get("kind") == "allocation" and r.get("ruleId") == "r-plain")
    assert ig_ledger["state"] == "allocated"
    assert plain_ledger["state"] == "allocated"
    pending = next(r for r in rows if r.get("ruleId") == "r-ig" and r["id"].startswith("award_"))
    assert pending["state"] == "instagram_required"
    assert "work" not in pending and "dueAt" not in pending
    view = stack_prizes.public_awards(dynamo, game, p1, lambda aid: "signed-token")
    assert next(a for a in view["awards"] if a["id"] == pending["id"])["token"] is None
    stack_prizes.release_instagram_awards(dynamo, game, p1)
    assert stack_prizes.table(dynamo).get_item(Key={"gameId": "GAME01", "id": pending["id"]})["Item"]["state"] == "instagram_required"
    with pytest.raises(stack_prizes.PrizeError):
        stack_prizes.redeem(dynamo, "GAME01", 1, pending["id"])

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
    p2_pending = next(r for r in rows2 if r["id"].startswith("award_") and r["playerId"] == 2)
    assert p2_pending["state"] == "instagram_required"
    stock_before = dynamo.Table("games").get_item(Key={"gameId": "GAME01"})["Item"]["rewardStock"]
    stack_prizes.release_instagram_awards(dynamo, game, p2)
    stack_prizes.release_instagram_awards(dynamo, game, p2)
    released = stack_prizes.table(dynamo).get_item(Key={"gameId": "GAME01", "id": p2_pending["id"]})["Item"]
    assert released["state"] == "available"
    assert "instagramDelivery" not in released
    assert "emailState" not in released
    assert dynamo.Table("games").get_item(Key={"gameId": "GAME01"})["Item"]["rewardStock"] == stock_before
    assert stack_prizes.table(dynamo).get_item(Key={"gameId": "GAME01", "id": pending["id"]})["Item"]["state"] == "instagram_required"

    # A Meta outage cannot prevent reserving a prize; claim can be retried.
    p3 = {
        "gameId": "GAME01", "playerId": 3,
        "type": {"STACK": {"attempt": {"status": "finished"}}},
        "instagram": {"igAccountId": "17840001", "igsid": "90003", "followStatus": "linked_unverified"},
    }
    dynamo.Table("players").put_item(Item=p3)
    def _raise_transient(igsid, tok):
        raise instagram.InstagramTransientError("InstagramRateOrServerError", http_status=503)
    monkeypatch.setattr(instagram, "fetch_user_follow_status", _raise_transient)
    stack_prizes.allocate_rule(dynamo, game, p3, program, program["rules"][0], "job_3")
    with pytest.raises(instagram.InstagramTransientError):
        stack_prizes.release_instagram_awards(dynamo, game, p3)
    rows3 = stack_prizes.records(dynamo, "GAME01")
    assert any(r.get("kind") == "allocation" and r.get("playerId") == 3 for r in rows3)
    assert next(r for r in rows3 if r["id"].startswith("award_") and r["playerId"] == 3)["state"] == "instagram_required"


def test_global_instagram_delivery_requires_follow(env):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    game["prizeNotification"] = {"play": False, "email": False, "instagram": True}
    rule = {"id": "rule-ig", "condition": "completed"}
    prize = {"id": "p1", "source": "stand", "name": "Camiseta", "stockTotal": 10}
    allocation = {"prizeId": "p1", "quantity": 1, "deliveryChannel": "instagram"}

    row = stack_prizes.award_units(game, {"gameId": "GAME01", "playerId": 11},
                                   rule, prize, 1, "claim-job", allocation)[0]

    assert row["state"] == "instagram_required"
    assert row["emailState"] == "blocked"
    assert "work" not in row


def test_legacy_rule_follow_condition_defaults_to_disabled(env):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    rule = {"id": "rule", "condition": "completed", "requireInstagramFollow": True}
    prize = {"id": "p1", "source": "stand", "name": "Camiseta", "stockTotal": 10}
    allocation = {"prizeId": "p1", "quantity": 1, "deliveryChannel": "web"}
    row = stack_prizes.award_units(game, {"gameId": "GAME01", "playerId": 11},
                                   rule, prize, 1, "claim-job", allocation)[0]
    assert row["state"] == "available"


def test_instagram_delivery_without_follow_releases_on_claim(claim_dm):
    dm = claim_dm
    award = dm.award()
    award["instagramFollowRequired"] = False
    stack_prizes.table(dm.db).put_item(Item=award)
    dm.follow.side_effect = instagram.InstagramTransientError()
    dm.event(postback={"mid": "claim-without-follow", "payload": "stand_claim", "referral": {"ref": dm.ref}})
    dm.run()
    assert dm.award()["instagramDmState"] == "accepted"
    assert dm.follow.call_count == 0


def test_existing_reserved_award_keeps_follow_requirement(claim_dm):
    dm = claim_dm
    award = dm.award()
    award.pop("instagramFollowRequired")
    stack_prizes.table(dm.db).put_item(Item=award)
    dm.follow.return_value = {"username": "fan", "isFollowing": False}
    dm.event(postback={"mid": "legacy-follow", "payload": "stand_claim", "referral": {"ref": dm.ref}})
    dm.run()
    assert dm.award()["state"] == "instagram_required"


def test_mixed_awards_deliver_optional_and_keep_required_reserved(claim_dm):
    dm = claim_dm
    required = dm.award()
    required["instagramFollowRequired"] = True
    stack_prizes.table(dm.db).put_item(Item=required)
    optional = stack_prizes.award_units(
        dm.game, dm.player(), {"id": "optional", "condition": "completed"},
        {"id": "p2", "source": "stand", "name": "Segundo", "stockTotal": 10}, 1, "other",
    )[0]
    stack_prizes.transact(dm.db, [stack_prizes.put(optional)])
    dm.follow.return_value = {"username": "fan", "isFollowing": False}
    dm.event(postback={"mid": "mixed", "payload": "stand_claim", "referral": {"ref": dm.ref}})
    dm.run()
    delivered = stack_prizes.table(dm.db).get_item(
        Key={"gameId": dm.game["gameId"], "id": optional["id"]},
    )["Item"]
    assert delivered["instagramDmState"] == "accepted"
    assert dm.award()["state"] == "instagram_required"


def test_mixed_awards_do_not_repeat_follow_prompt_while_kivly_is_pending(claim_dm):
    from stand_common import instagram_delivery

    dm = claim_dm
    optional = stack_prizes.award_units(
        dm.game, {**dm.player(), "kivly": {"membership": {"locationId": "loc", "customerId": "customer"}}},
        {"id": "optional", "condition": "completed"},
        {"id": "p2", "source": "kivly", "name": "Segundo", "stockTotal": 10, "locationId": "loc"}, 1, "other",
    )[0]
    stack_prizes.transact(dm.db, [stack_prizes.put(optional)])
    dm.follow.return_value = {"username": "fan", "isFollowing": False}
    dm.event(postback={"mid": "mixed-kivly", "payload": "stand_claim", "referral": {"ref": dm.ref}})
    job = dm.jobs[0]
    assert instagram_delivery._process(dm.db, job, lambda *_: "wallet") == "waiting"
    sent = dm.graph.call_count
    assert sent > 0
    assert instagram_delivery._process(dm.db, job, lambda *_: "wallet") == "waiting"
    assert dm.graph.call_count == sent
    assert dm.award()["state"] == "instagram_required"


def test_event_recognizes_native_and_per_prize_instagram():
    assert instagram.event_requires_instagram({
        "prizeCatalog": {"validation": {"deliveryChannel": "instagram"}}
    })
    assert instagram.event_requires_instagram({
        "rewardProgram": {"rules": [{"groups": [{"allocations": [
            {"prizeId": "p1", "quantity": 1, "deliveryChannel": "instagram"}
        ]}]}]}
    })
    assert not instagram.event_requires_instagram({
        "prizeCatalog": {"validation": {"deliveryChannel": "web"}}
    })


def test_claim_rechecks_follow_even_if_recently_verified(env, monkeypatch):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    player = {
        "gameId": "GAME01", "playerId": 11,
        "instagram": {
            "igAccountId": "17840001", "igsid": "90011", "followStatus": "following",
            "isFollowing": True, "checkedAt": instagram._iso_now(),
        },
    }
    dynamo.Table("players").put_item(Item=player)
    rule = game["rewardProgram"]["rules"][0]
    prize = {"id": "p1", "source": "stand", "name": "Camiseta", "stockTotal": 10}
    row = stack_prizes.award_units(game, player, rule, prize, 1, "claim-job")[0]
    stack_prizes.transact(dynamo, [stack_prizes.put(row)])
    monkeypatch.setattr(instagram, "fetch_user_follow_status", lambda *_: {
        "username": "fan", "isFollowing": False,
    })

    stack_prizes.release_instagram_awards(dynamo, game, player)

    saved = stack_prizes.table(dynamo).get_item(Key={"gameId": "GAME01", "id": row["id"]})["Item"]
    assert saved["state"] == "instagram_required"
    assert dynamo.Table("players").get_item(Key={"gameId": "GAME01", "playerId": 11})["Item"]["instagram"]["followStatus"] == "not_following"


@pytest.mark.parametrize("source,email", [("stand", True), ("stand", False), ("kivly", False)])
@pytest.mark.parametrize("inventory", [False, True])
def test_instagram_claim_restores_delivery_once_without_reserving_stock_again(env, monkeypatch, source, email, inventory):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm)
    game["prizeNotification"] = {"play": not email, "email": email}
    rule = game["rewardProgram"]["rules"][0]
    prize = {"id": "p1", "source": source, "name": "Camiseta", "stockTotal": 10,
             "locationId": "loc", "rewardId": "reward"}
    player = {"gameId": "GAME01", "playerId": 10,
              "kivly": {"membership": {"locationId": "loc", "customerId": "customer"}}}
    rows = stack_prizes.award_units(game, player, rule, prize, 1, "claim-job")
    row = rows[0]
    assert row["state"] == "instagram_required"
    assert "work" not in row
    assert row["emailState"] == "blocked"
    if inventory:
        monkeypatch.setenv("PRIZE_INVENTORY_TABLE", "inventory")
        row["inventoryMovementKey"] = "movement"
        dynamo.Table("inventory").put_item(Item={
            "ownerId": game["ownerUserId"], "key": "movement",
            "units": {row["id"]: {"state": "instagram_required"}},
        })
    for item in stack_prizes.reward_data.split_reward(row)[0]:
        stack_prizes.table(dynamo).put_item(Item=item)
    monkeypatch.setattr(instagram, "verify_player_follow", lambda *a, **k: {"eligible": True})
    enqueued = []
    monkeypatch.setattr(stack_prizes, "enqueue", lambda unit: enqueued.append(unit))
    for _ in range(2):
        stack_prizes.release_instagram_awards(dynamo, game, player)
    released = stack_prizes.table(dynamo).get_item(Key={"gameId": "GAME01", "id": row["id"]})["Item"]
    expected_state = "available" if source == "stand" else "queued"
    assert released["state"] == expected_state
    assert "instagramDelivery" not in released
    assert len(enqueued) == (1 if email or source == "kivly" else 0)
    if inventory:
        movement = dynamo.Table("inventory").get_item(Key={"ownerId": game["ownerUserId"], "key": "movement"})["Item"]
        assert movement["units"][row["id"]]["state"] == expected_state
    if email:
        assert released["emailState"] == "pending"
    assert stack_prizes.releasable(row)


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


def test_validate_program_rejects_multiple_raffle_rules():
    rule = {"condition": "raffle", "groups": [{"allocations": [{"prizeId": "p1", "quantity": 1}]}]}
    program = {
        "version": 3,
        "catalog": [{"id": "p1", "source": "stand", "name": "Premio", "stockTotal": 5}],
        "rules": [{**rule, "id": "r1"}, {**rule, "id": "r2"}],
        "storefrontUrl": "",
    }
    with pytest.raises(stack_prizes.PrizeError) as exc:
        stack_prizes.validate_program(program, {"gameType": "STACK"}, None, [], True, [])
    assert exc.value.code == "MultipleRaffleRules"


def test_event_analytics_separates_account_growth_and_verified_participants_and_handles_missing(env, monkeypatch):
    dynamo, sm = env
    game = _seed_connected_game(dynamo, sm, initial_followers=1000)
    dynamo.Table("players").put_item(Item={
        "gameId": "GAME01", "playerId": 1,
        "instagram": {"igsid": "91", "username": "primero", "followStatus": "following", "isFollowing": True},
    })
    dynamo.Table("players").put_item(Item={
        "gameId": "GAME01", "playerId": 2,
        "instagram": {"igsid": "92", "username": "segundo", "followStatus": "not_following", "isFollowing": False},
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
    assert analytics["linkedAccounts"] == [
        {"username": "primero"}, {"username": "segundo"}, {"username": None},
    ]
    assert "igsid" not in json.dumps(analytics)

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
    closed_game = {**game, "rewardState": "closed", "isActive": False, "instagram": closed_ig}
    closed_analytics = instagram.get_event_analytics(dynamo, closed_game)
    assert closed_analytics["accountFollowers"]["final"] == 1052
    assert closed_analytics["accountFollowers"]["netChange"] == 52
    assert closed_analytics["accountFollowers"]["netChangeBasis"] == "final"


def test_delivery_grant_reserves_ig_rule_without_calling_meta(env, monkeypatch):
    dynamo, sm = env
    delivery_mod = _load_module("ig_delivery", "src/reward_worker/lambda_function.py")
    monkeypatch.setattr(delivery_mod, "dynamo", dynamo)
    monkeypatch.setattr(stack_prizes, "enqueue", lambda row: True)
    monkeypatch.setattr(stack_prizes.prize_inventory, "capacity", lambda *a, **k: None)

    game = _seed_connected_game(dynamo, sm)
    game["rewardProgram"]["rules"].append({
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
        "gameId": "GAME01", "id": "job#attempt#7", "kind": "grant",
        "ownerUserId": "owner-1",
        "condition": "finish",
        "program": game["rewardProgram"],
        "winners": [{"playerId": 7}],
        "work": "grant", "dueAt": 0,
    }
    stack_prizes.task_table(dynamo).put_item(Item=job)

    def _transient(igsid, tok):
        raise instagram.InstagramTransientError("InstagramTimeout", http_status=503)
    monkeypatch.setattr(instagram, "fetch_user_follow_status", _transient)

    delivery_mod.grant(job)

    rows = stack_prizes.records(dynamo, "GAME01")
    plain_alloc = [r for r in rows if r.get("kind") == "allocation" and r.get("ruleId") == "r-plain"]
    ig_alloc = [r for r in rows if r.get("kind") == "allocation" and r.get("ruleId") == "r-ig"]
    updated_job = stack_prizes.task_table(dynamo).get_item(Key={"gameId": "GAME01", "id": "job#attempt#7"})["Item"]
    # Both rules reserve normally; only the Instagram award waits for claim.
    assert len(plain_alloc) == 1 and plain_alloc[0]["state"] == "allocated"
    assert len(ig_alloc) == 1 and ig_alloc[0]["state"] == "allocated"
    assert "work" not in updated_job
    assert any(r.get("state") == "instagram_required" for r in rows)


@pytest.fixture
def dm(env, monkeypatch, request):
    from types import SimpleNamespace
    from unittest.mock import Mock
    from stand_common import instagram_delivery

    dynamo, sm = env
    monkeypatch.setenv("STACK_INSTAGRAM_DM_ENABLED", "true")
    monkeypatch.setenv("STACK_INSTAGRAM_DM_TEST_GAME", "")
    monkeypatch.setenv("PLAYER_TOKEN_SECRET", "local-test-key")
    monkeypatch.setenv("USER_MEDIA_BUCKET", "test-media")
    game = _seed_connected_game(dynamo, sm)
    game["gameType"] = getattr(request, "param", "STACK")
    game["prizeNotification"] = {"play": False, "email": False, "instagram": True}
    game["instagram"]["dmDeliveryEnabled"] = True
    if game["gameType"] == "BASKET":
        game["rewardProgram"]["rules"][0].update(condition="top_finish", topX=3)
    dynamo.Table("games").put_item(Item=game)
    player = {"gameId": game["gameId"], "playerId": 4}
    dynamo.Table("players").put_item(Item=player)
    link = instagram.create_participant_link(dynamo, game, player)["instagram"]["chatUrl"]
    ref = parse_qs(urlparse(link).query)["ref"][0]
    program = game["rewardProgram"]
    award = stack_prizes.award_units(game, player, program["rules"][0], program["catalog"][0], 1, "test")[0]
    if game["gameType"] != "BASKET":
        game["rewardProgram"]["rules"].append({
            "id": "raffle-test", "condition": "raffle", "instagramFollowRequired": True,
            "groups": [{"allocations": [{"prizeId": "p1", "quantity": 1}]}],
        })
    table = stack_prizes.table(dynamo)
    stack_prizes.transact(dynamo, [stack_prizes.put(award)])
    jobs = []
    monkeypatch.setattr(stack_prizes, "enqueue", jobs.append)
    worker = _load_module("dm_worker", "src/reward_worker/lambda_function.py")
    monkeypatch.setattr(worker, "dynamo", dynamo)
    graph = Mock(return_value={"message_id": "accepted"})
    follow = Mock(return_value={"username": "fan", "isFollowing": True})
    monkeypatch.setattr(instagram, "_graph_request", graph)
    monkeypatch.setattr(instagram, "fetch_user_follow_status", follow)
    s3 = Mock()
    s3.generate_presigned_url.return_value = "https://example.test/private-qr"
    monkeypatch.setattr(instagram_delivery.boto3, "client", lambda service, **_: s3 if service == "s3" else sm)
    timestamp = int(time.time() * 1000)

    def event(*, sender="123", at=0, **fields):
        item = {"sender": {"id": sender}, "timestamp": timestamp + at, **fields}
        return instagram.process_webhook_payload(dynamo, {"entry": [{"id": "17840001", "messaging": [item]}]})

    def run(index=0):
        job = jobs[index]
        return worker.lambda_handler({"gameId": job["gameId"], "id": job["id"]}, None)

    return SimpleNamespace(
        db=dynamo, game=game, ref=ref, jobs=jobs, graph=graph, follow=follow, s3=s3, event=event, run=run,
        award=lambda: table.get_item(Key={"gameId": game["gameId"], "id": award["id"]})["Item"],
        player=lambda: dynamo.Table("players").get_item(Key=player)["Item"],
    )


@pytest.fixture
def claim_dm(dm, monkeypatch):
    monkeypatch.setenv("STACK_INSTAGRAM_CLAIM_BUTTON_ENABLED", "true")
    return dm


def test_raffle_message_window_requires_recent_user_action_bound_to_account(dm, monkeypatch):
    now = time.time()
    player = {**dm.player(), "instagram": {"igAccountId": "17840001", "igsid": "123"}}
    table = dm.db.Table("verifications")
    instagram._match_chat(table, {"entryId": "17840001", "igsid": "123",
                                  "ref": dm.ref, "timestamp": int(now * 1000)})
    assert not instagram.raffle_message_window_open(dm.db, dm.game, player)
    instagram._match_chat(table, {"entryId": "17840001", "igsid": "123", "ref": dm.ref,
                                  "timestamp": int(now * 1000), "mid": "m1", "intent": "raffle"})
    assert instagram.raffle_message_window_open(dm.db, dm.game, player)
    assert not instagram.raffle_message_window_open(
        dm.db, dm.game, {**player, "instagram": {**player["instagram"], "igAccountId": "other"}},
    )
    monkeypatch.setattr(instagram.time, "time", lambda: now + instagram.CHAT_WINDOW_SECONDS)
    assert not instagram.raffle_message_window_open(dm.db, dm.game, player)


@pytest.mark.parametrize("following", [False, True])
def test_raffle_icebreaker_requires_follow_and_never_claims_prize(dm, following):
    dm.game["raffleInstagramEnabledAt"] = "2026-12-29T12:00:00Z"
    dm.db.Table("games").put_item(Item=dm.game)
    link = instagram.create_participant_link(dm.db, dm.game, dm.player(), purpose="raffle")["chatUrl"]
    raffle_ref = parse_qs(urlparse(link).query)["ref"][0]
    dm.follow.return_value = {"username": "fan", "isFollowing": following}
    action = {"mid": "raffle-postback", "payload": "stand_raffle", "referral": {"ref": raffle_ref}}
    dm.event(postback=action)
    dm.event(postback=action)
    assert len(dm.jobs) == 1
    dm.run()
    player = dm.player()
    assert dm.award()["state"] == "instagram_required"
    if following:
        assert player["raffleEnrollment"]["igsid"] == "123"
        assert "Estás inscrito en el sorteo" in dm.graph.call_args.kwargs["json_body"]["message"]["text"]
    else:
        assert "raffleEnrollment" not in player
        message = dm.graph.call_args.kwargs["json_body"]["message"]
        assert message["attachment"]["payload"]["buttons"][0]["title"] == "Ya sigo"


def test_raffle_link_cannot_be_used_to_claim_prize_or_subscribe_on_open(dm):
    dm.game["raffleInstagramEnabledAt"] = "2026-12-29T12:00:00Z"
    dm.db.Table("games").put_item(Item=dm.game)
    link = instagram.create_participant_link(dm.db, dm.game, dm.player(), purpose="raffle")["chatUrl"]
    raffle_ref = parse_qs(urlparse(link).query)["ref"][0]
    dm.event(referral={"ref": raffle_ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    dm.event(at=1, message={"mid": "prize-action", "text": "PREMIO", "referral": {"ref": raffle_ref}})
    assert len(dm.jobs) == 1
    dm.run()
    assert "raffleEnrollment" not in dm.player()
    assert dm.award()["state"] == "instagram_required"
    message = dm.graph.call_args.kwargs["json_body"]["message"]
    assert message["attachment"]["payload"]["buttons"][0]["title"] == "Participar sorteo"


def test_out_of_order_raffle_action_keeps_intent_and_enrolls(dm):
    dm.game["raffleInstagramEnabledAt"] = "2026-12-29T12:00:00Z"
    dm.db.Table("games").put_item(Item=dm.game)
    link = instagram.create_participant_link(dm.db, dm.game, dm.player(), purpose="raffle")["chatUrl"]
    raffle_ref = parse_qs(urlparse(link).query)["ref"][0]
    dm.event(at=1000, message={"mid": "raffle-first", "text": "SORTEO"})
    assert not dm.jobs
    dm.event(referral={"ref": raffle_ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    assert len(dm.jobs) == 1
    assert dm.jobs[0]["action"] == "join"
    dm.run()
    assert dm.player()["raffleEnrollment"]["igsid"] == "123"
    assert dm.award()["state"] == "instagram_required"


def test_out_of_order_raffle_action_never_claims_prize(dm):
    dm.event(at=1000, message={"mid": "raffle-first", "text": "SORTEO"})
    dm.event(referral={"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    assert not dm.jobs
    assert dm.award()["state"] == "instagram_required"


def test_raffle_follow_retry_enrolls_only_after_following(dm):
    dm.game["raffleInstagramEnabledAt"] = "2026-12-29T12:00:00Z"
    dm.db.Table("games").put_item(Item=dm.game)
    link = instagram.create_participant_link(dm.db, dm.game, dm.player(), purpose="raffle")["chatUrl"]
    raffle_ref = parse_qs(urlparse(link).query)["ref"][0]
    dm.follow.return_value = {"username": "fan", "isFollowing": False}
    dm.event(postback={"mid": "raffle-first", "payload": "stand_raffle", "referral": {"ref": raffle_ref}})
    dm.run()
    assert "raffleEnrollment" not in dm.player()
    button = dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]["buttons"][0]
    dm.follow.return_value = {"username": "fan", "isFollowing": True}
    dm.event(postback={"mid": "raffle-follow", "payload": button["payload"]})
    assert len(dm.jobs) == 2
    dm.run(1)
    assert dm.player()["raffleEnrollment"]["igsid"] == "123"
    assert dm.award()["state"] == "instagram_required"


def test_raffle_without_follow_enrolls_without_checking(dm):
    dm.game["raffleInstagramEnabledAt"] = "2026-12-29T12:00:00Z"
    dm.game["rewardProgram"]["rules"][-1]["instagramFollowRequired"] = False
    dm.db.Table("games").put_item(Item=dm.game)
    link = instagram.create_participant_link(dm.db, dm.game, dm.player(), purpose="raffle")["chatUrl"]
    raffle_ref = parse_qs(urlparse(link).query)["ref"][0]
    dm.follow.side_effect = instagram.InstagramTransientError()
    dm.event(postback={"mid": "raffle-no-follow", "payload": "stand_raffle", "referral": {"ref": raffle_ref}})
    dm.run()
    assert dm.player()["raffleEnrollment"]["igsid"] == "123"
    assert dm.follow.call_count == 0


@pytest.mark.parametrize("following", [False, True])
def test_icebreaker_claims_prize_without_typing_keyword(claim_dm, following):
    dm = claim_dm
    dm.follow.return_value = {"isFollowing": following}
    postback = {"mid": "icebreaker-1", "payload": "stand_claim", "referral": {"ref": dm.ref}}
    dm.event(postback=postback)
    dm.event(postback=postback)
    assert len(dm.jobs) == 1
    assert dm.award()["state"] == "instagram_required"
    dm.run()
    dm.run()
    assert dm.follow.call_count == 1
    if following:
        assert dm.graph.call_count == 2
        assert dm.award()["instagramDmState"] == "accepted"
    else:
        assert dm.graph.call_count == 1
        assert dm.award()["state"] == "instagram_required"
        button = dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]["buttons"][0]
        assert button["title"] == "Ya sigo"
    assert instagram.public_player_instagram(dm.game, dm.player())["claimButtonEnabled"] is True


def test_existing_thread_gets_bound_claim_button_and_linked_username(claim_dm):
    dm = claim_dm
    referral = {"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"}
    dm.event(referral=referral)
    dm.event(referral=referral)
    assert len(dm.jobs) == 1
    dm.run()
    dm.run()
    assert dm.graph.call_count == 1
    assert dm.follow.call_count == 1
    assert dm.player()["instagram"]["username"] == "fan"
    assert dm.player()["instagram"]["followStatus"] == "linked_unverified"
    assert dm.award()["state"] == "instagram_required"
    button = dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]["buttons"][0]
    assert button["title"] == "Recoger mi premio"
    assert button["payload"].startswith("stand_claim:")
    dm.event(postback={"mid": "claim-1", "payload": button["payload"]})
    dm.event(postback={"mid": "claim-1", "payload": button["payload"]})
    assert len(dm.jobs) == 2
    dm.run(1)
    assert dm.follow.call_count == 2
    assert dm.graph.call_count == 3
    assert dm.award()["instagramDmState"] == "accepted"


def test_profile_lookup_failure_does_not_block_claim_button(claim_dm):
    dm = claim_dm
    dm.follow.side_effect = instagram.InstagramTransientError()
    dm.event(referral={"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    dm.run()
    assert dm.graph.call_count == 1
    assert dm.award()["state"] == "instagram_required"
    assert dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]["buttons"][0]["title"] == "Recoger mi premio"


def test_conflicting_account_gets_username_without_clearing_conflict(claim_dm):
    dm = claim_dm
    claim = "ig_claim#GAME01#17840001#123"
    dm.db.Table("verifications").put_item(Item={"id": claim, "playerId": 999})
    dm.event(referral={"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    dm.run()
    assert dm.player()["instagram"]["username"] == "fan"
    assert dm.player()["instagram"]["followStatus"] == "conflict"
    assert dm.award()["state"] == "instagram_required"


@pytest.mark.parametrize("invalid", ["sender", "expired", "account", "purpose", "missing_mid"])
def test_claim_button_rejects_unbound_or_invalid_postbacks(claim_dm, invalid):
    dm = claim_dm
    dm.event(referral={"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    dm.run()
    button = dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]["buttons"][0]
    prompt_id = "ig_prompt#" + button["payload"].removeprefix("stand_claim:")
    prompt = dm.db.Table("verifications").rows[(prompt_id,)]
    postback = {"mid": "claim-1", "payload": button["payload"]}
    if invalid == "expired":
        prompt["expiresAt"] = 1
    elif invalid == "account":
        prompt["igAccountId"] = "another-account"
    elif invalid == "purpose":
        prompt["action"] = "follow"
    elif invalid == "missing_mid":
        postback.pop("mid")
    dm.event(sender="456" if invalid == "sender" else "123", postback=postback)
    assert len(dm.jobs) == 1
    assert dm.follow.call_count == 1
    assert dm.award()["state"] == "instagram_required"


def test_unrecognised_message_from_linked_player_gets_one_guide_per_day(claim_dm):
    dm = claim_dm
    dm.event(message={"text": "no entiendo nada", "mid": "early"})
    assert not dm.jobs
    dm.event(referral={"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    dm.run()
    dm.event(at=1, message={"text": "¿cómo lo recojo?", "mid": "lost"})
    dm.event(at=2, message={"text": "hola??", "mid": "lost-again"})
    assert len(dm.jobs) == 2
    dm.run(1)
    payload = dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]
    assert "equipo del evento" in payload["text"]
    assert payload["buttons"][0]["title"] == "Recoger mi premio"
    assert dm.award()["state"] == "instagram_required"
    dm.event(at=3, sender="456", message={"text": "hola", "mid": "stranger"})
    assert len(dm.jobs) == 2


def test_claim_buttons_are_opt_in_and_ignore_unrelated_chat(claim_dm, monkeypatch):
    dm = claim_dm
    dm.event(message={"text": "hola", "mid": "hello", "referral": {"ref": dm.ref}})
    assert not dm.jobs and not dm.graph.called
    monkeypatch.delenv("STACK_INSTAGRAM_CLAIM_BUTTON_ENABLED")
    dm.event(referral={"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    dm.event(postback={"mid": "icebreaker", "payload": "stand_claim", "referral": {"ref": dm.ref}})
    assert not dm.jobs and not dm.graph.called
    assert not instagram.public_player_instagram(dm.game, dm.player()).get("claimButtonEnabled")


def test_uncertain_claim_prompt_is_not_resent_or_used_to_bypass_follow(claim_dm):
    dm = claim_dm
    dm.graph.side_effect = [instagram.InstagramTransientError(), {"message_id": "notice"}]
    dm.event(referral={"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    dm.run()
    dm.run()
    assert dm.graph.call_count == 2
    assert not dm.follow.called
    assert dm.award()["state"] == "instagram_required"
    assert not dm.s3.put_object.called


def test_stale_referral_job_does_not_prompt_for_an_already_delivered_prize(claim_dm):
    dm = claim_dm
    dm.event(referral={"ref": dm.ref, "source": "SHORTLINKS", "type": "OPEN_THREAD"})
    award = dm.award()
    award["state"] = "delivered"
    stack_prizes.table(dm.db).put_item(Item=award)
    dm.run()
    assert not dm.graph.called and not dm.follow.called
    assert dm.award()["state"] == "delivered"


@pytest.mark.parametrize("dm,order", [
    ("STACK", "together"), ("STACK", "ref_first"), ("STACK", "message_first"),
    ("BASKET", "together"), ("DRIVE", "ref_first"), ("CROSS", "message_first"),
    ("RULETA", "together"), ("T1MER", "together"),
], indirect=["dm"])
def test_dm_releases_only_with_keyword_and_sends_one_redeemable_qr(dm, order, monkeypatch):
    from stand_common import instagram_delivery
    from stand_common.utils import verify_prize_token
    from unittest.mock import Mock
    encode = Mock(wraps=instagram_delivery.qr_png)
    monkeypatch.setattr(instagram_delivery, "qr_png", encode)
    view = stack_prizes.public_awards(dm.db, dm.game, dm.player(), lambda _: "signed")
    assert view["instagramDm"] and view["awards"][0]["token"] is None
    message = {"text": " premio ", "mid": "message-1"}
    if order == "together":
        dm.event(message={**message, "referral": {"ref": dm.ref}})
    else:
        events = [{"referral": {"ref": dm.ref}}, {"message": message, "at": 120}]
        if order == "message_first":
            events.reverse()
        dm.event(**events[0])
        assert dm.jobs == []
        dm.event(**events[1])
    dm.event(message=message, at=120)
    assert len(dm.jobs) == 1
    stack_prizes.release_instagram_awards(dm.db, dm.game, dm.player())
    assert dm.award()["state"] == "instagram_required"
    assert not dm.follow.called
    dm.run()
    dm.run()
    dm.event(message=message, at=120)
    greeting, image = dm.graph.call_args_list
    for call in (greeting, image):
        assert call.args[0] == "/17840001/messages"
        assert call.kwargs["json_body"]["recipient"] == {"id": "123"}
    text = greeting.kwargs["json_body"]["message"]["text"]
    assert "¡Enhorabuena!" in text and "Camiseta" in text
    assert "Enseña este código QR al equipo del evento" in text
    body = image.kwargs["json_body"]
    assert body["message"]["attachment"] == {
        "type": "image", "payload": {"url": dm.s3.generate_presigned_url.return_value},
    }
    assert dm.s3.put_object.call_args.kwargs["Body"].startswith(b"\x89PNG")
    assert dm.s3.generate_presigned_url.call_args.kwargs["ExpiresIn"] <= 300
    assert dm.award()["instagramDmState"] == "accepted"
    assert dm.award()["state"] == "available"
    claims = verify_prize_token(encode.call_args.args[0], "local-test-key")
    assert claims == {"awardId": dm.award()["id"], "gameId": "GAME01", "kind": "a", "playerId": 4}
    stack_prizes.redeem(dm.db, "GAME01", 4, claims["awardId"])
    with pytest.raises(stack_prizes.PrizeError, match="AlreadyDelivered"):
        stack_prizes.redeem(dm.db, "GAME01", 4, claims["awardId"])


def test_disabling_dm_does_not_change_channel_of_existing_award(dm, monkeypatch):
    monkeypatch.setenv("STACK_INSTAGRAM_DM_TEST_GAME", "ANOTHER")
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    assert not dm.jobs and not dm.graph.called
    assert stack_prizes.public_awards(dm.db, dm.game, dm.player(), lambda _: "token")["instagramDm"]
    stack_prizes.release_instagram_awards(dm.db, dm.game, dm.player())
    assert dm.award()["state"] == "instagram_required"
    assert "instagramDmState" not in dm.award()


def test_dm_waits_for_prize_form_and_keeps_reservation_on_missing_consent(dm, monkeypatch):
    from stand_common import game_forms
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    with monkeypatch.context() as patch:
        patch.setattr(game_forms, "pending", lambda *_: True)
        dm.run()
    dm.run()
    assert not dm.follow.called
    assert dm.graph.call_count == 1
    assert "formulario" in dm.graph.call_args.kwargs["json_body"]["message"]["text"]
    dm.graph.reset_mock()
    dm.follow.return_value = {"isFollowing": None}
    dm.event(message={"text": "PREMIO", "mid": "second"}, at=200)
    dm.run(1)
    assert dm.award()["state"] == "instagram_required"
    assert dm.player()["instagram"]["followStatus"] == "no_consent"
    assert dm.graph.call_count == 1
    text = dm.graph.call_args.kwargs["json_body"]["message"]["text"]
    assert "comprobar" in text and "reservado" in text and "vuelve a abrir el chat" in text


def test_dm_identity_conflict_is_explained_without_releasing_the_prize(dm):
    assert instagram._claim_igsid_for_event(dm.db, "GAME01", "17840001", "123", 99)
    dm.event(message={"text": "PREMIO", "mid": "conflict", "referral": {"ref": dm.ref}})
    dm.run()
    dm.run()
    assert dm.award()["state"] == "instagram_required"
    assert dm.follow.call_count == 1
    assert dm.player()["instagram"]["followStatus"] == "conflict"
    assert dm.graph.call_count == 1
    message = dm.graph.call_args.kwargs["json_body"]
    assert message["recipient"] == {"id": "123"}
    assert "otro participante" in message["message"]["text"]


def test_dm_failed_error_notice_does_not_loop_or_release_reserved_prize(dm):
    dm.follow.return_value = {"isFollowing": None}
    dm.graph.side_effect = instagram.InstagramTransientError()
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    dm.run()
    dm.run()
    assert dm.graph.call_count == 1
    assert dm.award()["state"] == "instagram_required"
    job = stack_prizes.task_table(dm.db).get_item(Key={"gameId": "GAME01", "id": dm.jobs[0]["id"]})["Item"]
    assert job["claimResult"] == "no_consent"
    assert "work" not in job


@pytest.mark.parametrize("invalid", ["sender", "ref", "account", "expired", "lease"])
def test_dm_error_notice_requires_current_bound_conversation_and_lease(dm, invalid):
    from stand_common import instagram_delivery
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    job = dict(dm.jobs[0])
    if invalid == "expired":
        job["expiresAt"] = 1
    elif invalid == "lease":
        saved = stack_prizes.task_table(dm.db).rows[("GAME01", job["id"])]
        saved["leaseOwner"] = "another-worker"
    elif invalid == "account":
        dm.game["instagram"]["igAccountId"] = "different-account"
        dm.db.Table("games").put_item(Item=dm.game)
    else:
        player = dm.player()
        player["instagram"]["igsid" if invalid == "sender" else "ref"] = "different"
        dm.db.Table("players").put_item(Item=player)
    instagram_delivery._notify_error(dm.db, job, "no_consent")
    assert not dm.graph.called
    assert dm.award()["state"] == "instagram_required"


@pytest.mark.parametrize("reply_kind", ["postback", "quick_reply"])
def test_dm_prompt_requires_bound_sender_and_fresh_follow_check(dm, reply_kind):
    dm.follow.return_value = {"isFollowing": False}
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    dm.run()
    assert dm.award()["state"] == "instagram_required"
    assert dm.graph.call_count == 1
    template = dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]
    assert template["template_type"] == "button"
    button = template["buttons"][0]
    assert button["title"] == "Ya sigo"
    assert button["type"] == "postback"
    fields = (
        {"postback": {"mid": "btn", "payload": button["payload"]}}
        if reply_kind == "postback"
        else {"message": {"mid": "btn", "quick_reply": {"payload": button["payload"]}}}
    )
    dm.event(sender="456", **fields)
    assert len(dm.jobs) == 1
    dm.follow.return_value = {"isFollowing": True}
    dm.event(**fields)
    dm.event(**fields)
    assert len(dm.jobs) == 2
    dm.run(1)
    assert dm.follow.call_count == 2
    assert dm.award()["instagramDmState"] == "accepted"


def test_dm_follow_button_can_be_reused_after_another_negative_check(dm):
    dm.follow.return_value = {"isFollowing": False}
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    dm.run()
    button = dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]["buttons"][0]
    dm.event(postback={"mid": "retry-1", "payload": button["payload"]})
    dm.run(1)
    assert dm.award()["state"] == "instagram_required"

    dm.follow.return_value = {"isFollowing": True}
    dm.event(postback={"mid": "retry-2", "payload": button["payload"]})
    dm.run(2)
    assert dm.follow.call_count == 3
    assert dm.award()["instagramDmState"] == "accepted"


@pytest.mark.parametrize("invalid", ["expired", "wrong_account", "missing_mid", "unknown_payload"])
def test_dm_follow_postback_rejects_invalid_requests(dm, invalid):
    dm.follow.return_value = {"isFollowing": False}
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    dm.run()
    button = dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["payload"]["buttons"][0]
    prompt_id = "ig_prompt#" + button["payload"].removeprefix("stand_follow:")
    prompt = dm.db.Table("verifications").rows[(prompt_id,)]
    postback = {"mid": "retry", "payload": button["payload"]}
    if invalid == "expired":
        prompt["expiresAt"] = 1
    elif invalid == "wrong_account":
        prompt["igAccountId"] = "another-account"
    elif invalid == "missing_mid":
        postback.pop("mid")
    else:
        postback["payload"] = "unrelated"
    dm.event(postback=postback)
    assert len(dm.jobs) == 1
    assert dm.award()["state"] == "instagram_required"


def test_dm_ignores_unrelated_messages_expired_refs_and_echoes(dm):
    dm.event(message={"text": "PREMIO", "mid": "unrelated"}, sender="456")
    dm.event(message={"text": "PREMIO", "mid": "echo", "is_echo": True, "referral": {"ref": dm.ref}})
    dm.event(message={"text": "hola", "mid": "hello", "referral": {"ref": dm.ref}})
    dm.event(message={"text": "PREMIO", "mid": "old", "referral": {"ref": dm.ref}}, at=-700000)
    dm.db.Table("verifications").rows[("ig_ref#" + dm.ref,)]["expiresAt"] = 1
    dm.event(message={"text": "PREMIO", "mid": "expired", "referral": {"ref": dm.ref}})
    assert not dm.jobs and not dm.graph.called and not dm.follow.called
    assert dm.award()["state"] == "instagram_required"


def test_dm_greeting_failure_does_not_block_qr(dm):
    dm.graph.side_effect = [instagram.InstagramTransientError(), {"message_id": "accepted"}]
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    dm.run()
    assert dm.graph.call_args.kwargs["json_body"]["message"]["attachment"]["type"] == "image"
    assert dm.award()["instagramDmState"] == "accepted"


def test_dm_unconfirmed_send_keeps_web_qr_and_does_not_resend(dm):
    dm.graph.side_effect = [
        {"message_id": "greeting"}, instagram.InstagramTransientError(), {"message_id": "error-notice"},
    ]
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    dm.run()
    dm.run()
    assert dm.graph.call_count == 3
    notice = dm.graph.call_args.kwargs["json_body"]["message"]
    assert "confirmar" in notice["text"] and "página del juego" in notice["text"]
    assert "attachment" not in notice
    view = stack_prizes.public_awards(dm.db, dm.game, dm.player(), lambda _: "signed")
    assert view["awards"][0]["token"] == "signed"
    assert view["awards"][0]["instagramDmState"] == "uncertain"


def test_dm_wallet_send_failure_reports_error_without_resending_wallet(dm):
    from stand_common import instagram_delivery
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    job = dm.jobs[0]
    award = dm.award()
    award.update(state="confirmed", instagramDmJob=job["id"], instagramDmState="pending")
    award["prize"] = {"id": "p1", "source": "kivly", "name": "Club", "locationId": "loc"}
    stack_prizes.table(dm.db).put_item(Item=award)
    dm.graph.side_effect = [instagram.InstagramTransientError(), {"message_id": "notice"}]
    resolver = lambda *_: "https://example.test/wallet"
    instagram_delivery._send_wallet(dm.db, dm.game, dm.player(), job, award, resolver)
    instagram_delivery._send_wallet(dm.db, dm.game, dm.player(), job, dm.award(), resolver)
    assert dm.award()["instagramDmState"] == "uncertain"
    assert dm.graph.call_count == 2
    assert "página del juego" in dm.graph.call_args.kwargs["json_body"]["message"]["text"]


def test_dm_expiry_without_send_does_not_enable_web_fallback(dm):
    from stand_common import instagram_delivery
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    job = dm.jobs[0]
    stack_prizes.release_instagram_awards(dm.db, dm.game, dm.player(), dm_job=job)
    assert dm.award()["instagramDmState"] == "pending"
    assert instagram_delivery._process(dm.db, {**job, "expiresAt": 1}, lambda *_: None) == "expired"
    assert dm.award()["instagramDmState"] == "expired"
    assert stack_prizes.public_awards(dm.db, dm.game, dm.player(), lambda _: "signed")["awards"][0]["token"] is None


def test_dm_preparation_failure_is_visible_without_web_fallback(dm, monkeypatch):
    from stand_common import instagram_delivery

    def fail(*_args):
        raise stack_prizes.PrizeError("ImageUnavailable")

    monkeypatch.setattr(instagram_delivery, "_qr_url", fail)
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    job = dm.jobs[0]
    for _ in range(3):
        stack_prizes.task_table(dm.db).rows[("GAME01", job["id"])]["dueAt"] = 0
        dm.run()
    assert dm.award()["instagramDmState"] == "resolution_failed"
    assert stack_prizes.public_awards(dm.db, dm.game, dm.player(), lambda _: "signed")["awards"][0]["token"] is None
    assert dm.graph.call_count == 2
    texts = [call.kwargs["json_body"]["message"]["text"] for call in dm.graph.call_args_list]
    assert "reintentando" in texts[0] and "preparar" in texts[1]
    assert all("ImageUnavailable" not in text for text in texts)


def test_award_channel_snapshot_takes_precedence_over_current_instagram_setting(dm):
    row = dm.award()
    row["deliveryChannels"] = {"play": True, "email": False}
    assert not stack_prizes.award_uses_instagram_dm(dm.game, row)
    row["deliveryChannels"] = {"play": False, "email": False, "instagram": True}
    assert stack_prizes.award_uses_instagram_dm({**dm.game, "prizeNotification": {"play": True, "email": False}}, row)


def test_dm_prompt_failure_allows_web_without_following(dm):
    dm.game["prizeNotification"] = {"play": False, "email": False, "instagram": True}
    dm.db.Table("games").put_item(Item=dm.game)
    award = dm.award()
    award["deliveryChannels"] = dm.game["prizeNotification"]
    stack_prizes.table(dm.db).put_item(Item=award)
    dm.follow.return_value = {"isFollowing": False}
    dm.graph.side_effect = instagram.InstagramTransientError()
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    dm.run()
    assert dm.award()["state"] == "available"
    assert dm.award()["instagramDmState"] == "failed"
    assert stack_prizes.public_awards(dm.db, dm.game, dm.player(), lambda _: "signed")["awards"][0]["token"] == "signed"


def test_kivly_dm_waits_for_confirmed_award_before_sending_wallet(dm, monkeypatch):
    dm.game["prizeNotification"] = {"play": False, "email": False, "instagram": True}
    dm.db.Table("games").put_item(Item=dm.game)
    award = dm.award()
    award["deliveryChannels"] = dm.game["prizeNotification"]
    award["prize"] = {"id": "p1", "source": "kivly", "name": "Club", "locationId": "loc"}
    award["instagramDelivery"] = {"state": "queued", "work": "pending", "dueAt": 0}
    award["customerId"] = "customer"
    stack_prizes.table(dm.db).put_item(Item=award)
    worker = _load_module("dm_wallet_worker", "src/reward_worker/lambda_function.py")
    monkeypatch.setattr(worker, "dynamo", dm.db)
    monkeypatch.setattr(worker, "_instagram_wallet_link", lambda *_: "https://club.kivly.store/add-to-wallet?customer_id=private")
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    job = dm.jobs[0]
    worker.lambda_handler({"gameId": job["gameId"], "id": job["id"]}, None)
    assert dm.award()["state"] == "queued"
    assert not dm.graph.called
    saved = dm.award()
    saved["state"] = "confirmed"
    stack_prizes.table(dm.db).put_item(Item=saved)
    stack_prizes.task_table(dm.db).rows[("GAME01", job["id"])]["dueAt"] = 0
    worker.lambda_handler({"gameId": job["gameId"], "id": job["id"]}, None)
    worker.lambda_handler({"gameId": job["gameId"], "id": job["id"]}, None)
    assert dm.graph.call_count == 1
    assert "https://club.kivly.store/add-to-wallet?" in dm.graph.call_args.kwargs["json_body"]["message"]["text"]
    assert dm.award()["instagramDmState"] == "accepted"
    assert stack_prizes.public_awards(dm.db, dm.game, dm.player(), lambda _: "signed")["walletUrl"] is None


@pytest.mark.parametrize("dm", ["STACK", "CROSS"], indirect=True)
def test_dm_recovery_and_mixed_rules_do_not_automatically_grant_kivly(dm):
    other = dm.award()
    other["id"] = "award_other"
    other["prize"]["source"] = "kivly"
    other["instagramDelivery"] = {"state": "connection_required"}
    table = stack_prizes.table(dm.db)
    stack_prizes.transact(dm.db, [stack_prizes.put(other)])
    dm.follow.side_effect = [instagram.InstagramTransientError(), {"isFollowing": True}, {"isFollowing": True}]
    dm.event(message={"text": "PREMIO", "mid": "first", "referral": {"ref": dm.ref}})
    dm.run()
    assert dm.award()["state"] == "instagram_required"
    assert dm.graph.call_count == 1
    assert "reintentando" in dm.graph.call_args.kwargs["json_body"]["message"]["text"]
    stack_prizes.task_table(dm.db).rows[("GAME01", dm.jobs[0]["id"])]["dueAt"] = 0
    dm.run()
    assert dm.award()["state"] == "available"
    assert table.rows[("GAME01", other["id"])]["state"] == "connection_required"
    stack_prizes.release_instagram_awards(dm.db, dm.game, dm.player())
    assert table.rows[("GAME01", other["id"])]["state"] == "connection_required"


def test_template_wires_instagram_routes_and_webhook():
    template = (BACKEND_ROOT / "template.yaml").read_text(encoding="utf-8")
    assert "StandInstagramWebhook:" in template
    assert "Path: /webhook/instagram" in template
    assert "          /v2/instagram:\n" in template
    assert "          /v2/instagram/connect:\n" in template
    assert "          /v2/events/{eventId}/instagram/analytics:\n" in template
    assert "Path: /v2/public/events/{eventId}/me/instagram/link" in template
    assert "Path: /v2/public/events/{eventId}/me/instagram/check" in template
