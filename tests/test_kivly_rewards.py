import json
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from stand_common import kivly_registration as registration, kivly_rewards, kivly_settings
from stand_common import kivly_participation
from stand_common.kivly import KivlyClient, KivlyError
from tests.email_fake import FakeDynamo, FakeDynamoError
from tests.test_email_verification import FakeKeyExpression, rig
from tests.test_kivly_registration import club
from tests.test_kivly_account import account_event, membership_game
from tests.test_public_web import public_mod, SECRET
from stand_common.utils import issue_player_token

from participant_api import participants, reward_api


@pytest.fixture
def reward_rig(monkeypatch):
    monkeypatch.setenv("KIVLY_REGISTRATION_TABLE", "registrations")
    monkeypatch.setenv("GAMEPLAYER_TABLE", "players")
    monkeypatch.setattr(kivly_participation, "Key", FakeKeyExpression)
    monkeypatch.setattr(kivly_participation, "ClientError", FakeDynamoError)
    game = {**membership_game(), "gameId": "ABC123", "gameType": "STACK",
            "kivlyReward": {"id": "reward-1", "name": "Coffee", "locationId": "location"}}
    player = {"gameId": "ABC123", "playerId": 7,
              "kivly": {"membership": {"customerId": "customer-1", "locationId": "location",
                                  "status": "confirmed", "phone": "+34 612345678",
                                  "consentVersion": game["kivly"]["consentVersion"]}},
              "type": {"STACK": {"score": 0, "attempt": {"status": "finished"}}}}
    conn = {"locationId": "location", "ownerId": "owner", "version": "v1",
            "clubSettings": {key: game["kivly"][key] for key in ("clubName", "privacyUrl", "termsUrl")}}
    client, table, records = MagicMock(), MagicMock(), {}
    client.list_rewards.return_value = [{"id": "reward-1", "name": "Coffee"}]
    client.customer_rewards.side_effect = [
        [], [{"id": "assignment-1", "customer_id": "customer-1", "reward_id": "reward-1",
              "appleWalletUrl": "https://api.getkivly.com/pass/abc", "googleWalletUrl": "https://pay.google.com/gp/v/save/abc"}],
    ]

    def put(Item, **kwargs):
        if Item["id"] in records:
            raise FakeDynamoError("ConditionalCheckFailedException")
        records[Item["id"]] = deepcopy(Item)

    def update(Key, ExpressionAttributeValues, **kwargs):
        records[Key["id"]]["state"] = ExpressionAttributeValues[":s"]
        if ":r" in ExpressionAttributeValues:
            records[Key["id"]]["redemptionId"] = ExpressionAttributeValues[":r"]
        else:
            records[Key["id"]].pop("redemptionId", None)

    table.get_item.side_effect = lambda Key, **_: {"Item": deepcopy(records[Key["id"]])} if Key["id"] in records else {}
    table.put_item.side_effect = put
    table.update_item.side_effect = update
    monkeypatch.setattr(registration, "connection", lambda *_: conn)
    monkeypatch.setattr(registration, "_client", lambda *_: client)
    monkeypatch.setattr(registration, "_table", lambda *_: table)
    return game, player, client, table, records


def reward_dynamo(player):
    dynamo = FakeDynamo()
    dynamo.seed("players", player)
    membership = (player.get("kivly") or {}).get("membership") or {}
    if membership.get("customerId") and membership.get("locationId"):
        dynamo.seed("registrations", kivly_participation.claim_item(
            player["gameId"], player["playerId"], membership,
        ))
    return dynamo


def test_zero_score_finished_game_receives_reward_and_wallet_links_once(reward_rig):
    game, player, client, table, records = reward_rig
    result = kivly_rewards.completion_reward(reward_dynamo(player), game, player)
    assert result["status"] == "confirmed"
    assert result["name"] == "Coffee"
    assert result["appleWalletUrl"].startswith("https://api.getkivly.com/")
    assert result["googleWalletUrl"].startswith("https://pay.google.com/")
    assert records["reward:ABC123:7"]["redemptionId"] == "assignment-1"
    client.earn_reward.assert_called_once_with("location", "owner", "customer-1", "reward-1")
    client.customer_rewards.side_effect = None
    client.customer_rewards.return_value = [
        {"id": "assignment-1", "reward_id": "reward-1", "customer_id": "customer-1"},
    ]
    game["kivlyReward"] = {"id": "different-reward", "name": "New prize", "locationId": "location"}
    again = kivly_rewards.completion_reward(reward_dynamo(player), game, player)
    assert again["status"] == "confirmed"
    assert again["name"] == "Coffee"
    client.earn_reward.assert_called_once()
    table.put_item.assert_called_once()


@pytest.mark.parametrize("blob", [{}, {"score": 1}, {"score": 1, "attempt": {"status": "started"}}])
def test_unfinished_player_cannot_receive_reward(reward_rig, blob):
    game, player, client, _, _ = reward_rig
    player["type"]["STACK"] = blob
    with pytest.raises(registration.RegistrationError, match="KivlyGameNotFinished"):
        kivly_rewards.completion_reward(reward_dynamo(player), game, player)
    client.earn_reward.assert_not_called()


def test_reward_requires_membership(reward_rig):
    game, player, client, _, _ = reward_rig
    player["kivly"]["membership"] = {}
    with pytest.raises(registration.RegistrationError, match="KivlyMembershipRequired"):
        kivly_rewards.completion_reward(reward_dynamo(player), game, player)
    client.earn_reward.assert_not_called()


def test_no_configured_reward_does_not_call_external_api(reward_rig):
    game, player, client, _, _ = reward_rig
    del game["kivlyReward"]
    assert kivly_rewards.completion_reward(reward_dynamo(player), game, player) == {"status": "none"}
    client.earn_reward.assert_not_called()


def test_uncertain_earn_is_pending_and_never_replayed(reward_rig):
    game, player, client, _, _ = reward_rig
    client.earn_reward.side_effect = KivlyError("KivlyUnavailable")
    assert kivly_rewards.completion_reward(reward_dynamo(player), game, player)["status"] == "pending"
    assert kivly_rewards.completion_reward(reward_dynamo(player), game, player)["status"] == "pending"
    client.earn_reward.assert_called_once()


def test_success_response_without_redemption_record_is_confirmed(reward_rig):
    game, player, client, _, _ = reward_rig
    client.customer_rewards.side_effect = [[], []]
    assert kivly_rewards.completion_reward(reward_dynamo(player), game, player)["status"] == "confirmed"
    assert kivly_rewards.completion_reward(reward_dynamo(player), game, player)["status"] == "confirmed"
    client.earn_reward.assert_called_once()
    assert client.customer_rewards.call_count == 2


def test_success_response_with_ambiguous_redemptions_is_confirmed_once(reward_rig):
    game, player, client, _, _ = reward_rig
    client.customer_rewards.side_effect = [
        [], [{"id": "assignment-1", "reward_id": "reward-1"},
             {"id": "assignment-2", "reward_id": "reward-1"}],
    ]
    assert kivly_rewards.completion_reward(reward_dynamo(player), game, player)["status"] == "confirmed"
    assert kivly_rewards.completion_reward(reward_dynamo(player), game, player)["status"] == "confirmed"
    client.earn_reward.assert_called_once()


def test_success_ack_is_not_reversed_by_post_earn_lookup_failure(reward_rig):
    game, player, client, _, _ = reward_rig
    client.customer_rewards.side_effect = [[], KivlyError("KivlyUnavailable")]
    assert kivly_rewards.completion_reward(reward_dynamo(player), game, player)["status"] == "confirmed"
    client.earn_reward.assert_called_once()


def test_confirmed_reward_is_still_confirmed_if_redemption_history_is_empty(reward_rig):
    game, player, client, table, records = reward_rig
    records["reward:ABC123:7"] = {
        "id": "reward:ABC123:7", "state": "confirmed", "rewardId": "reward-1",
        "name": "Coffee", "locationId": "location", "customerId": "customer-1",
        "redemptionId": "assignment-1",
    }
    client.customer_rewards.return_value = []

    result = kivly_rewards.completion_reward(reward_dynamo(player), game, player)

    assert result["status"] == "confirmed"
    assert result["appleWalletUrl"] is None
    client.earn_reward.assert_not_called()


def test_existing_customer_is_reused_without_modifying_phone(club):
    from tests.test_kivly_registration import customer, request, drain
    club["client"].rows = [customer(phone="+34 699999999")]
    request(club)
    assert club["client"].posts == 0
    drain(club)
    result = request(club)
    assert result["customerId"] == "existing"
    assert result["phone"] == "+34 699999999"
    assert club["client"].rows[0]["phone"] == "+34 699999999"
    assert club["client"].posts == 0


def test_conditional_reservation_loser_does_not_earn(reward_rig):
    game, player, client, table, _ = reward_rig
    table.put_item.side_effect = FakeDynamoError("ConditionalCheckFailedException")
    with pytest.raises(registration.RegistrationError, match="KivlyRewardBusy"):
        kivly_rewards.completion_reward(reward_dynamo(player), game, player)
    client.earn_reward.assert_not_called()


@pytest.mark.parametrize("url", ["http://api.getkivly.com/pass", "https://evil.test/pass",
                                 "https://pay.google.com@evil.test/pass", "https://api.getkivly.com:8080/pass"])
def test_invalid_wallet_urls_are_rejected(url):
    with pytest.raises(registration.RegistrationError, match="KivlyWalletInvalid"):
        kivly_rewards.wallet_url(url)


@pytest.mark.parametrize("phone", [None, "+34 600123456"])
def test_customer_creation_includes_phone_only_when_supplied(monkeypatch, phone):
    client = KivlyClient("id", "secret")
    customers = MagicMock(return_value={"id": "customer-1", "email": "test@club.test",
                                       "external_id": "external-1", "is_active": True})
    monkeypatch.setattr(client, "_customers", customers)
    client.create_customer("location", "owner", "Full Name", "test@club.test", "external-1", phone)
    body = customers.call_args.kwargs["customer"]
    assert body["name"] == "Full Name"
    assert body.get("phone") == phone
    assert ("phone" in body) == (phone is not None)


def test_reward_setting_validates_selected_business_catalog(reward_rig):
    game, _, client, _, _ = reward_rig
    games = MagicMock()
    games.get_item.return_value = {"Item": game}
    response = kivly_settings.handle(
        account_event({"gameId": "ABC123", "rewardId": "reward-1"}), "PUT", MagicMock(), games,
    )
    assert response["statusCode"] == 200
    assert games.update_item.call_args.kwargs["ExpressionAttributeValues"][":reward"] == {
        "id": "reward-1", "name": "Coffee", "locationId": "location",
    }
    response = kivly_settings.handle(
        account_event({"gameId": "ABC123", "rewardId": "wrong-business-reward"}), "PUT", MagicMock(), games,
    )
    assert response["statusCode"] == 409
    assert json.loads(response["body"])["error"] == "KivlyRewardUnavailable"


def test_catalog_maps_title_and_uses_skip_pagination(monkeypatch):
    client = KivlyClient("id", "secret")
    request = MagicMock(side_effect=[
        {"data": [{"id": "reward-1", "title": "Coffee", "status": "active"}],
         "total": 2, "page": 1, "limit": 100, "has_next": True, "has_previous": False},
        {"data": [{"id": "reward-2", "title": "Tea", "status": "active"}],
         "total": 2, "page": 2, "limit": 100, "has_next": False, "has_previous": True},
    ])
    monkeypatch.setattr(client, "_scoped_request", request)
    assert client.list_rewards("location", "owner") == [
        {"id": "reward-1", "name": "Coffee"}, {"id": "reward-2", "name": "Tea"},
    ]
    assert "skip=0" in request.call_args_list[0].args[2]
    assert "skip=100" in request.call_args_list[1].args[2]


def test_incomplete_catalog_cannot_be_used_to_select_a_reward(monkeypatch):
    client = KivlyClient("id", "secret")
    monkeypatch.setattr(client, "_scoped_request", MagicMock(return_value={
        "data": [], "total": 1, "page": 1, "limit": 100, "has_next": False, "has_previous": False,
    }))
    with pytest.raises(KivlyError, match="KivlyCatalogInvalid"):
        client.list_rewards("location", "owner")


def test_redemptions_use_array_contract_and_encoded_customer_id(monkeypatch):
    client = KivlyClient("id", "secret")
    request = MagicMock(return_value=[
        {"id": "assignment", "customer_id": "customer/a", "reward_id": "reward-1"},
    ])
    monkeypatch.setattr(client, "_scoped_request", request)
    assert client.customer_rewards("location", "owner", "customer/a")[0]["id"] == "assignment"
    assert request.call_args.args[2] == "/api/v1/redemptions/customer/customer%2Fa?page=1&limit=100"
    assert request.call_args.kwargs == {"response_type": list}


def test_redemptions_for_another_customer_are_rejected(monkeypatch):
    client = KivlyClient("id", "secret")
    monkeypatch.setattr(client, "_scoped_request", MagicMock(return_value=[
        {"id": "assignment", "customer_id": "another-customer", "reward_id": "reward-1"},
    ]))
    with pytest.raises(KivlyError, match="KivlyRewardsInvalid"):
        client.customer_rewards("location", "owner", "customer-1")


def test_earn_only_uses_documented_customer_and_reward_ids(monkeypatch):
    client = KivlyClient("id", "secret")
    request = MagicMock(return_value={"success": True, "message": "Reward earned"})
    monkeypatch.setattr(client, "_scoped_request", request)
    assert client.earn_reward("location", "owner", "customer-1", "reward-1")["success"] is True
    request.assert_called_once_with(
        "location", "owner", "/api/v1/redemptions/rewards/earn",
        body={"customer_id": "customer-1", "reward_ids": ["reward-1"]},
    )


@pytest.mark.parametrize("response", [{}, {"success": False}, {"success": 1}, {"success": None}])
def test_earn_requires_explicit_success_acknowledgement(monkeypatch, response):
    client = KivlyClient("id", "secret")
    monkeypatch.setattr(client, "_scoped_request", MagicMock(return_value=response))
    with pytest.raises(KivlyError, match="KivlyEarnNotConfirmed"):
        client.earn_reward("location", "owner", "customer-1", "reward-1")


def test_scoped_requests_reject_wrong_location_before_network(monkeypatch):
    client = KivlyClient("id", "secret")
    monkeypatch.setattr(client, "_authenticate", lambda: SimpleNamespace(location_id="different-location", owner_id="owner"))
    request = MagicMock()
    monkeypatch.setattr(client, "_send_request", request)
    with pytest.raises(KivlyError, match="KivlyScopeMismatch"):
        client.list_rewards("location", "owner")
    request.assert_not_called()


@pytest.mark.parametrize("path,body", [
    ("/api/v1/rewards/?skip=0&limit=100&status=active", None),
    ("/api/v1/redemptions/customer/test-customer", None),
    ("/api/v1/redemptions/rewards/earn", {"customer_id": "test-customer", "reward_ids": ["test-reward"]}),
])
def test_scoped_requests_send_actual_bearer_token(monkeypatch, path, body):
    client = KivlyClient("id", "secret")
    monkeypatch.setattr(client, "_authenticate", lambda: SimpleNamespace(
        location_id="location", owner_id="owner", value="synthetic-test-token",
    ))
    transport = MagicMock(return_value={})
    monkeypatch.setattr(client, "_send_request", transport)
    client._scoped_request("location", "owner", path, body=body)
    request = transport.call_args.args[0]
    assert request.get_header("Authorization") == "Bearer synthetic-test-token"
    assert request.get_method() == ("POST" if body else "GET")


def test_settings_catalog_requires_game_owner(reward_rig):
    game, _, client, _, _ = reward_rig
    games = MagicMock()
    games.get_item.return_value = {"Item": {**game, "ownerUserId": "another-owner"}}
    event = account_event()
    event["queryStringParameters"] = {"gameId": "ABC123"}
    response = kivly_settings.handle(event, "GET", MagicMock(), games, catalog=True)
    assert response["statusCode"] == 403
    client.list_rewards.assert_not_called()


def test_settings_catalog_reads_reward_details_for_owner(reward_rig):
    game, _, client, _, _ = reward_rig
    games = MagicMock()
    games.get_item.return_value = {"Item": game}
    detail = {"id": "reward-1", "title": "Coffee", "description": "A coffee"}
    client.get_reward.return_value = detail
    event = account_event()
    event["queryStringParameters"] = {"gameId": "ABC123", "rewardId": "reward-1"}

    response = kivly_settings.handle(event, "GET", MagicMock(), games, catalog=True)

    assert response["statusCode"] == 200
    assert json.loads(response["body"]) == {"ok": True, "reward": detail}
    client.get_reward.assert_called_once_with("location", "owner", "reward-1")


def test_settings_catalog_updates_reward_in_external_location(reward_rig):
    game, _, client, _, _ = reward_rig
    games = MagicMock()
    games.get_item.return_value = {"Item": game}
    client.update_reward.return_value = {"id": "reward-1", "name": "Tea"}
    payload = {
        "gameId": "ABC123", "rewardId": "reward-1", "title": "Tea",
        "description": "A cup of tea", "rewardType": "free_item",
        "value": 1, "pointsRequired": 25, "termsAndConditions": None,
        "validFrom": None, "validUntil": None, "maxRedemptions": None,
        "maxRedemptionsPerUser": None,
    }

    response = kivly_settings.handle(
        account_event(payload), "PUT", MagicMock(), games, catalog=True,
    )

    assert response["statusCode"] == 200
    assert json.loads(response["body"]) == {
        "ok": True, "reward": {"id": "reward-1", "name": "Tea"},
    }
    client.update_reward.assert_called_once_with(
        "location", "owner", "reward-1", {
            key: value for key, value in payload.items() if key not in {"gameId", "rewardId"}
        },
    )


def test_settings_catalog_blocks_external_reward_updates_when_disabled(reward_rig, monkeypatch):
    game, _, client, _, _ = reward_rig
    games = MagicMock()
    games.get_item.return_value = {"Item": game}
    monkeypatch.setenv("KIVLY_EXTERNAL_WRITES_ENABLED", "false")
    payload = {
        "gameId": "ABC123", "rewardId": "reward-1", "title": "Tea",
        "description": "A cup", "rewardType": "free_item", "value": 1,
        "pointsRequired": 1,
    }

    response = kivly_settings.handle(
        account_event(payload), "PUT", MagicMock(), games, catalog=True,
    )

    assert response["statusCode"] == 503
    assert json.loads(response["body"])["error"] == "KivlyWritesDisabled"
    client.update_reward.assert_not_called()


def test_reward_selection_can_be_removed(reward_rig):
    game, _, client, _, _ = reward_rig
    games = MagicMock()
    games.get_item.return_value = {"Item": game}
    response = kivly_settings.handle(
        account_event({"gameId": "ABC123", "rewardId": None}), "PUT", MagicMock(), games,
    )
    assert response["statusCode"] == 200
    assert games.update_item.call_args.kwargs["ExpressionAttributeValues"][":reward"] is None
    client.list_rewards.assert_not_called()


def test_public_reward_endpoint_uses_token_player_not_client_claims(reward_rig, monkeypatch):
    game, player, client, _, _ = reward_rig
    monkeypatch.setattr(participants, "get_game", lambda *_: game)
    monkeypatch.setattr(participants, "dynamo_r", reward_dynamo(player))
    get_player = MagicMock(return_value=player)
    monkeypatch.setattr(participants, "get_player", get_player)
    response = public_mod.lambda_handler({
        "rawPath": "/v2/public/events/ABC123/me/kivly/reward", "requestContext": {"http": {"method": "POST"}},
        "headers": {"authorization": "Bearer " + issue_player_token("ABC123", 7, SECRET)},
        "body": json.dumps({
            "gameId": "ABC123",
            "playerId": 999, "rewardId": "untrusted-reward",
        }),
    }, None)
    assert response["statusCode"] == 200
    assert json.loads(response["body"])["reward"]["status"] == "confirmed"
    get_player.assert_called_once_with("ABC123", 7)
    client.earn_reward.assert_called_once_with("location", "owner", "customer-1", "reward-1")


@pytest.mark.parametrize("token", ["invalid-token", issue_player_token("ZZZ999", 7, SECRET)])
def test_public_reward_endpoint_rejects_invalid_or_other_game_token(monkeypatch, token):
    get_game = MagicMock()
    monkeypatch.setattr(participants, "get_game", get_game)
    response = reward_api.kivly_reward({"body": json.dumps({
        "gameId": "ABC123", "playerToken": token,
    })})
    assert response["statusCode"] == 403
    get_game.assert_not_called()
