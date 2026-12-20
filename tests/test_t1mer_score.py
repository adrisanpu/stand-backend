"""T1MER store_score one-attempt guard."""
import importlib.util
import sys
import pytest
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

ROOT = Path(__file__).parent.parent
from stand_common.games.t1mer import scoring as t1mer


def test_store_score_rejects_already_scored():
    gp = MagicMock()
    gp.get_item.return_value = {
        "Item": {
            "gameId": "ABCDEF",
            "playerId": 1,
            "username": "Ana",
            "type": {"T1MER": {"timer": Decimal("10.1"), "score": Decimal("100")}},
        }
    }
    out = t1mer.store_score("ABCDEF", "T1MER", gp, {"playerId": 1, "timer": "9.9", "score": 50}, print)
    assert out["ok"] is False
    assert out["error"] == "already_scored"
    gp.update_item.assert_not_called()


def test_store_score_writes_when_no_prior_score():
    gp = MagicMock()
    gp.get_item.return_value = {
        "Item": {
            "gameId": "ABCDEF",
            "playerId": 1,
            "username": "Ana",
            "type": {"T1MER": {}},
        }
    }
    # ranking query returns the player after write
    gp.query.return_value = {
        "Items": [
            {
                "gameId": "ABCDEF",
                "playerId": 1,
                "username": "Ana",
                "type": {"T1MER": {"timer": Decimal("10.05"), "score": Decimal("50")}},
            }
        ]
    }
    out = t1mer.store_score("ABCDEF", "T1MER", gp, {"playerId": 1, "timer": "10.050", "score": 50}, print)
    assert out["ok"] is True
    assert out["rank"] == 1
    assert out["provisional"] is True
    gp.update_item.assert_called_once()
    update = gp.update_item.call_args.kwargs
    assert "leaderboardKey = :leaderboardKey" in update["UpdateExpression"]
    assert update["ExpressionAttributeValues"][":leaderboardId"] == "ABCDEF"


@pytest.mark.parametrize("visible,expected", [(True, 3), (False, None)])
def test_player_position_counts_earlier_ties_only_when_write_is_visible(visible, expected):
    gp = MagicMock()
    gp.get_item.return_value = {"Item": {"playerId": 2}}
    gp.query.return_value = {"Items": [
        {"playerId": pid, "type": {"T1MER": {"score": score, "timer": 10}}}
        for pid, score in [(1, 40), (2, 40), (3, 40), (4, 20), (5, 60)]
        if visible or pid != 2
    ]}
    result = t1mer.store_score("ABCDEF", "T1MER", gp, {"playerId": 2, "timer": 10, "score": 40}, print)
    assert result["rank"] == expected


def test_ranking_uses_profile_photo_resolver():
    gp = MagicMock()
    gp.query.return_value = {"Items": [{
        "gameId": "ABCDEF",
        "playerId": 1,
        "participantPhotoKey": "players/ABCDEF/1/profile.png",
        "type": {"T1MER": {"timer": Decimal("10.1"), "score": Decimal("100")}},
    }]}
    result = t1mer.get_ranking(
        "ABCDEF", "T1MER", gp, 10, print,
        profile_pic_url_fn=lambda item: f"signed:{item['participantPhotoKey']}",
    )
    assert result["results"][0]["profilePicUrl"] == "signed:players/ABCDEF/1/profile.png"


def test_ranking_keeps_page_order_on_ties_and_signs_only_the_visible_rows():
    gp = MagicMock()

    def player(pid, score):
        return {"playerId": pid, "type": {"T1MER": {"timer": 10, "score": score}}}

    gp.query.side_effect = [
        {"Items": [player(4, 5)], "LastEvaluatedKey": {"playerId": 4}},
        {"Items": [player(2, 10)], "LastEvaluatedKey": {"playerId": 2}},
    ]
    sign = MagicMock(side_effect=lambda row: f"photo:{row['playerId']}")
    result = t1mer.get_ranking("ABCDEF", "T1MER", gp, 2, print, profile_pic_url_fn=sign)
    assert [(r["playerId"], r["rank"], r["profilePicUrl"]) for r in result["results"]] == [
        (4, 1, "photo:4"), (2, 2, "photo:2"),
    ]
    assert sign.call_count == 2
    assert gp.query.call_args.kwargs["ExclusiveStartKey"] == {"playerId": 4}
    assert [call.kwargs["Limit"] for call in gp.query.call_args_list] == [2, 1]
    assert all(call.kwargs["IndexName"] == "leaderboard" and not call.kwargs.get("ConsistentRead")
               for call in gp.query.call_args_list)


@pytest.mark.parametrize("instagram", [None, "@ana"])
def test_score_and_operator_ranking_use_web_username_only(instagram):
    expected = "Ana 🌟"
    gp = MagicMock()
    player = {
        "gameId": "ABCDEF", "playerId": 1, "username": "Ana 🌟",
        "instagramUsername": instagram, "type": {"T1MER": {}},
    }
    gp.get_item.return_value = {"Item": player}
    gp.query.return_value = {"Items": [{
        **player, "type": {"T1MER": {"timer": Decimal("10.1"), "score": Decimal("100")}},
    }]}
    scored = t1mer.store_score("ABCDEF", "T1MER", gp, {"playerId": 1, "timer": "10.1", "score": 100}, print)
    assert scored["ok"] is True
    assert scored["username"] == expected
    ranking = t1mer.get_ranking("ABCDEF", "T1MER", gp, 10, print)
    assert ranking["results"][0]["username"] == expected
