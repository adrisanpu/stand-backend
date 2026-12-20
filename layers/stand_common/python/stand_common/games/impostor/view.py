from decimal import Decimal

from stand_common.utils import get_game_type_blob


def private_view(meta: dict, player: dict, game_id: str, participants) -> dict:
    """Per-player Impostor view: only the requesting player's own role, and the word only for the crew."""
    player_id = participants._as_int(player.get("playerId"))
    code = player.get("validationCode")
    blob = get_game_type_blob(meta, "IMPOSTOR")
    phase = blob.get("phase") or "lobby"
    turn_order = [participants._as_int(pid) for pid in (blob.get("turnOrder") or [])]
    in_round = phase != "lobby" and player_id in turn_order
    impostor_id = blob.get("impostorPlayerId")
    is_impostor = in_round and impostor_id is not None and participants._as_int(impostor_id) == player_id
    role = ("impostor" if is_impostor else "crew") if in_round else None

    current_turn = None
    if phase == "word_round" and turn_order:
        idx = participants._as_int(blob.get("wordRoundTurnIndex", 0))
        if 0 <= idx < len(turn_order):
            turn_id = turn_order[idx]
            turn_player = player if turn_id == player_id else participants.get_player(game_id, turn_id)
            current_turn = {
                "isMine": turn_id == player_id,
                "name": participants.player_display_label(turn_player or {"playerId": turn_id}),
            }

    winner = blob.get("winner") if phase in ("result", "finished") else None
    state = {
        "phase": phase,
        "round": participants._as_int(blob.get("round", 0)),
        "inRound": in_round,
        "role": role,
        "word": blob.get("selectedWord") if role == "crew" else None,
        "currentTurn": current_turn,
        "winner": winner,
        "won": (winner == "impostor") == is_impostor if winner in ("impostor", "crew") and in_round else None,
    }
    return {
        "playerId": player_id,
        "displayName": participants.player_display_label(player),
        "validationCode": int(code) if isinstance(code, Decimal) else code,
        "validated": bool(player.get("validated")),
        "impostor": state,
    }
