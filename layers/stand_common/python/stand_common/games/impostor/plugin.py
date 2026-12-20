from stand_common.game_runtime.contracts import Game


def configure(raw, item, catalog):
    merged = dict((item.get("type") or {}).get("IMPOSTOR") or {})
    if raw.get("maxPlayers") is not None:
        try:
            maximum = int(raw["maxPlayers"])
        except (TypeError, ValueError):
            raise ValueError("settings.impostor.maxPlayers must be an integer.") from None
        if not 3 <= maximum <= 25:
            raise ValueError("settings.impostor.maxPlayers must be between 3 and 25.")
        merged["maxPlayers"] = maximum
    if raw.get("words") is not None:
        if not isinstance(raw["words"], list):
            raise ValueError("settings.impostor.words must be an array of strings.")
        words = [str(word).strip() for word in raw["words"] if str(word).strip()]
        if not words:
            raise ValueError("settings.impostor.words must contain at least one word.")
        merged["words"] = words[:250]
    return merged


def moderate(meta, action, body):
    from .commands import execute
    return execute(meta, action, body)


IMPOSTOR = Game("IMPOSTOR", operator=("state", "start_round", "submit_vote", "advance_turn",
                                      "start_voting", "finish_voting"), configure=configure, moderate=moderate)
