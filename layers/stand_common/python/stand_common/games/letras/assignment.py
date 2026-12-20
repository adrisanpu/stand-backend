from stand_common.game_runtime.initialization import assign_generic
from stand_common.games.letras.word import letras_letters_from_game_meta


def assign_letras(ctx: dict):
    patch = assign_generic(ctx)
    player_id = int(ctx.get("playerId") or 0)
    meta = ctx.get("gameMeta") or {}
    letters = letras_letters_from_game_meta(meta)
    letter = letters[(player_id - 1) % len(letters)]
    game_type = "LETRAS"
    t = patch["type"][game_type]
    t["letter"] = letter
    return patch
