"""Supported games use mobile gameplay and web enrollment exclusively."""

from stand_common.game_runtime.registry import GAMES

PLAY_MODES = ("mobile",)
JOIN_CHANNELS = ("web",)
DISTANCE_GAMES = frozenset(name for name, game in GAMES.items() if "distance" in game.evidence)
ATTEMPT_GAMES = frozenset(name for name, game in GAMES.items() if game.evidence)
RANKING_GAMES = frozenset(name for name, game in GAMES.items() if game.score)
KIVLY_GAMES = frozenset(name for name, game in GAMES.items() if game.kivly)

_MOBILE_WEB = {"playModes": PLAY_MODES, "joinChannels": JOIN_CHANNELS}


class GameAccessError(ValueError):
    pass


def capabilities(game_type: str) -> dict:
    if (game_type or "").upper() not in GAMES:
        raise GameAccessError("UnsupportedGameType")
    return _MOBILE_WEB


def _norm(value):
    return value.strip().lower() if isinstance(value, str) else value


def resolve_game_access(item: dict | None) -> dict:
    """Return the approved policy, ignoring stale or malformed stored legacy values."""
    return {"playMode": "mobile", "joinChannel": "web"}


def validate_game_access(game_type: str, play_mode, join_channel) -> dict:
    """Strict check used before any write."""
    pm, jc = _norm(play_mode), _norm(join_channel)
    if pm not in PLAY_MODES:
        raise GameAccessError("playMode must be 'mobile'.")
    if jc not in JOIN_CHANNELS:
        raise GameAccessError("joinChannel must be 'web'.")
    caps = capabilities(game_type)
    if pm not in caps["playModes"] or jc not in caps["joinChannels"]:
        raise GameAccessError(
            f"{(game_type or '').upper()} does not support playMode '{pm}' with joinChannel '{jc}'."
        )
    return {"playMode": pm, "joinChannel": jc}


def access_for_create(game_type: str, play_mode=None, join_channel=None) -> dict:
    jc = "web" if join_channel is None else join_channel
    pm = "mobile" if play_mode is None else play_mode
    return validate_game_access(game_type, pm, jc)


def access_for_update(item: dict, play_mode=None, join_channel=None) -> dict:
    """Merge a partial update with the effective access; both fields are always returned."""
    gt = (item.get("gameType") or "").upper()
    current = resolve_game_access(item)
    jc = current["joinChannel"] if join_channel is None else join_channel
    pm = current["playMode"] if play_mode is None else play_mode
    return validate_game_access(gt, pm, jc)