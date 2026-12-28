"""CROSS v1: independently selectable cosmetics and distance finish reasons."""
from stand_common.games.stack import rules as stack
from stand_common.utils import get_game_type_blob

CONFIG_VERSION = "1"
DEFAULT_CONFIG = {"configVersion": CONFIG_VERSION, "character": "sudorin", "scenario": "barcelona"}
CHARACTERS = ("sudorin", "anot-at", "guiri-flash", "yaya-turbo", "xavi-ruedas", "blue-cube")
SCENARIOS = ("barcelona", "salamandra")
VALID_FINISH_REASONS = ("collision", "lag", "interrupted")


def validate_config(raw, *, base=None):
    if not isinstance(raw, dict):
        raise ValueError("settings.cross must be an object.")
    config = {**(DEFAULT_CONFIG if base is None else base), **raw}
    if (config.keys() != DEFAULT_CONFIG.keys() or config["configVersion"] != CONFIG_VERSION
            or config["character"] not in CHARACTERS or config["scenario"] not in SCENARIOS):
        raise ValueError("Invalid CROSS configuration.")
    return config


def game_config(game):
    if "type" not in game or (isinstance(game["type"], dict) and "CROSS" not in game["type"]):
        return validate_config({})
    return validate_config(get_game_type_blob(game, "CROSS"), base={})


def validate_finish_reason(reason):
    if reason not in VALID_FINISH_REASONS:
        raise ValueError("Invalid finish reason.")
    return reason


def public_assignment(player, gp_table=None, profile_pic_url_fn=None):
    result = stack.public_assignment(player, gp_table, profile_pic_url_fn, game_type="CROSS")
    if player.get("validationCode") is not None:
        result["validationCode"] = int(player["validationCode"])
    attempt = get_game_type_blob(player, "CROSS").get("attempt")
    if attempt:
        result["attempt"]["configSnapshot"] = validate_config(attempt["configSnapshot"], base={})
        if attempt.get("finishReason"):
            result["attempt"]["finishReason"] = attempt["finishReason"]
    return result
