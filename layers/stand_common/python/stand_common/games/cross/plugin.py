from stand_common.game_runtime.contracts import Game
from stand_common.games.drive.plugin import distance_score


def configure(raw, item, catalog):
    from stand_common.games.cross import rules as cross
    return cross.validate_config(raw or {}, base=cross.game_config(item) if item else None)


def project(player, table, photo):
    from stand_common.games.cross.rules import public_assignment
    return public_assignment(player, table, photo)


CROSS = Game("CROSS", ("start", "finish"), ("score",), evidence=("distance", "reason"),
             kivly=True, configure=configure, score=distance_score, projection=project)
