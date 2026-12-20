from stand_common.game_runtime.contracts import Game


def configure(raw, item, catalog):
    from stand_common.games.drive import rules as drive
    if raw is not None and raw != drive.DRIVE_CONFIG:
        raise ValueError("DRIVE mechanics are fixed for configVersion '1'.")
    return dict(drive.DRIVE_CONFIG)


def distance_score(meta, payload, table, dynamo):
    from stand_common.game_runtime.distance import handle_score
    return handle_score(meta, payload, table)


def project(player, table, photo):
    from stand_common.games.drive.rules import public_assignment
    return public_assignment(player, table, photo)


DRIVE = Game("DRIVE", ("start", "finish"), ("score",), evidence=("distance", "reason"),
             configure=configure, score=distance_score, projection=project)
