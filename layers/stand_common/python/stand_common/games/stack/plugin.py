from stand_common.game_runtime.contracts import Game


def configure(raw, item, catalog):
    from stand_common.games.stack import rules as stack
    return stack.validate_config(raw, base=stack.game_config(item) if item else None)


def score(meta, payload, table, dynamo):
    from .scoring import store_score
    return store_score(meta["gameId"], table, payload, meta)


def project(player, table, photo):
    from stand_common.games.stack.rules import public_assignment
    return public_assignment(player, table, photo)


STACK = Game("STACK", ("start", "finish"), ("score",), evidence=("placements",), kivly=True,
             configure=configure, score=score, projection=project)
