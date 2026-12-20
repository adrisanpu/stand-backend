from stand_common.game_runtime.contracts import Game


def configure(raw, item, catalog):
    from stand_common.games.basket import rules as basket
    if raw is not None and raw != basket.BASKET_CONFIG:
        raise ValueError("BASKET mechanics are fixed for configVersion '1'.")
    return dict(basket.BASKET_CONFIG)


def score(meta, payload, table, dynamo):
    from .scoring import store_score
    return store_score(meta["gameId"], table, payload, meta)


def project(player, table, photo):
    from stand_common.games.basket.rules import public_assignment
    return public_assignment(player, table, photo)


BASKET = Game("BASKET", ("start", "finish"), ("score",), evidence=("shots",),
              configure=configure, score=score, projection=project)
