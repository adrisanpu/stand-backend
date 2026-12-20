import os

from stand_common.game_runtime.contracts import Game


def score(meta, payload, table, dynamo):
    from stand_common import rewards as stack_prizes
    from stand_common.utils import log
    from .scoring import store_score

    def persist(**update):
        stack_prizes.transact(dynamo, [
            stack_prizes.game_update(meta, "", {":active": True}, extra=" AND isActive = :active"),
            {"Update": {"TableName": os.environ["GAMEPLAYER_TABLE"], **update}},
        ])
    return store_score(game_id=meta["gameId"], game_type_upper=meta["gameType"], gp_table=table,
                       payload=payload, log_fn=log, persist=persist)


def validate(ctx):
    from stand_common.game_runtime.single_code import validate_generic
    return validate_generic(ctx)


T1MER = Game("T1MER", ("score",), ("score", "validate"), score=score, validate=validate)
