from stand_common.game_runtime.contracts import Game


def configure(raw, item, catalog):
    from stand_common.games.ruleta import rules as ruleta
    shared = None
    if raw and (raw.get("prizeReservations") or any(
        isinstance(panel, dict) and panel.get("sharedPrizeId") for panel in (raw.get("panels") or [])
    )):
        shared = catalog()
    return ruleta.validate_config(raw, base=ruleta.game_config(item) if item else None, shared_catalog=shared)


def validate(ctx):
    from stand_common.game_runtime.single_code import validate_generic
    return validate_generic(ctx)


RULETA = Game("RULETA", ("spin",), ("spin", "validate"), configure=configure, validate=validate)
