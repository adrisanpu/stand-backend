import boto3

from stand_common.game_runtime.contracts import Game
from . import catalog as pairs


def assign(ctx):
    from .assignment import assign_empareja2
    return assign_empareja2(ctx)


def validate(ctx):
    from .validation import validate_empareja2
    return validate_empareja2(ctx)


def configure(raw, item, catalog):
    merged = dict((item.get("type") or {}).get("EMPAREJA2") or {})
    for key, minimum in (("numPairs", 1), ("maxValidations", 0)):
        if raw.get(key) is None:
            continue
        try:
            value = int(raw[key])
            if value < minimum:
                raise ValueError
        except (TypeError, ValueError):
            raise ValueError(f"settings.empareja2.{key} must be >= {minimum} or omitted.") from None
        merged[key] = value
    if "selectedPairIds" in raw:
        ids = raw["selectedPairIds"]
        if ids is None:
            merged.pop("selectedPairIds", None)
        else:
            owner = item.get("ownerUserId")
            if not owner:
                raise ValueError("Missing catalog owner")
            table = boto3.resource("dynamodb").Table(pairs.TABLE_NAME)
            pairs.selected_groups(ids, pairs.query_items(table), table, owner)
            merged["selectedPairIds"] = ids
    if "selectedPairIds" in merged:
        merged["numPairs"] = len(merged["selectedPairIds"])
    return merged


EMPAREJA2 = Game("EMPAREJA2", ("validate",), ("validate",), assign=assign, validate=validate, configure=configure)
