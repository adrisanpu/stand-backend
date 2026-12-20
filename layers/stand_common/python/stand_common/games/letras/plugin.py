from stand_common.game_runtime.contracts import Game


def assign(ctx):
    from .assignment import assign_letras
    return assign_letras(ctx)


def validate(ctx):
    from .validation import validate_letras
    return validate_letras(ctx)


def configure(raw, item, catalog):
    from stand_common.games.letras.word import normalize_letras_hex_color
    if "validationTimeLimitSeconds" in raw:
        raise ValueError("settings.letras.validationTimeLimitSeconds is no longer supported.")
    previous = (item.get("type") or {}).get("LETRAS") or {}
    merged = {k: v for k, v in previous.items() if k not in ("validationTimeLimitSeconds", "normalize")}
    if raw.get("objectiveWord") is not None:
        letters = "".join(c for c in str(raw["objectiveWord"]) if c.isalpha())
        if not letters:
            raise ValueError("settings.letras.objectiveWord must contain at least one letter.")
        if len(letters) > 40:
            raise ValueError("settings.letras.objectiveWord must be at most 40 letters.")
        merged["objectiveWord"] = letters.upper()
    for key in ("primaryColor", "accentColor"):
        if key in raw:
            try:
                color = normalize_letras_hex_color(raw[key])
            except ValueError:
                raise ValueError(f"settings.letras.{key} must be a valid #RRGGBB hex color.") from None
            if color is None:
                merged.pop(key, None)
            else:
                merged[key] = color
    return merged


LETRAS = Game("LETRAS", ("play",), ("validate",), assign=assign, validate=validate, configure=configure)
