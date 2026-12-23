"""Visual choices outside the mechanics config. CROSS and STACK use their own snapshots."""

STYLES = {
    "BASKET": ("arena", "ball-hoop"),
    "DRIVE": ("barcelona", "convertible"),
    "EMPAREJA2": ("ivory", "cards"),
    "IMPOSTOR": ("desk", "dossier"),
    "LETRAS": ("table", "album"),
    "RULETA": ("casino", "wheel"),
    "T1MER": ("workbench", "timer"),
}


def resolve(game_type, source):
    if game_type not in STYLES:
        if "gameStyle" in source:
            raise ValueError("InvalidGameStyle")
        return {}
    scenario, assets = STYLES[game_type]
    default = {"scenario": scenario, "assets": assets}
    if source.get("gameStyle", default) != default:
        raise ValueError("InvalidGameStyle")
    return {"gameStyle": default}
