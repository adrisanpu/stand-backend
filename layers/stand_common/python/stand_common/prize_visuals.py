"""Present the built-in prize model without external visual references."""
from stand_common.prize_models import valid_model_id

INPUT_FIELDS = {"visualAssetId", "previewAssetId"}
ASSETS = ("visualAsset", "previewAsset")


def bind(prize, owner, table):
    if INPUT_FIELDS & prize.keys():
        raise ValueError("UnsupportedPrizeVisual")
    return {}


def snapshot(prize):
    model = valid_model_id(prize.get("modelId"))
    return {"modelId": model} if model else {}


def without_visual(prize):
    return {k: v for k, v in prize.items() if k not in ASSETS and k != "modelId"}


def present(prize, owner, *, presign_get=None, bucket=None):
    return snapshot(prize)
