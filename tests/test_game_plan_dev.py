from operator_api import resources


def test_is_user_pro_dev_stage_bypasses_free_plan(monkeypatch):
    monkeypatch.setenv("STAGE", "dev")
    assert resources.is_user_pro({"plan": "FREE"}) is True
    assert resources.is_user_pro(None) is True


def test_is_user_pro_prod_enforces_free_plan(monkeypatch):
    monkeypatch.setenv("STAGE", "prod")
    assert resources.is_user_pro({"plan": "FREE"}) is False
    assert resources.is_user_pro(None) is False
