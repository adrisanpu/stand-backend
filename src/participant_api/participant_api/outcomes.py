from stand_common.utils import get_game_type_blob


def stack_ranking_prize_eligible(meta: dict, rank) -> bool:
    prize = (meta.get("prizeCatalog") or {}).get("ranking") or {}
    top_x, limit = prize.get("topX"), prize.get("limit")
    return bool(
        rank is not None and top_x is not None and rank >= 1 and rank <= top_x
        and (limit is None or rank <= limit)
        and (prize.get("name") or prize.get("imageKey"))
    )


def t1mer_prize_outcome(meta: dict, awards: list, check_pending_calcs) -> str:
    """Explicit, verifiable prize outcome for T1MER participants."""
    if awards:
        return "won"
    catalog = meta.get("prizeCatalog") or {}
    active_slots = [
        slot for slot, prize in catalog.items()
        if isinstance(prize, dict) and prize.get("name") and prize.get("limit") != 0
    ]
    if not active_slots:
        return "not_applicable"
    if (
        meta.get("isActive", True) is False
        and meta.get("lifecycleState") == "inactive"
        and meta.get("closeCycle")
        and meta.get("nativeSettledCycle") == meta.get("closeCycle")
    ):
        if "raffle" in active_slots and not meta.get("archivedAt"):
            return "pending"
        try:
            if check_pending_calcs():
                return "pending"
        except Exception:
            return "pending"
        return "lost"
    return "pending"


def has_ruleta_panel_prizes(meta: dict) -> bool:
    ruleta_cfg = (meta.get("type") or {}).get("RULETA")
    if not isinstance(ruleta_cfg, dict):
        return False
    return any(isinstance(p, dict) and p.get("sharedPrizeId") for p in (ruleta_cfg.get("panels") or []))


def letras_prize_outcome(
    meta: dict,
    player: dict,
    awards: list,
    prize_unavailable: list,
    check_pending_calcs,
) -> str:
    """Explicit, verifiable prize outcome for LETRAS participants."""
    if awards:
        return "won"
    catalog = meta.get("prizeCatalog") or {}
    active_slots = [
        slot for slot, prize in catalog.items()
        if isinstance(prize, dict) and prize.get("name") and prize.get("limit") != 0
    ]
    if not active_slots:
        return "not_applicable"
    if player.get("validated") and prize_unavailable and "raffle" not in active_slots:
        return "lost"
    if (
        meta.get("isActive", True) is False
        and meta.get("lifecycleState") == "inactive"
        and meta.get("closeCycle")
        and meta.get("nativeSettledCycle") == meta.get("closeCycle")
    ):
        if "raffle" in active_slots and not meta.get("archivedAt"):
            return "pending"
        try:
            if check_pending_calcs():
                return "pending"
        except Exception:
            return "pending"
        return "lost"
    return "pending"


def ruleta_prize_outcome(meta: dict, player: dict, awards: list) -> str:
    """Explicit, verifiable prize outcome for RULETA participants."""
    if awards:
        return "won"
    has_panel_prizes = has_ruleta_panel_prizes(meta)
    catalog = meta.get("prizeCatalog") or {}
    active_slots = [
        slot for slot, prize in catalog.items()
        if isinstance(prize, dict) and prize.get("name") and prize.get("limit") != 0
    ]
    if not has_panel_prizes and not active_slots:
        return "not_applicable"
    spun = get_game_type_blob(player, "RULETA").get("result") is not None
    if not spun:
        return "pending"
    if "raffle" in active_slots and not meta.get("archivedAt"):
        return "pending"
    return "lost"


def drive_prize_outcome(
    meta: dict,
    stack_prizes_payload: dict | None,
    native_awards: list,
    check_pending_calcs,
) -> str:
    """Aggregate distance-game outcome, independent of notification delivery."""
    if meta.get("gameType") == "CROSS":
        awards = (stack_prizes_payload or {}).get("awards") or native_awards
        if awards:
            confirmed = any(
                a.get("id") and (
                    (a.get("source") == "stand" and a.get("state") in ("available", "delivered"))
                    or (a.get("source") == "kivly" and a.get("state") == "confirmed")
                ) for a in awards
            )
            return "won" if confirmed else "pending"
    if stack_prizes_payload is not None:
        if stack_prizes_payload.get("awards"):
            return "won" if any(a.get("state") != "instagram_required"
                                for a in stack_prizes_payload["awards"]) else "pending"
        rules = (meta.get("rewardProgram") or {}).get("rules") or []
        if stack_prizes_payload.get("pending") or stack_prizes_payload.get("finalPrizesPending"):
            return "pending"
        if not rules:
            return "not_applicable"
        if meta.get("rewardState") == "closed":
            has_raffle = any(isinstance(r, dict) and r.get("condition", r.get("kind")) == "raffle" for r in rules)
            if has_raffle and not meta.get("archivedAt") and not (meta.get("raffleWinners") or []):
                return "pending"
            try:
                if check_pending_calcs():
                    return "pending"
            except Exception:
                return "pending"
            return "lost"
        return "pending"
    return t1mer_prize_outcome(meta, native_awards, check_pending_calcs)
