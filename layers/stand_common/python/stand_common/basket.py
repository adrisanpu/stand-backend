"""Versioned, deterministic BASKET shot simulation and replay validation."""
import hashlib
import json
import math
from datetime import datetime, timedelta, timezone


CONFIG_VERSION = "1"
BASKET_CONFIG = {
    "configVersion": CONFIG_VERSION,
    "durationMs": 30000,
    "flightMs": 2000,
    "cooldownMs": 2200,
}
MAX_SHOTS = 14
_SHOT_FIELDS = frozenset({"atMs", "vx", "vy", "vz"})
_DT = 0.01
_STEPS = 200
_START = (0.0, 0.65, 4.5)
_HOOP_Y = 2.4
_HOOP_Z = -3.0
_RING_RADIUS = 0.6
_BALL_RADIUS = 0.16
_BOARD_FRONT = -3.74
_SCORE_RADIUS = 0.38


def _hoop_x(time_seconds):
    phase = (time_seconds * 1.6 + 2) % 8
    return phase - 2 if phase <= 4 else 6 - phase


def game_config(game):
    """Validate the stored immutable v1 mechanics and return their public snapshot."""
    from stand_common.utils import get_game_type_blob
    config = get_game_type_blob(game, "BASKET")
    if config != BASKET_CONFIG:
        raise ValueError("InvalidBasketConfig")
    return dict(BASKET_CONFIG)


def validate_shots(shots):
    """Validate the bounded client replay, returning its technical end in ms."""
    if not isinstance(shots, list) or len(shots) > MAX_SHOTS:
        raise ValueError("InvalidShots")
    previous = None
    for shot in shots:
        if not isinstance(shot, dict) or set(shot) != _SHOT_FIELDS:
            raise ValueError("InvalidShot")
        for field in _SHOT_FIELDS:
            if type(shot[field]) is not int:
                raise ValueError("InvalidShot")
        if not 0 <= shot["atMs"] < BASKET_CONFIG["durationMs"]:
            raise ValueError("InvalidShot")
        if not -5000 <= shot["vx"] <= 5000:
            raise ValueError("InvalidShot")
        if not 6000 <= shot["vy"] <= 10000:
            raise ValueError("InvalidShot")
        if not -11000 <= shot["vz"] <= -5000:
            raise ValueError("InvalidShot")
        if previous is not None and shot["atMs"] < previous + BASKET_CONFIG["cooldownMs"]:
            raise ValueError("InvalidShotCadence")
        previous = shot["atMs"]
    return max(BASKET_CONFIG["durationMs"], previous + BASKET_CONFIG["flightMs"]
               if previous is not None else BASKET_CONFIG["durationMs"])


def simulate_shot(shot):
    """Return whether a single valid shot scores under the fixed v1 simulation."""
    if not isinstance(shot, dict) or set(shot) != _SHOT_FIELDS:
        raise ValueError("InvalidShot")
    if (any(type(shot[key]) is not int for key in _SHOT_FIELDS)
            or not 0 <= shot["atMs"] < BASKET_CONFIG["durationMs"]
            or not -5000 <= shot["vx"] <= 5000
            or not 6000 <= shot["vy"] <= 10000
            or not -11000 <= shot["vz"] <= -5000):
        raise ValueError("InvalidShot")

    x, y, z = _START
    vx, vy, vz = shot["vx"] / 1000, shot["vy"] / 1000, shot["vz"] / 1000
    scored = False
    for step in range(_STEPS):
        elapsed_start = step * _DT
        elapsed_end = (step + 1) * _DT
        next_x = x + vx * _DT
        next_y = y + vy * _DT - 0.5 * 12 * _DT * _DT
        next_z = z + vz * _DT
        next_vx, next_vy, next_vz = vx, vy - 12 * _DT, vz
        hoop_x = _hoop_x((shot["atMs"] / 1000) + elapsed_end)

        if not scored and y > _HOOP_Y and next_y <= _HOOP_Y:
            fraction = (y - _HOOP_Y) / (y - next_y)
            cross_x = x + (next_x - x) * fraction
            cross_z = z + (next_z - z) * fraction
            cross_ms = shot["atMs"] + (elapsed_start + _DT * fraction) * 1000
            cross_hoop_x = _hoop_x(cross_ms / 1000)
            dx, dz = cross_x - cross_hoop_x, cross_z - _HOOP_Z
            scored = dx * dx + dz * dz < _SCORE_RADIUS * _SCORE_RADIUS

        if (z >= _BOARD_FRONT and next_z < _BOARD_FRONT
                and abs(next_x - hoop_x) <= 1.2
                and _HOOP_Y <= next_y <= 4.5):
            next_z = _BOARD_FRONT
            next_vz = abs(next_vz) * 0.55

        dx, dz = next_x - hoop_x, next_z - _HOOP_Z
        radial = math.sqrt(dx * dx + dz * dz)
        if radial > 0:
            nearest_x = hoop_x + _RING_RADIUS * dx / radial
            nearest_z = _HOOP_Z + _RING_RADIUS * dz / radial
            nx, ny, nz = next_x - nearest_x, next_y - _HOOP_Y, next_z - nearest_z
            length = math.sqrt(nx * nx + ny * ny + nz * nz)
            if 1e-9 < length < _BALL_RADIUS + 0.06:
                nx, ny, nz = nx / length, ny / length, nz / length
                next_x = nearest_x + nx * (_BALL_RADIUS + 0.06)
                next_y = _HOOP_Y + ny * (_BALL_RADIUS + 0.06)
                next_z = nearest_z + nz * (_BALL_RADIUS + 0.06)
                dot = next_vx * nx + next_vy * ny + next_vz * nz
                if dot < 0:
                    next_vx -= 1.6 * dot * nx
                    next_vy -= 1.6 * dot * ny
                    next_vz -= 1.6 * dot * nz

        if next_y < _BALL_RADIUS:
            next_y = _BALL_RADIUS
            next_vy = abs(next_vy) * 0.45
            next_vx *= 0.8
            next_vz *= 0.8

        x, y, z = next_x, next_y, next_z
        vx, vy, vz = next_vx, next_vy, next_vz
    return scored


def replay(shots, snapshot=None):
    """Return ``(score, technical_end_ms, evidence_hash)`` after authoritative replay."""
    if snapshot != BASKET_CONFIG:
        raise ValueError("InvalidBasketConfig")
    technical_end_ms = validate_shots(shots)
    score = sum(1 for shot in shots if simulate_shot(shot))
    canonical = json.dumps(shots, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return score, technical_end_ms, hashlib.sha256(canonical.encode("ascii")).hexdigest()


def public_assignment(player, gp_table=None, profile_pic_url_fn=None, now=None):
    """Return the public BASKET assignment DTO without exposing internal evidence."""
    from stand_common.stack import player_rank
    from stand_common.utils import _parse_iso, mask_email

    now = now or datetime.now(timezone.utc)
    blob = (player.get("type") or {}).get("BASKET") or {}
    attempt = blob.get("attempt")
    email = (player.get("email") or "").strip()
    display = (player.get("username") or "").strip() or (
        mask_email(email) if email else f"Jugador {player.get('playerId', '')}"
    )
    result = {
        "gameType": "BASKET", "playerId": player.get("playerId"),
        "displayName": display, "attempt": None,
    }
    pic = profile_pic_url_fn(player) if profile_pic_url_fn else None
    if pic:
        result["profilePicUrl"] = pic
    if attempt:
        started = _parse_iso(attempt.get("startedAt"))
        status = attempt.get("status")
        absolute_expiry = _parse_iso(attempt.get("absoluteExpiresAt"))
        if status == "started" and absolute_expiry and now >= absolute_expiry:
            status = "expired"
        expiry = started + timedelta(milliseconds=BASKET_CONFIG["durationMs"]) if started else None
        result["attempt"] = {
            "attemptId": attempt.get("attemptId"),
            "status": status,
            "startedAt": attempt.get("startedAt"),
            "configVersion": attempt.get("configVersion", CONFIG_VERSION),
            "configSnapshot": attempt.get("configSnapshot", BASKET_CONFIG),
            "expiresAt": expiry.isoformat().replace("+00:00", "Z") if expiry else None,
            "serverNow": now.isoformat().replace("+00:00", "Z"),
        }
        if attempt.get("finishedAt"):
            result["attempt"]["finishedAt"] = attempt["finishedAt"]
    if blob.get("score") is not None:
        result["score"] = blob["score"]
        result["rank"] = player_rank(
            player["gameId"], player["playerId"], gp_table, game_type="BASKET",
        ) if gp_table else None
        if blob.get("scoreUpdatedAt"):
            result["scoreUpdatedAt"] = blob["scoreUpdatedAt"]
    return result
