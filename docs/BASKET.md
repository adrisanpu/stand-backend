# BASKET backend contract

BASKET uses the existing game, participant, score, ranking, prize, and lifecycle
Lambdas. Its immutable `type.BASKET` configuration is version 1:

```json
{"configVersion":"1","durationMs":30000,"flightMs":2000,"cooldownMs":2200}
```

The public game response exposes `basketConfig`, `basketStartSnapshot`, and
`basketFinishSupported`. Participant score requests use the existing `/score`
route and player token:

- Start: `{gameId, playerToken, action:"start", attemptId}`
- Finish: `{gameId, playerToken, action:"finish", attemptId, shots:[...]}`

The start response includes the server-owned start time, `serverNow`,
`expiresAt`, and an immutable `configSnapshot`. Shots are integer records
`{atMs,vx,vy,vz}` with `atMs` from 0 to 29999, `vx` from -5000 to 5000,
`vy` from 6000 to 10000, and `vz` from -11000 to -5000. There are at most 14
shots, at least 2200ms apart. The score Lambda validates cadence/ranges,
simulates each shot with the deterministic v1 physics in
`stand_common.basket`, and persists only the server-computed score. Physics
constants are fixed in code: 10ms steps over 2 seconds, gravity 12, moving hoop
with 0.6m ring radius, 0.38m scoring clearance, and backboard collision plane
at z=-3.74m.

The technical end is `max(30000,last.atMs+2000)` (30000 for no shots). Finish
must be submitted no earlier than the technical end and no later than 120
seconds after it. An identical committed replay remains idempotent after this
window. Unsubmitted expired attempts are excluded from ranking and awards;
closing prevents new attempts but allows started attempts their original
submission window.

The ranking and prize management routes reuse STACK's historical shared
metadata and `/v1/game/stack/prizes` endpoint. BASKET permits Stand inventory
and `score`, `top_finish`, and `top_final` conditions only. Kivly delivery and
raffles are not supported. Existing STACK records, routes, and behavior remain
unchanged.
