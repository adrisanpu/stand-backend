---
description: Python Lambda and shared backend conventions
applyTo: "src/**/*.py,layers/**/*.py"
---

# Python Lambda

- Follow the surrounding handler and shared-layer patterns. Operator-authenticated
  handlers obtain Cognito claims with `_get_claims(event)` and validate the
  `sub`; public and participant endpoints have their own authentication contracts.
- `_get_claims` returns an empty dictionary when claims are absent; it does not
  raise a 401. `_read_json_body` returns `None` for invalid JSON and `{}` for
  an empty body; validate the result and return the appropriate error.
- Use `_resp` for API responses; it sanitizes non-string bodies. For other JSON
  serialization, convert DynamoDB `Decimal` values with `_json_sanitize` or
  `_as_int` where appropriate.
- Use `get_game_type_blob` and `set_game_type_blob` for game-specific data in
  `type.<GAME_TYPE>`. Game types are uppercase. The setter ensures the parent
  map and updates the nested key in two calls; preserve its conditions.
- Resolve table names via the existing environment variables, not hardcoded
  environment-specific physical names. Never log secrets or participant data.
