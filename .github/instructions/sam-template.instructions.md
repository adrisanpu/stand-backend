---
description: AWS SAM infrastructure conventions
applyTo: "template.yaml,infra/**/*.yaml,infra/**/*.yml,samconfig.toml"
---

# AWS SAM

- Inspect existing resources, permissions, parameters, and callers before
  modifying infrastructure. Reuse existing roles when their permissions fit;
  otherwise use least privilege and justify changes.
- Preserve `Environment` (`dev` or `prod`), established logical IDs, and
  environment-specific physical names to avoid unintended resource replacement.
- The HTTP API stage is `prod` in both environments; dev uses a separate API.
  Keep Cognito authorization and unauthenticated OPTIONS behavior consistent
  with existing routes.
- Match existing `StandProd<Component>Fn<Action>` logical IDs,
  `stand-${Environment}-<component>-fn-<action>` function names and Globals.
  Refer to `docs/operacion/DEV_ENVIRONMENT.md` and `samconfig.toml` for deployment.
- Explain compatibility, migration, cost, rollback, and IAM effects in the plan
  when relevant. Never deploy without explicit approval.
