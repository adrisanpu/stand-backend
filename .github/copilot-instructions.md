# Kivly integration development

Before implementing or changing any Kivly integration behavior, read
[`skills/kivly-integrations/SKILL.md`](skills/kivly-integrations/SKILL.md) and the references
relevant to the task. Treat
[`skills/kivly-integrations/references/openapi.json`](skills/kivly-integrations/references/openapi.json)
as the source of truth for Kivly Public API operations and schemas. Use
`python .github/skills/kivly-integrations/scripts/inspect_api.py search <term>` and
`python .github/skills/kivly-integrations/scripts/inspect_api.py operation METHOD /api/v1/path`
to check the bundled contract; do not invent endpoints, fields, scopes, monetary
units, response envelopes, or retry and idempotency behavior.

For this application's connection, registration, and reward behavior,
also follow [Kivly connection](../docs/integraciones/KIVLY_CONNECTION.md),
[Kivly integration](../docs/integraciones/KIVLY_INTEGRATION.md), and existing
`stand_common.kivly` patterns. Keep internal API behavior consistent with
those documents while validating upstream assumptions against the supplied
Kivly package.

Do not run live Kivly mutations or credential-based probes unless explicitly
authorized for the task and a designated test account. Never expose or log
credentials, tokens, or full participant data.

# Meta integration development

For Meta API integration research or development, consult
[`skills/api-integration/SKILL.md`](skills/api-integration/SKILL.md).
The remote MCP server requires separate setup and authorization; follow the
skill's privacy and approval safeguards and never guess tool results.

# Repository context

- Python 3.13 AWS SAM backend. Lambda handlers are in `src/`, shared code in
  `layers/stand_common/python/stand_common/`, infrastructure in `template.yaml`,
  tests in `tests/`, and deployment settings in `samconfig.toml`.
- Follow `.github/instructions/` for Lambda and SAM changes. Check the actual
  implementation before relying on old documentation or assuming an API.
- PR CI runs `pytest tests/ -q`. A push to `dev` builds and deploys the dev
  stack only if `STAND_V2_READY=true`. Production deployment is manual; never
  deploy without explicit approval.
- Use the [task index](../docs/modelos/README.md) for topic-specific sources and
  tests. See [Copilot setup](../docs/modelos/COPILOT.md) for discovery limitations.

# Feature development

- For non-trivial implementation, fixes, and refactors, read
  `.github/skills/senior-feature-dev/SKILL.md`, inspect first, present a plan,
  and wait for user approval before changing code. For trivial changes, give
  a short note and proceed. An explicitly approved plan is approval to implement.
- Ask about design-affecting ambiguities; reuse existing patterns, keep changes
  minimal and complete, validate at boundaries, and report unverified work.
- Do not create branches, commits or PRs, push, or perform destructive
  operations without the user's explicit request or approval.
