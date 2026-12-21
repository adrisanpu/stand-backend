# Desarrollo, ramas y publicación

[Índice](../README.md) · [Workflow del backend](../../.github/workflows/ci.yml)

Las PR hacia `dev` o `main` ejecutan pruebas. El despliegue automático del
backend solo se activa con un push a `dev` y `STAND_V2_READY=true`.
Los permisos de fusión y las conexiones de Amplify son ajustes remotos:
compruébalos antes de publicar. Producción requiere autorización independiente.

How to develop Stand across the three repos, what GitHub Actions does, and how GitHub Copilot should fit in.

Related: [DEV_ENVIRONMENT.md](DEV_ENVIRONMENT.md) (AWS setup), [stand-frontend new-game-playbook](https://github.com/adrisanpu/stand-frontend/blob/dev/docs/new-game-playbook.md) (new games).

## Repos and branches

| Repo | Default branch | Integration branch | Prod deploy |
|------|----------------|--------------------|-------------|
| stand-backend | `main` | `dev` | Manual `sam deploy --config-env prod` |
| stand-frontend | `main` | `dev` | Amplify (`playstand.app`) |
| stand-website | `main` | — (work on `main` or add `dev` later) | Amplify on `main` |

Preferred policy: **squash merge only** (repo-level setting). See [`scripts/apply-squash-merge-settings.ps1`](../../scripts/apply-squash-merge-settings.ps1).

## End-to-end flow

```mermaid
flowchart TB
  subgraph local [Local / Copilot agent]
    A[Branch from dev]
    B[Code + local tests]
    C[Push + open PR to dev]
  end
  subgraph github [GitHub]
    D[CI checks]
    E[Squash merge to dev]
  end
  subgraph deploy [Environments]
    F[Backend: Actions deploys stand-backend-dev]
    G[Frontend: Amplify branch dev]
    H[Prod: main + manual deploy]
  end
  A --> B --> C --> D --> E
  E -->|STAND_V2_READY=true| F
  E --> G
  E -.->|release| H
```

### 1. Feature branch

```bash
git checkout dev && git pull
git checkout -b feature/my-change
```

| Repo | Verify locally before PR |
|------|--------------------------|
| stand-backend | `pytest tests/`, `sam build` |
| stand-frontend | `npm run build` (and `npm run dev` for UI) |
| stand-website | `npm run build` |

### 2. Pull request to `dev`

Open a PR **into `dev`** (backend and frontend). CI runs automatically:

| Repo | Workflow | PR job |
|------|----------|--------|
| stand-backend | `.github/workflows/ci.yml` | `test` — pytest |
| stand-frontend | `.github/workflows/ci.yml` | `build` — `tsc`, Vite, tests and lint |
| stand-website | `.github/workflows/ci.yml` | `build` — Vite |

Fix failures before merging. Follow the repository's squash policy.

### 3. After merge to `dev`

| What | How |
|------|-----|
| Backend API (dev) | A push to `dev` triggers `deploy-dev` only when the Actions variable `STAND_V2_READY=true` |
| Frontend UI (dev) | Amplify app connected to branch `dev` → `dev.playstand.app` |
| Data | DynamoDB `stand-dev-*`, dev API Gateway host, URL path `/prod` |

Use the [v2 cutover runbook](MIGRATION_V2.md) before enabling automatic
deployment. The backend gate does not pause Amplify.

### 4. Production

1. PR **`dev` → `main`** (squash merge).
2. **Backend:** local `sam deploy --config-env prod` (`confirm_changeset = true` in `samconfig.toml`).
3. **Frontend / website:** Amplify deploy from `main`.

CI **never** deploys prod.

## Cross-repo changes

For a new game or API contract:

1. Backend first (routes, Lambdas, `type.<GAME_TYPE>` blob).
2. Frontend second (`src/games/<id>/`, `gameTypeMap`, register in `index.ts`).
3. Use matching uppercase frontend game IDs and backend `GAME_TYPE`; frontend module folders are lowercase.

## GitHub Copilot in PyCharm

See [COPILOT.md](../modelos/COPILOT.md) for the configuration layout, feature workflow and
how to check discovery in PyCharm.

For non-trivial changes, inspect first, clarify consequential ambiguity, present
a plan and wait for user approval before implementation. Keep changes focused
and report checks and limitations. Cross-repo work normally lands backend first,
then frontend, followed by verification on dev.

Do not create branches, commits or PRs, push, deploy, or perform destructive
operations without an explicit request or approval. When a PR is requested,
follow the branch flow above, run relevant checks and wait for CI. Do not commit
secrets or confuse game ID and type casing.


## One-time infrastructure

- OIDC stack: [`infra/github-actions-oidc.yaml`](../../infra/github-actions-oidc.yaml) → [`scripts/setup-github-oidc.ps1`](../../scripts/setup-github-oidc.ps1)
- GitHub secret `AWS_ROLE_ARN_DEV` on `adrisanpu/stand-backend`
- Squash-only merge: [`scripts/apply-squash-merge-settings.ps1`](../../scripts/apply-squash-merge-settings.ps1)

Details: [DEV_ENVIRONMENT.md § CI/CD](DEV_ENVIRONMENT.md#cicd).
