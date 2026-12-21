# Entorno de desarrollo

[Índice](../README.md) · [Arquitectura](../practicas/01-arquitectura.md)

Para estudiar el backend no necesitas credenciales. Los procedimientos AWS
de esta guía son para operadores autorizados. Ejecuta los comandos desde la
raíz del repositorio indicado y comprueba la cuenta y el entorno antes de
modificar recursos. Los valores del repositorio no acreditan el estado remoto.

This guide covers one-time AWS setup and deploy for the **dev** stack (`stand-backend-dev`). Production uses `sam deploy --config-env prod` with its own authorized signing-secret configuration.

**Upgrading an existing stack:** follow [MIGRATION_V2.md](MIGRATION_V2.md)
before deploying. Keep `STAND_V2_READY` unset during cutover. `EnableWorkers`
defaults to `false`; activate it explicitly only after reconciliation.

## Prerequisites

- AWS CLI and SAM CLI configured for the authorized account in region `us-east-1`
- IAM user **`stand-deploy-cli`** with deploy permissions (CloudFormation, SAM, Cognito read, etc.)
- Access to Cognito User Pool `us-east-1_54eXBuNq1`

### AWS CLI profile (local dev)

Use profile **`stand-deploy-cli`** for all Stand work (`sam deploy`, `aws` scripts). Not the default `dj-os-bedrock-local` user.

One-time setup:

```powershell
aws configure --profile stand-deploy-cli
# Access key + secret for stand-deploy-cli, region us-east-1, output json
aws sts get-caller-identity --profile stand-deploy-cli
# Arn should end with :user/stand-deploy-cli
```

Per terminal session (or before `sam deploy`):

```powershell
cd stand-backend
.\scripts\use-stand-aws.ps1
```

`samconfig.toml` already sets `profile = "stand-deploy-cli"` for dev and prod deploys.

## 1. Secrets Manager

Create secrets (Stripe **test mode** keys recommended for dev):

| Secret name | Contents |
|-------------|----------|
| `stand/dev/stripe` | Stripe secret key (test) |

Same JSON shape as the prod secrets under `stand/prod/*`.

The template defaults to Secrets Manager, but the dev deployment selects
Parameter Store with `StripeCredentialsStore=parameter`. Before deploying dev,
provision `/stand/dev/stripe` as a standard `SecureString` containing the same
JSON, without exposing its value in commands or logs. Both billing Lambdas must be redeployed;
test checkout and webhooks before scheduling the original secret for deletion.
Revert the setting to `secretsmanager` while the original secret remains
available if rollback is needed. The equivalent production parameter is
`/stand/prod/stripe`. Parameter values must fit within 4 KiB; KMS and Parameter
Store permissions and charges also apply.

Provisioning or migrating the parameter requires explicit authorization.
Verify that the source has not changed between copying and switching stores;
no one-time migration script is included.

### Participant signing

The SAM `PlayerTokenSecret` parameter is required and has no default. Supply a
private key of at least 32 characters using the approved deployment mechanism,
not a committed `samconfig.toml` value. Assignment and public session recovery
use the same parameter through the SAM Globals environment.

Reuse an existing sufficiently strong key where possible. If the previous
environment used the old development default or a short key, coordinate key
provisioning/rotation before deployment: changing the key invalidates existing
participant/prize tokens. This development change does not provision or rotate
secrets.

If deploying from CI, arrange secure injection or reuse of the required
CloudFormation parameter in the deployment configuration before pushing to the
`dev` branch; the repository does not contain its value.

## 2. Cognito App Client (dev)

In the **same** User Pool as prod (`us-east-1_54eXBuNq1`):

1. Create app client **stand-dev** (or similar name).
2. **Do not** enable “Generate client secret” — the SPA uses PKCE without a secret; a confidential client causes `invalid_client_secret` on `/oauth2/token`.
3. Enable OAuth: Authorization code grant + PKCE.
4. Callback URLs:
   - `http://localhost:5173/auth/callback`
   - `https://dev.playstand.app/auth/callback`
5. Sign-out URLs:
   - `http://localhost:5173/logout`
   - `https://dev.playstand.app/logout`
6. Copy the **Client ID** into [`samconfig.toml`](../../samconfig.toml) (`CognitoAppClientId` under `[dev.deploy.parameters]`), `.env.development`, and Amplify env vars for `dev.playstand.app`.

### Login: `invalid_client_secret`

Cognito returns this when the app client has a **client secret** but the frontend token exchange (PKCE, no secret) does not send one. Fix:

1. Cognito → User pool `us-east-1_54eXBuNq1` → App clients → open the dev client (`5qh9cbsgtmriggl76740o0f5qa` or whatever is in Amplify).
2. If **Client secret** is set, you cannot remove it — create a **new** public app client (no secret), same OAuth settings and callback URLs as above.
3. Update `CognitoAppClientId` in `samconfig.toml`, `VITE_COGNITO_CLIENT_ID` in Amplify (dev app) and `.env.development`, then `sam deploy --config-env dev` and redeploy Amplify.
4. Confirm Amplify dev uses the **dev** client ID, not the prod client (prod clients often have a secret).

## API stage name (`/prod`)

Both stacks use `StageName: prod` (literal) on HTTP APIs so CloudFormation keeps `GameApiprodStage` on prod updates. Dev is isolated by **API Gateway id** (`stand-dev-game-api`) and **DynamoDB** (`stand-dev-*`), not by a `/dev` URL path. Frontend `VITE_API_BASE_URL` must end with `/prod` for both environments.

## 3. Deploy backend dev stack

### Email verification prerequisite and rollout

Follow [EMAIL_SETUP.md](../integraciones/EMAIL_SETUP.md) to provision the **single shared**
`playstand.app` SES identity in **us-east-1**, publish its DNS records, verify
`contact@playstand.app` for dev, and prepare sending/monitoring. Adding
parameters alone does not enable
delivery. Do not create duplicate domain identities in dev/prod stacks.
`samconfig.toml` explicitly supplies `EmailSenderAddress=contact@playstand.app`
for dev, `EmailSenderAddress=no-reply@playstand.app` for prod, and
`EmailIdentityName=playstand.app` for both environments.

The backend adds `stand-dev-email-verification-table` (and the corresponding
prod table), with string key `id` and numeric epoch-seconds `expiresAt` TTL for
pending challenges and rate counters. SAM sets `EMAIL_VERIFICATION_TABLE` in
the common environment; IAM controls actual access.
Permanent HMAC-keyed identity-to-player mappings in this table omit `expiresAt`;
they must survive challenge expiry to prevent concurrent duplicate registration.
Public request limits are 5/email/hour, 3000/IP/hour and 20000/environment/hour;
SES sending quotas and reputation remain account/region-wide across dev/prod.
Keep the existing strong `PlayerTokenSecret`; verification derives its own
purpose-separated key, so no extra secret is committed or provisioned.

Before publishing email-enabled forms, verify a controlled mailbox end-to-end
in dev: request an email in Spanish/English, honor the resend timestamp, submit
`challengeId` + `code` to join, and check expiration/rate-limit handling,
idempotent retries returning the same participant before original expiry, and
rejection when a challenge is reused for different registration data.
Use a verified recipient while SES is in its sandbox; do not test arbitrary
participants. Deploy backend before UI in a coordinated window: older email
forms cannot satisfy the new join contract. Refresh cached clients and avoid
live email-enabled campaigns during the transition. Preserve valid sessions;
new web registrations require verified email. Production requires explicit
approval, SES production access and manual deployment; nothing here deploys it.

```bash
sam build
sam deploy --config-env dev
```

The dev configuration enables `KivlyExternalWritesEnabled=true`: verified club
registrations can create real Kivly customers, and queued Kivly prizes can be
delivered. Use only authorized test participants and businesses. Set this
parameter to `false` and redeploy to restore read-only protection; new customer
creation then returns `KivlyWritesDisabled` and prize delivery stays queued.

The dev configuration also enables `StackRewardEmailEnabled=true` for authorized
testing. This enables the shared native STAND prize notification for all web
game types; Kivly awards keep their separate per-attempt Wallet/Email
choice. Existing campaigns/attempts keep wallet unless Email is selected for
new attempts. Kivly reward mail uses the verified SES sender above and the phone
stored in Kivly; confirm scanner acceptance with a designated test participant.
Deployment alone does not send a test email or prove physical redemption.
Set `StackRewardEmailEnabled=false` and redeploy to pause pending reward emails
across games.
The template default remains false and production configuration does not enable it.

Note outputs:

- `GameApiUrl` — use as `VITE_API_BASE_URL` in frontend (ends with `/prod`; same stage name as prod stack, different API host).
- `WebhooksApiUrl` — use in Stripe test / Meta dev app if testing webhooks.

## 4. Frontend local dev

In `stand-frontend`, set `.env.development` (or copy from `.env.example`) with the dev `GameApiUrl` and dev Cognito client ID. Then:

```bash
npm run dev
```

## 5. Amplify (dev.playstand.app)

Connect the `stand-frontend` repo to a separate Amplify app with [`amplify.yml`](../../../stand-frontend/amplify.yml). Set environment variables at build time (override localhost redirects):

```env
VITE_API_BASE_URL=https://<game-api-id>.execute-api.us-east-1.amazonaws.com/prod
VITE_COGNITO_DOMAIN=us-east-154exbunq1.auth.us-east-1.amazoncognito.com
VITE_COGNITO_CLIENT_ID=<DEV_CLIENT_ID>
VITE_COGNITO_REDIRECT_URI=https://dev.playstand.app/auth/callback
VITE_COGNITO_LOGOUT_URI=https://dev.playstand.app/logout
```

## 6. Optional: seed data and media

```bash
# Catalog (Empareja2)
python scripts/populate_empareja2_catalog.py --table stand-dev-catalog-table

# Default user media in dev bucket
python scripts/upload_user_media_defaults.py --bucket stand-dev-user-media-<AWS_ACCOUNT_ID>
```

## 7. Webhooks (optional)

- **Stripe (test):** point webhook to `{WebhooksApiUrl}/webhook/stripe`.

## Validation checklist

- [ ] `sam deploy --config-env dev` creates tables `stand-dev-*` and API (stage path `/prod` on dev API host)
- [ ] Login at `http://localhost:5173` hits dev API (check Network tab: dev API host, path `/prod`)
- [ ] Login at `https://dev.playstand.app` works
- [ ] Create a test game; prod tables unchanged
- [ ] Shared SES identity is verified in us-east-1; controlled-mailbox OTP request/join succeeds
- [ ] Sender reputation/quota alarms and bounce/complaint handling are operational before public sending
- [ ] Form rollout is coordinated; valid sessions work and new registrations verify email
- [ ] `sam deploy --config-env prod` changeset has no resource replacements (only metadata or empty)

## Tear down dev stack

```bash
aws cloudformation delete-stack --stack-name stand-backend-dev --region us-east-1
```

If deletion fails, inspect retention policies and bucket contents first.
Deleting stored files requires separate authorization and verified backups.

## CI/CD

Full cross-repo workflow (branches, CI jobs, prod, Copilot): **[DEVELOPMENT_WORKFLOW.md](DEVELOPMENT_WORKFLOW.md)**.

### Branch flow

| Step | Action |
|------|--------|
| Feature work | Open PR **into `dev`** → **squash merge** (repo allows only squash) |
| After merge to `dev` | GitHub Actions runs `pytest` on PRs. A push to `dev` deploys only when `STAND_V2_READY=true`. |
| Production | Merge `dev` → `main` when ready; deploy prod **manually**: `sam deploy --config-env prod` |

Frontend/website: PRs to `dev` also use squash merge; `npm run build` runs on PRs. Hosted UI deploy stays on Amplify (branch/app per environment).

### One-time: GitHub Actions OIDC (backend deploy)

1. Deploy the IAM role (us-east-1):

   ```powershell
   cd stand-backend
   .\scripts\setup-github-oidc.ps1
   ```

   Or manually: `aws cloudformation deploy --template-file infra/github-actions-oidc.yaml --stack-name stand-github-actions-oidc --capabilities CAPABILITY_NAMED_IAM --region us-east-1`

2. Copy the stack output `RoleArn`.

3. In GitHub **adrisanpu/stand-backend** → Settings → Secrets → Actions, add:

   | Secret | Value |
   |--------|--------|
   | `AWS_ROLE_ARN_DEV` | Role ARN from step 2 |

4. After the coordinated migration, set the Actions repository variable `STAND_V2_READY=true` to enable `deploy-dev` on pushes to `dev`. Prod is never deployed from CI.

### Squash merge (all 3 repos, GitHub Free)

Private repos on the free plan cannot use branch rulesets. Use **squash-only** at repo level (applies to all branches, including `main`):

```powershell
cd stand-backend
.\scripts\apply-squash-merge-settings.ps1
```

Already applied if merge commit and rebase are disabled in **Settings → General → Pull requests**.

### SAM config note

`[dev.deploy.parameters]` uses `confirm_changeset = false` so CI can deploy non-interactively. Prod keeps `confirm_changeset = true` for local deploys.
