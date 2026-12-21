# Kivly · Conexión de cuenta

[Índice](../README.md) · [API del organizador](../api/organizador.md) · [Cliente del proveedor](../../layers/stand_common/python/stand_common/kivly.py)

La conexión pertenece al organizador. La inscripción se resuelve por evento
y cliente de Kivly; una adjudicación corresponde a una unidad de premio.
Son tres operaciones independientes. Las rutas `/api/v1` de este documento
son de Kivly, no de Stand.

See [KIVLY_INTEGRATION.md](KIVLY_INTEGRATION.md) for the full registration contract
and release considerations. Account connection is shared, but club membership is
required only for STACK and CROSS when enabled. Connection success is not evidence of a customer
registration or any reward/card delivery.

## External operations

`stand_common.kivly.KivlyClient` uses only the fixed HTTPS host
`https://api.getkivly.com`:

| Operation | Purpose |
| --- | --- |
| `POST /api/v1/auth/token` | Exchange server-only client credentials |
| `GET /api/v1/integration/context` | Verify authorized business and owner scope |
| `GET /api/v1/customers/` | Read-only checks and paginated identity resolution by email and phone |
| `GET /api/v1/customers/{customer_id}` | Revalidate a confirmed identity without relying on its current email |
| `POST /api/v1/customers/` | Create a customer for a consenting, email-verified participant in an eligible event |
| `GET /api/v1/rewards/` | Read the active catalog for owner selection |
| `POST /api/v1/rewards/` | Create an owner-requested reward |
| `GET /api/v1/rewards/{reward_id}` | Read a reward for editing |
| `PUT /api/v1/rewards/{reward_id}` | Update a reward from the organizer's catalog |
| `DELETE /api/v1/rewards/{reward_id}` | Delete an unused reward through inventory checks |
| `GET /api/v1/redemptions/customer/{customer_id}` | Read redemption history, not an inventory of unredeemed awards |
| `POST /api/v1/redemptions/rewards/earn` | Assign an earned unit from the server-side outbox |

Customer POST is never part of connect/status. It carries only `name`, `email`,
`external_id`, `source: "stand"` and the required `phone`. There are no
redemption, mark-used or Wallet-generation methods/routes. Reward creation is
available only from the authenticated owner prize panel and uses the
connected credential's authorized location; it does not accept a location from
the browser. The award flow uses `earn` only; uncertain writes are not
automatically retried.
The transport validates TLS, rejects redirects, bounds response size to 1 MiB,
uses an eight-second per-request timeout, and never retries a request internally.
Filtered customer searches are paginated and bounded. Results are matched using
normalized email and phone; broad or partial provider matches do not establish
identity. Filtered totals may be business-wide, so a filtered miss is only a
candidate miss, never proof that a customer is absent. Normal registration
rechecks both contacts under a durable creation lock and uses Kivly's create
endpoint when no clear match exists; it does not enumerate all customers to
prove absence. Incomplete results, duplicate identities and conflicting
contacts fail closed. Pending resolution does not grant access to play.

After an uncertain customer POST or when recovering an unresolved creation
intent, the worker scans the bounded customer directory only to reconcile the
exact persisted `external_id`. It never infers success from matching contacts or
repeats the POST automatically.

One authorized live test observed a customer POST with the exact existing email
and phone returning HTTP 201 with the original customer ID and `external_id`
despite a new submitted `external_id`. The resolver accepts this response only
when both normalized contacts and active status match, and verifies the returned
ID with a scoped read. This single probe is evidence of that observed case, not
a general provider guarantee; a returned customer with mismatching contacts is
blocked from membership.

Email and phone pointing to different customers produce an identity conflict.
A phone-only match with a different or blank Kivly email requires the authenticated
organizer to confirm the proposed identity. Approval never edits the Kivly record.
Customer creation, lookup and operator approval remain scoped to the current
account connection and consent; no browser-supplied customer ID grants membership.

## Credentials and isolation

By default, each connection/reconnection creates a new immutable Secrets Manager
secret: `stand/{env}/kivly/{sha256(organizer-id)}/{random-version}`. With the SAM
parameter `KivlyCredentialsStore=parameter`, new connections instead create an
SSM `SecureString` standard parameter under the same path prefixed with `/`.
Existing Secrets Manager connections remain readable until reconnected. The user
record stores only its private credential reference, authorized location/owner,
version and shared club settings.
Conditional version checks prevent concurrent updates from silently overwriting
one another. Replaced/disconnected Secrets Manager secrets are normally scheduled
for deletion with seven days' recovery. When a connection moves from Secrets
Manager to Parameter Store, the old secret is retained and a cleanup warning is
returned; verify it is no longer needed before separately scheduling deletion.
Replaced/disconnected Parameter Store parameters are deleted immediately and
cannot be recovered. Cleanup failure is explicitly reported.

An uncertain account write keeps its new secret for reconciliation rather than
deleting a secret that a successful-but-unacknowledged write might reference.
Investigate `KivlyConnectionReconciliationRequired`; do not silently discard it.

The organizer API manages credential references scoped to the environment.
Registration uses the participant API and `kivly_registration_worker`.
Games outside `KIVLY_GAMES` do not require club registration.
The delivery worker reads the scoped connection and processes durable tasks
and awards in DynamoDB, not a FIFO queue. With `EnableWorkers=true`, its schedule recovers pending
work independently of player sessions. Pre-earn errors can retry safely;
`sending` work interrupted after reservation requires reconciliation, not a
second earn. The owner prize panel exposes delivery states, safe error codes,
operation stages and upstream HTTP statuses. Registration and delivery logs use
the same stage/status fields without participant identifiers.
`KIVLY_EXTERNAL_WRITES_ENABLED=false` blocks customer creation, reward
creation and reward assignment while preserving read-only diagnostics. Check
the deployed parameter before using the feature; never make a live reward
creation request without explicit authorization and a designated test account.

Reward creation uses the bundled Public API `POST /api/v1/rewards/` contract and
requires HTTP 201 plus a valid `RewardResponse`. Kivly does not provide generic
idempotency for this operation. A timeout, server error or malformed success
response is reported as `KivlyRewardCreationUncertain`; refresh the active
catalog and inspect it before any explicit retry. The client never retries a
reward-creation POST automatically.

The business storefront origin is configured once in account `clubSettings.storefrontUrl`,
not inferred from a customer or redemption response. Until that key is saved,
each eligible program retains its own legacy URL; no game URL is promoted to the account.
An explicitly saved empty string disables the link for all eligible games. Only HTTPS `*.kivly.store`
origins are accepted. Public wallet links use the official `/add-to-wallet`
page and verified customer/location membership; STAND does not construct Apple
passes for Kivly or implement device push. No storefront URL should be saved
with a real customer ID in its query.

STACK can instead deliver a reward notification by email, exclusively per
game/attempt. The QR contains `CustomerResponse.phone`, per the operator's
provided scanner contract. Before sending, the worker reads the customer with
the existing scoped customer lookup and checks its ID against the award.
It never substitutes the STAND form phone, updates existing customers or calls
a Kivly redemption endpoint. Missing phone is an actionable notification error,
not an assignment failure. Kivly remains responsible for identification and
one-time consumption of each reward. QR acceptance outside wallet still needs
an authorized live test; phone QR is not a secret or single-use credential.

Tokens stay in process memory, not public responses or DynamoDB. Warm assignment
invocations cache clients by secret ARN and connection version; reconnecting or
changing club details cannot reuse a different owner's token. Connection reads
are consistent, malformed saved configuration fails closed, and API errors log
only safe codes. Never log credentials, tokens, complete participant email,
verification codes or request bodies.

## Evidence boundary

`tests/test_kivly_client.py`, `tests/test_kivly_account.py`,
`tests/test_kivly_registration.py` and `tests/test_kivly_rewards.py` are offline
mocked contract tests, not general live-provider guarantees. One separately
authorized test-account probe observed the exact existing-email-and-phone POST
reuse described above; it did not test arbitrary Kivly accounts or establish a
general deduplication guarantee. Filtered lookup completeness and broader live
behavior remain unverified.
`tests/test_stack_prize_rules.py` additionally covers idempotent stock
reservation, AND/OR selection, partial awards, native SDK serialization,
closure, individual redemption and uncertain-delivery handling. Live
reward/Wallet behavior is not proven by these tests.
