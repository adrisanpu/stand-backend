# Kivly: account connection and STACK registration

## Release scope

### Confirmed membership and duplicate participation

There is no registration bypass or validation-off mode. For an enabled STACK
integration, registration must resolve an active Kivly customer before the
participant receives access. Legacy `pending-reconciliation` memberships remain
blocked; removing the bypass does not automatically repair historical data.
`KIVLY_EXTERNAL_WRITES_ENABLED` remains an operational safety switch, not a way
to report a successful registration without creating a customer.

Email or phone can locate an existing customer. The app preserves that customer's
data. If the two contacts identify different customers, registration stops with
an explicit conflict. A phone-only match whose Kivly email differs or is blank
requires organizer confirmation in the game registration review panel. No SMS
verification or automatic customer merge is performed.

Participation is unique per game, Kivly location and customer ID, not merely per
form email. The participant creation transaction reserves that identity together
with the player and game capacity, so simultaneous requests cannot create two
players for one customer. Starting STACK consumes its single attempt; reentry can
resume only that same attempt when recoverable. Finished attempts cannot restart.
Historical multiple participants sharing a customer require review and are not
silently picked or rewritten; existing rankings and rewards are preserved.

The registration queue and scheduled recovery must be deployed together with
the updated functions, registration table permissions and organizer review API.
An unresolved lookup is visible as pending and cannot grant gameplay access.
Deployment does not automatically replay historical rewards or emails. Test a
designated authorized contact before enabling a new environment; offline tests
are not evidence of a deployed integration or inbox delivery.

Normal registration uses positive scoped email/phone lookups, then rechecks
those contacts under a durable creation lock and calls customer creation directly
when no clear match exists; it does not enumerate the customer directory to prove
absence. This avoids the full-directory scan bottleneck for routine new
registrations, but filtered lookup misses are not proof that no profile exists
and Kivly's general deduplication behavior is not guaranteed. A bounded full
directory scan remains only for reconciling an uncertain POST, and that recovery
accepts only the exact persisted `external_id`. Monitor queue backlog and
reconcile uncertain creates before a large event.

A controlled live probe with one authorized test account observed HTTP 201
returning the original customer ID and original `external_id` when the POST
submitted the same exact email and phone with a new random `external_id`.
The resolver accepts that returned profile only when it is active and both
normalized contacts match, then reads it back by ID before granting membership.
This is evidence for that one probe, not a general Kivly deduplication guarantee.

The organizer connects Kivly once for the entire account. **Only STACK** uses
that connection to require club registration in this release. EMPAREJA2, T1MER,
RULET4 and other non-STACK games do not request club consent or call Kivly in
their public registration, session or gameplay flows, even when old game data
contains a Kivly flag.

The general form policy is independent of Kivly: full name (`username`) and
mandatory verified email in every game. Phone is configurable by default, but an
active Kivly account connection forces enabled, required phone for STACK, including
games configured before the connection was activated. Public/form-editor
`participantFields.phone` is `{"enabled":true,"required":true}` while active;
explicit field saves cannot weaken it (`KivlyPhoneRequired`, HTTP 400).
Legacy disabled/optional contact settings resolve to mandatory contacts; writes
cannot disable them. Registration starts with email, then missing identity/details
and consent, before verification. Optional address, company, sex, birth date and
legacy job title are game-configured profile fields, not Kivly customer attributes.
The existing public join support remains EMPAREJA2, T1MER, STACK and RULET4;
this feature does not introduce new game-specific join implementations.

STACK supports textual rules combining existing Kivly rewards and game-local
STAND prizes. Earned STAND units have individual collection QRs; Kivly units are
assigned server-side, including awards decided after the participant leaves.
The club card is added through the business's official Kivly storefront.
STACK owners can create Kivly rewards from the prize panel when connected.
Playstand does not redeem Kivly rewards, mark them used, generate passes or push
updates to devices. This extension's presence here is not evidence that it has
been deployed or that installed-wallet propagation is verified.

## Organizer API (Cognito authenticated)

`POST /v1/prizes/inventory` with `{"action":"delete","prizeId":"<inventory-id>"}`
deletes an unused, uninitialized Kivly reward from its connected account's
catalog using `DELETE /api/v1/rewards/{reward_id}` (204, empty body).
The inventory ID is resolved server-side; the client cannot supply an external
location or reward ID. Any event association, initialized balance, consumption
or movement history blocks deletion. STAND-only definitions continue using
the shared catalog endpoint. Uncertain external deletions return
`KivlyRewardDeletionUncertain` and are not retried automatically. Empty,
uninitialized orphan balance rows do not resurrect deleted catalog entries.
This deletion flow has only been checked offline with mocked transport.

The organizer connection route is `/v1/kivly`, handled by the game-management Lambda.
Use the organizer's existing authenticated API client. A game ID is not needed.

### Review phone-only identity matches

`GET /v1/game/kivly/registrations?gameId=ABC123` lists that game's pending
identity reviews to its authenticated owner. The organizer compares the submitted
contact details with the proposed Kivly record and explicitly confirms whether
they identify the same person.

`POST /v1/game/kivly/registrations?gameId=ABC123` accepts `{"requestId":"..."}`.
The server resolves the candidate from its saved request; it never trusts a
customer ID supplied by the browser. Approval revalidates the connection and
customer, records the actor and does not modify Kivly contact data. The participant
then retries the verified registration; the normal single-participation check
still applies. Conflicts between two different customer records are not merge
requests and cannot be approved through this action.

### Read connection: `GET /v1/kivly`

Disconnected is a successful state, not an error:

```json
{
  "ok": true,
  "connection": {
    "connected": false,
    "locationId": null,
    "locations": [],
    "clubSettings": null
  }
}
```

A connected response contains only the location authorized by the credential:

```json
{
  "ok": true,
  "connection": {
    "connected": true,
    "locationId": "location-id",
    "locations": [{"id": "location-id", "name": "Club name"}],
    "clubSettings": {
      "clubName": "Club name",
      "privacyUrl": "https://club.test/privacy",
      "termsUrl": "https://club.test/terms"
    }
  }
}
```

GET verifies the saved credentials using token/context and a read-only customer
listing. A connection failure returns an error, never a misleading disconnected
success. `clubSettings` can be null on older connections; those do not activate
STACK club registration. No secret ARN, credentials, owner ID or token is returned.
Generic `/v1/user` responses also omit the private connection.

### Connect/reconnect: `PUT /v1/kivly`

```json
{"clientId": "entered-in-owner-ui", "clientSecret": "entered-in-owner-ui"}
```

This authenticates and verifies scoped read access, creates a private Secrets
Manager entry, and atomically saves its reference on the organizer. It does not
create or modify any Kivly customer. New connections initialize club name from
the authorized location and legal URLs to
`https://playstand.app/pages/privacy-es.html` and
`https://playstand.app/pages/legal.html`. Reconnecting the same location retains
the organizer's saved club details.

Success: `{"ok":true}`. Old-secret cleanup failure is an additive success warning:
`{"ok":true,"warning":"KivlySecretCleanupRequired"}`.

### Save shared club details: `PUT /v1/kivly`

```json
{
  "clubSettings": {
    "clubName": "Club name",
    "privacyUrl": "https://club.test/privacy",
    "termsUrl": "https://club.test/terms"
  }
}
```

All three keys are required; names are limited to 200 characters and each URL to
2048. Enabled registration requires nonempty values and HTTP(S) legal URLs
without embedded credentials. `example.com` or its subdomains are demo settings
and leave registration disabled; they must not be used as real legal details.
Saving this object does not replace credentials. Success is `{"ok":true}`.
No connection returns HTTP 409 `KivlyConnectionRequired`. There is no per-game
enable switch. The scope remains STACK even though details are account-wide.

`clubSettings` also accepts optional `storefrontUrl: string`. Save only an HTTPS
`*.kivly.store` origin (maximum 300 characters), without credentials, path, query,
fragment or nonstandard port; a trailing slash is normalized away.
GET returns the saved key inside `connection.clubSettings`. It is shared by all
STACK games and overrides their legacy program URLs. Omitting it preserves an
already saved shared value; `""` explicitly disables all wallet links rather than
restoring game fallbacks. Until the key has ever been saved, use the individual
game's legacy URL. No old URL is automatically selected for the account.
Changing only the storefront does not change `consentVersion`, invalidate an
email challenge, or invalidate registered membership. Legal name/URLs and location
remain the inputs to consent versioning.

### Disconnect: `DELETE /v1/kivly`

Returns `{"ok":true}` (idempotent if already disconnected), optionally with the
cleanup warning above. It removes the account reference and schedules secret
deletion with a seven-day recovery window. It does not delete Kivly customers,
STAND players, consent records or creation intents. STACK stops requiring club
membership once the disconnect is read. Concurrent account writes fail with
HTTP 409 `KivlyConnectionChanged`; reload before retrying.

## Public registration contract

`GET /v1/public/game?gameId=ABC123` keeps its existing response. Only an active
STACK integration adds:

```json
{
  "loyalty": {
    "clubName": "Club name",
    "privacyUrl": "https://club.test/privacy",
    "termsUrl": "https://club.test/terms",
    "consentVersion": "opaque-server-generated-version"
  }
}
```

Missing connection, missing club details, demo-disabled settings and all
non-STACK games omit `loyalty`; do not show club consent in those cases.
Public field metadata always resolves email to `{"required":true}`. Phone is
`{"required":true,"enabled":true}` for active STACK Kivly or enabled prize-email
notifications; otherwise it respects explicit settings and defaults off/optional.
Address, company, sex and birthDate expose boolean `enabled` and `required`
(legacy enabled-only entries default `required:false`). Legacy `jobTitle` and
optional `profilePhoto` expose only `enabled`; neither accepts `required`.
Profile values are never public metadata.
There is no public customer ID, location ID or credential in `loyalty`.

### Request email challenge

`POST /v1/public/email/request`:

```json
{
  "gameId": "ABC123",
  "username": "Full Name",
  "email": "participant@club.test",
  "phone": "+34 612345678",
  "consent": true,
  "language": "es",
  "loyaltyConsentVersion": "version-returned-in-loyalty"
}
```

`username` is trimmed, nonempty and at most 100 Unicode characters; control
characters are rejected. Email is mandatory, validated and normalized. Every game's
phone is mandatory, trimmed, at most 64 characters, with at least three ASCII
digits and only an optional leading `+`, digits, spaces, parentheses or hyphens.
Settings cannot disable phone or make it optional. Existing valid sessions are not revoked
solely because they predate required phone.
Enabled optional fields are trimmed and bound into the email challenge before
being persisted on the participant: address up to 300 characters, company and
legacy job title up to 160, sex either `male` or `female` (otherwise HTTP 400
`invalid_sex`), birth date a valid non-future `YYYY-MM-DD`. Sex is optional;
empty values are omitted. It replaces job title in the configurator, not in
historical data; no job titles are converted to sex. Disabled fields
are ignored. Missing optional fields alone do not force returning participants
to repeat details; existing profile values and gameplay progress are preserved.
These fields are available only in authenticated administrative responses/exports,
not rankings, assignment responses or Kivly customer writes.
`consent: true` is the general STAND consent. For enabled STACK club registration,
the participant must additionally agree to the displayed club legal details;
only then send their exact `loyaltyConsentVersion`. Missing/stale club consent
returns HTTP 400 `KivlyConsentRequired` before email or customer creation.
Omit the version for all other games or disabled club registration.

Success:

```json
{
  "ok": true,
  "challengeId": "opaque-challenge-id",
  "emailMasked": "p***@club.test",
  "expiresAt": "2026-10-26T13:10:00Z",
  "resendAvailableAt": "2026-10-26T13:01:00Z"
}
```

The form values and club version are captured server-side. This request only
sends email; it never creates a customer.

### Confirm and register

`POST /v1/public/join`:

```json
{"gameId":"ABC123","challengeId":"opaque-challenge-id","code":"123456"}
```

Do not resend editable form values. Confirmation verifies the challenge before
any Kivly creation and passes a server-only signed receipt to assignment.
Changed legal details invalidate an old challenge; request another one with fresh
consent. Invalid/expired codes, missing consent and failed Kivly membership do
not issue a player session.

The successful response remains the existing PlayerResponse:
`{ok:true,gameId,gameType,playerToken,assignment,prizes}`. An initial STACK
assignment has no started attempt (`assignment.attempt: null`). Persist the
returned player token, not email/code/credentials. Repeating a valid confirmation
recovers the same player without consuming another slot or renaming them.
Phone is passed to Kivly only on new customer creation; an existing
customer is reused without modifying its name, email, phone or other data.
The private membership stores its valid Kivly phone when returned, never a
substitute from the form. Missing Kivly phone is logged by safe code only;
registration remains possible but email delivery reports `KivlyPhoneRequired`.

STACK session/access recovery and gameplay check membership against the current
location/consent version. HTTP 403 `KivlyMembershipRequired` means discard the
saved session and restart registration. These checks never contact Kivly for
non-STACK games. A failed organizer connection-status read does not affect
unrelated game-rule saves.

## Durable creation and failure handling

The dedicated `stand-{env}-kivly-registration-table` uses a private HMAC identity
scoped to organizer, authorized location and normalized email. It is retained
with point-in-time recovery and deliberately has **no TTL**.

1. Read the saved identity, including any unresolved creation intent.
2. Resolve normalized email and canonical phone with scoped filtered lookups.
   Confirmed bindings can be revalidated by customer ID. Filtered results may
   reveal a match, but their total may be business-wide and cannot establish
   absence. Search results are bounded and paginated; incomplete results fail
   closed. Distinct email/phone identities conflict; phone-only matches with a
   different or blank email require organizer review. Existing customer data is
   never overwritten.
3. If there is no clear match, recheck both contacts under the durable creation
   lock, then conditionally persist `creating` plus a random `externalId` before
   one customer POST. Normal creation does not require full-directory enumeration.
4. Validate the scoped POST response as active with a valid ID and both submitted
   contacts. A different returned `external_id` is treated as an existing profile
   only when both contacts match; read that ID back before confirmation. Contact
   mismatches and separate email/phone profiles fail closed without membership.
5. On an uncertain POST, reconcile only by a complete directory scan for the
   exact persisted `external_id`; contact matches alone cannot establish that the
   uncertain request succeeded. Never repeat the POST automatically. Persist
   confirmation before granting membership, and recheck the account connection.

Deleting a STAND player removes that event's participant (including its stored
membership) and verified-email mapping. The durable Kivly participation claim
is not removed: deleting a participant must not grant an extra attempt for the
same customer. A claim pointing to a removed participant requires explicit
review instead of creating a replacement. It never deletes Kivly customers, rewards or other events'
participants. Shared registration records remain to protect unresolved writes.
On registration, an active customer is reused without modification. A missing
or unreadable previously confirmed customer is not by itself proof of safe
absence and does not reset a confirmed or uncertain creation intent; investigate
the durable identity before any explicit recovery. Concurrent joins cannot issue
a second POST; an uncertain creation intent is never reset by deleting a participant.

An uncertain POST result leaves its intent permanently recorded. Retrying may
confirm an existing customer only if its `external_id` exactly matches that
intent. It must never automatically repeat POST. Operators must investigate
`KivlyReconciliationRequired` using the durable intent and external business
record; do not delete the intent or blindly retry customer creation.
This prioritizes avoiding duplicate external records over automatic recovery.
There is no distributed transaction between Kivly and DynamoDB: a club customer
may exist even if subsequent STAND player persistence fails or capacity changes.
Known-full games are rejected before external creation.

Errors use `{"ok":false,"error":"SafeCode"}`; a propagated assignment failure may
also include `reason` and `status`. HTTP 409 includes busy/changed connection,
uncertain creation, or invalid customer; HTTP 429 includes rate limiting; HTTP
503 indicates unavailable/unverified configuration or upstream access. A safe
numeric `retryAfter` may be included. Do not automatically replay writes on
network failures. Existing email rate limits, expiry and attempt caps still apply.

## STACK prize rules, delivery and Wallet

The owner-only `GET /v1/game/kivly/rewards?gameId=...` lists the connected
location's active rewards. `POST /v1/game/kivly/rewards` creates a Kivly reward
for an owned STACK game through the organizer's saved connection; the browser
never supplies credentials or a location:

```json
{
  "gameId": "ABC123",
  "title": "Coffee",
  "description": "One coffee",
  "rewardType": "free_item",
  "value": 1,
  "pointsRequired": 100
}
```

The required fields follow Kivly's bundled `RewardCreateRequest`. Playstand
currently exposes `discount_percentage`, `discount_fixed` and `free_item`;
`value` remains a generic number because the contract does not define its unit.
The create API still accepts optional `image` (HTTPS URL), `termsAndConditions`,
`validFrom`, `validUntil`, `maxRedemptions` and `maxRedemptionsPerUser`.
The operator UI uses local PNG uploads instead of a URL field. These images
belong to the game's prize inventory and do not mutate Kivly reward artwork.
`pointType` is omitted so Kivly applies its documented `POINT` default. A
successful upstream HTTP 201 is validated and returned as
`{"ok":true,"reward":{"id":"...","name":"..."}}` with HTTP 201.

The upstream create operation is not assumed idempotent. Playstand never
automatically retries it. A timeout, 5xx or malformed success response returns
`KivlyRewardCreationUncertain`; refresh the catalog and inspect a matching
reward before explicitly trying again. `KIVLY_EXTERNAL_WRITES_ENABLED=false`
blocks creation and returns `KivlyWritesDisabled` while leaving catalog reads
available.

The other owner endpoint is
`/v1/game/stack/prizes`: GET takes `gameId` in the query; PUT accepts
`{gameId, program}`; POST accepts `{gameId, excludePlayerIds: []}` as a
compatibility entry into the common asynchronous deactivation flow. Nonempty
exclusions are rejected: started attempts must finish. All reject other
owners and non-STACK games.

GET and successful PUT return normalized `program` with `version: 3`,
`storefrontUrl`, `deliveryChannel`, `catalog` and `rules`. The retained program URL is a
read-compatible effective value; saving a game does not update the account.
Catalog entries have a local `id`, `source` (`stand` or `kivly`), `name` and
`stockTotal` (Y, 1-1,000); both sources accept an optional verified PNG `imageKey`,
while Kivly also binds a real `rewardId` and the connected `locationId`. Rules
contain a stable `id`, `condition`, `groups: {allocations: {prizeId, quantity}[]}[]`
and, for ranking conditions, `topX` (1-100). Version 3 has no `mode` or flat
`allocations`. Limits are 32 catalog entries, eight rules, eight groups per rule,
eight unique prize allocations per group and quantities 1-10. The same prize can
appear in different groups. At most one group (80 units maximum) is reserved in
one rule transaction, unchanged from the previous AND allocation bound.
Both old input formats remain accepted: version 1 becomes one group with X=1 and
Y=1,000; version-2 `all` becomes one group and `random_one` becomes singleton
groups, preserving quantities. Normalization preserves catalog/rule IDs and
compares normalized old/new rules before identity checks, so a format-only save
neither changes identity nor causes previously earned prizes to be awarded again.

```json
{
  "version": 3,
  "storefrontUrl": "",
  "catalog": [{"id":"pizza","source":"stand","name":"Pizza","stockTotal":20}],
  "rules": [{
    "id":"completion","condition":"completed",
    "groups":[{"allocations":[{"prizeId":"pizza","quantity":2}]}]
  }]
}
```

| Condition | Award decision |
| --- | --- |
| `completed` | A valid result is saved, including zero points |
| `top_finish` | Rank when that participant finishes; later scores never revoke the award |
| `top_final` | Final ranking after definitive closure |
| `raffle` | Selected raffle winners |

STACK games with a `top_final` rule can schedule a game-wide automatic close
in `PUT /v1/game/stack/prizes` (`action: "rules"`). Set `autoClose` to
`{"hours": 1, "minutes": 30}` to schedule the close when the save succeeds, or
`null` to cancel. Omitting it preserves the schedule unless the last `top_final`
rule is removed. Saving the same duration keeps the existing deadline. `GET`
and successful saves return `autoClose` with the duration and `closesAt` (Unix
seconds), or `null`. Public game metadata exposes the deadline as
`stackAutoCloseAt` while scheduled. At that deadline, no new attempts can start.
Already-started attempts have up to 120 seconds from the deadline to submit
their scores. The server then excludes unfinished attempts and finalizes the
ranking; publication can follow after the background worker runs. Closing
manually before the deadline cancels the schedule, and reopening does not
restore it.

OR chooses uniformly among groups with some rank-eligible remaining stock,
without weighting by the number of prizes or remaining stock. A single eligible
group needs no random draw; entirely unavailable groups are excluded.
AND grants every eligible allocation inside the selected group, partially:
`min(quantity, remaining stock)` for each prize. No eligible stock means no award.
Y is one shared event budget per catalog item, consumed
across all rules; it is a STAND delivery budget for Kivly rewards, not a claim
about Kivly's own inventory. Stock reservations and per-rule allocation records
are atomic and idempotent. Attempts snapshot the program at start; finishing
atomically saves the result and a durable grant job, which then allocates units.
Changing a rule requires a new rule ID; existing awards keep their original
prize snapshot.
Saving rule edits that remove a prize's last reference releases its unassigned
event reservation atomically with the rules. Its catalog entry and stock retain
only consumed units, including consumption preserved by inventory movements
after award rows have been deleted. Other rules still referencing the prize keep
its reservation. This applies equally to STAND and Kivly, without modifying
Kivly's external stock, assignments, existing awards or movement history.
Each rules save also reconciles catalog entries left without any condition by
older edits. Catalog-only edits do not release reservations.

Event reservations are now the only live inventory source, for STAND and Kivly.
`GET /v1/prizes/inventory` returns `mode: "reservations"`; each prize includes an
authoritative reservation summary and event usage derived from durable movements.
An event without a numeric reservation cannot borrow another event's stock or a
legacy manual balance. `activate`, `initialize`, `replenish` and `adjust` actions
return HTTP 410 `InventoryActionRetired`. Historical import, movement browsing,
deletion protections and already-issued QR redemption remain supported.
Public reads resolve persisted awards only; explicit historical import retains
compatibility with pre-outbox player flags without recreating claims on reads.

`scripts/migrate_prize_reservations.py` is dev-account/region/table guarded and
read-only by default. Supply `--target-game`, `--target-prize` and `--target-total`
to inspect a plan; `--apply` imports unmarked historical awards, conditionally
updates the selected total (including awards already assigned), archives manual
balance values and atomically archives/removes old control/request records.
Before applying, create DynamoDB backups and resolve every preflight blocker.
Assignments, redemption states, prize snapshots and movement history are retained;
orphan STAND awards get archive-only identities, not recreated catalog entries.
The operation performs no Kivly requests and is idempotent on a second run.

For an explicitly approved destructive dev cleanup,
`scripts/align_dev_prize_reservations.py` keeps only prizes referenced by the
current conditions of existing events. It preserves those configured totals and
their awards, removes unused STAND definitions and event catalog entries, deletes
orphan/unreferenced awards and movements, prunes historical job/ledger references
and recomputes retained balance counters. This intentionally erases local history
of removed prizes, including uncertain Kivly deliveries, without revoking any
external Kivly rewards. It defaults to dry-run; obtain explicit approval of that
data loss and fresh backups of the four affected dev tables before `--apply`.
Writes check event and row snapshots; interrupted runs must be inspected with a
new dry-run before retrying. No deployment or external Kivly mutation is involved.

Unit allocation accepts integral DynamoDB `Decimal` quantities as well as Python
integers, and rejects fractional, non-finite or out-of-range quantities before
creating awards. This also applies to previously queued version-2 grant jobs;
they keep their saved program and idempotent award identities.

Closing blocks new starts but accepts valid finishes for active attempts, even
if the game is paused. A scheduled worker finalizes automatically once no
attempts remain. Owner APIs no longer exclude pending attempts. Previously
excluded attempts remain excluded. Player deletion is blocked while closing
or inactive, and awarded players retain their history after reactivation.
The existing unified close POST also works before any program has been saved,
initializing a normalized legacy program in the same transaction that begins
closing. `isActive` becomes false immediately; valid finishes for admitted
attempts are explicitly allowed. `stackPrizeState: "closed"` freezes that
cycle's ranking, while `lifecycleState` remains `closing` until award jobs
finish. Assignment/delivery remains asynchronous and recoverable afterwards.
Generic `PUT /v1/game {gameId, isActive:false}` now uses this same closure
for every game. Reactivation during calculation returns `409 GameClosing`;
afterwards it preserves consumed attempts, scores, stock and prior awards.
Later closures may reward new winners, never re-award the same prize to
the same participant. Raffles are still manual. Deletion archives inactive
events and keeps queued deliveries, metadata and prize claims.
Owner game reads and public result/collection reads remain available after
STACK closure and archival; new registrations/starts do not.

The retained prize table stores unit awards, allocation records and a durable
outbox. After the finish transaction commits, the score handler immediately
hands its grant job to the delivery Lambda via async invoke (`InvocationType=Event`;
no SQS, so there is no idle polling cost). Committed Kivly unit awards are likewise
handed over immediately after allocation, without waiting for the scheduler.
Invoke failures are logged and leave the durable outbox pending; a one-minute
schedule re-invokes due work (Lambda retries are disabled to avoid duplicates).
Producers need `STACK_PRIZES_FUNCTION` and `lambda:InvokeFunction` permission. Duplicate
invocations remain
safe through allocation ledgers and conditional delivery transitions; grant jobs
process winners in chunks. Owner views show remaining stock, allocation
outcomes and safe Kivly failure stage/HTTP status.
Kivly awards move from `queued` to `sending` before `earn`, then to
`confirmed` when the earn endpoint returns its explicit `success: true`
acknowledgement. The customer-redemptions endpoint is not a reliable receipt
for this operation: Kivly can acknowledge an earned Wallet reward while that
list remains empty, so absence of a new redemption does not negate success.
Safe failures before `earn` remain queued with delayed retry and owner-visible
`lastError`, stage and HTTP status. A rejected, malformed or interrupted earn
becomes `reconciliation_required`, never an automatic second earn. Missing
participant club binding becomes `connection_required`. Historical
`reconciliation_required` awards from before acknowledgement-based
confirmation stay unchanged and require explicit reconciliation; do not replay
their earn requests.

Public player responses add `stackPrizes`: individual awards, lifecycle state,
whether final awards are pending, and a `walletUrl` when verified membership
matches the current connection. STAND tokens bind game, player and award;
atomic redemption consumes only that unit. Kivly awards never get a STAND redemption token.
The validator can supply its game ID to reject a QR from a different game.

Configure shared `clubSettings.storefrontUrl` as only the HTTPS business origin, for example
`https://business.kivly.store`, without customer identifiers, path or query.
The server builds the official `/add-to-wallet` link from verified membership;
Kivly offers Apple/Google choices there. No undocumented Apple pass URL is
constructed. Missing card access is shown explicitly when a club card is
expected. Installing or refreshing a pass remains Kivly/provider behavior.

### Exclusive wallet or email delivery

The organizer selects `program.deliveryChannel: "wallet" | "email"` per STACK
game. Omitted values default to wallet; `"both"` and unknown values are rejected.
The program is snapshotted at attempt start. Changes only affect new attempts,
including the delivery channel used later for final-ranking and raffle awards;
existing awards are not resent. Legacy unmanaged attempts keep wallet.
STAND prizes retain their existing unit QRs in either mode.

Email requires `StackRewardEmailEnabled=true` and an enabled account Kivly
connection. The parameter defaults to false until SES and an authorized
real-world QR acceptance test are complete. Owner prize GET returns
`emailAvailable`; the UI disables email selection when false.

After explicit successful Kivly `earn`, the durable award remains `confirmed`
and the outbox sends a separate bilingual transactional email through SES.
The email includes the participant name, prize name, available prize image,
instructions and a locally generated inline PNG QR. Its payload is exactly
the phone in Kivly's `CustomerResponse.phone`, following the operator's supplied
QR specification; it is not a per-award token or proof of identity.
The worker re-reads the customer by verified email, checks the same customer ID,
active state and location, and never uses the STAND form phone as a fallback.
No additional Kivly calls are used by email delivery.

Kivly staff identify the customer with that QR and handle available rewards and
redemption in Kivly. The email is not a live balance or proof that a prize
remains unredeemed. A copy of the QR can identify the same person: staff must
follow their usual identity procedure. No SMS verification is added.

Public and owner awards expose `deliveryChannel`, `emailState` and a safe
`emailError`. States are `pending`, `sending`, `accepted`, `failed` and
`reconciliation_required`, independently of the Kivly assignment state.
`accepted` means SES accepted the message, not inbox delivery.
Email-mode player responses have no wallet link or wallet expectation; results
remain visible without opening/installing a wallet. No phone or QR payload is
returned publicly.

Throttled sends and failed pre-send Kivly reads retry at most three times.
An interrupted send, network failure or SES 5xx requires reconciliation, never
automatic resending. The organizer can POST
`{"gameId":"ABC123","action":"retry_email","awardId":"award_..."}`
to `/v1/game/stack/prizes` for a `confirmed` email award with `emailState: failed`,
even after closure. Fix a missing phone in Kivly first. This resets only the
notification and never calls `earn` again. Accepted or uncertain sends cannot
use that retry action; investigate provider evidence before any manual recovery.

Public game metadata and the owner `GET /v1/game` response (by game ID or name)
expose the same top-level `stackPrizeRules` promotional list:
`{condition, topX?, names: string[], prizes: {id, name, imageUrl: string|null}[]}[]`.
Each rule flattens all groups, deduplicating by prize ID; `names` is retained for
old clients. Zero-limit disabled prizes stay excluded; remaining stock does not
hide configured promotions. Uploaded image URLs are fresh one-hour signed URLs for
committed PNG keys belonging to that owner and game, never client-supplied URLs.
For Kivly, an explicit `imageKey` overrides external artwork; null explicitly
clears the image. Omitting it retains the existing external-image behavior.
The documented upstream reward `image` string is optionally mapped to `imageUrl`
only when it is a safe HTTPS URL. Missing/unsafe images remain absent/null; no
additional Kivly operation or invented image field is used.
The owner response also exposes top-level `stackPrizeProgram` in normalized
version 3 with the shared effective storefront and resolved catalog images, and
`stackPrizeState`. No additional widget API request is necessary.

### Migration and legacy participants

Opening the editor adapts the old ranking/raffle catalog and completion reward;
saving enables the new program. Migration is blocked while legacy attempts are
active. Already finished legacy participants retain their existing claims;
final jobs do not retroactively award them. Legacy prize stickers are not used
as promotions for a new program.

The previous `/v1/game/kivly` selection and
`POST /v1/public/kivly/reward` remain for legacy data. The latter returns `none`
for managed attempts: viewing/reloading a result must never trigger another
Kivly earn. New awards are delivered without a browser request.

## Validation, deployment and live smoke

Automated tests use stateful DynamoDB fakes, fake SES/Lambda invocation and mocked
Kivly HTTP transport. They cover verified registration, consent binding, required
STACK phone and optional phone elsewhere, existing-customer reuse, concurrent claims, uncertain POST recovery,
connection changes, and non-STACK isolation. They do **not** prove current live
Kivly response schemas, business permissions, customer creation or card delivery.
No live write or credential-based probe is part of packaging.

Deploy backend/template and compatible frontend together to **dev only** after
approval. Existing SES identity/sender and a private `PlayerTokenSecret` of at
least 32 characters are required. The template supplies the retained registration
table and narrowly scoped secret/table permissions; no new committed credential
or production Python dependency is needed. The test requirements include boto3
for offline validation of DynamoDB transaction serialization.

Safe initial dev checks: authenticated disconnected GET; load existing RULET4,
T1MER and EMPAREJA2 games and ensure no club prompt; confirm game rules and
native player deletion still work. Connecting/GET status uses external read-only
token/context/customer requests with organizer-provided credentials.
An actual STACK registration writes a Kivly customer and must be a separately
authorized test in a designated business with an approved test email, verified
email access and agreed retention/cleanup. Do not perform it implicitly as a
deployment smoke test. Reward/Wallet delivery has not been live-verified and
requires its own approved test before being relied on: install the official
card, leave the game, trigger final-ranking/raffle awards, confirm one Kivly
assignment per unit and check both installed wallet types. Also exercise two
STAND QRs for the same prize, repeat scans, closing with an active attempt,
reactivation without restored attempts, a second closure and archival with
pending delivery/collection.
