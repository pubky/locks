# Lock Server Runtime

## Scope

This document describes current process/runtime behavior for local development and operator review.

`locks-server` is the process/runtime composition root. It owns HTTP routing, config loading, observability, AppState composition, PKARR publication, and worker startup. `locks-service` owns application use cases and ports, not process assembly.

## Startup

```bash
locks-server [--config <path>]
```

Without `--config`, the server resolves:

```text
~/.pubky-lock/config.toml
```

If default config is missing, startup initializes service home, writes generated config, and creates local Lock Server signing material. Custom config paths must already exist.

The filesystem identity provider validates that `credentials.lock_server_public_key` matches the public key derived from `credentials.lock_server_secret_key`.

## Config files

Current config example:

- `locks-server/config/example.dev.postgres.toml` — runnable development Postgres operation with worker, grant-connect, Pubky testnet, and dev route gates.

No runnable in-memory binary config exists. In-memory runtime is test support only.

## Logging

```toml
[logging]
level = "info"
```

`logging.level` accepts `tracing_subscriber::EnvFilter` syntax. `RUST_LOG` still wins at process startup when set.

## Pubky network

```toml
[pubky]
network = "testnet"
# Optional overrides; omit to preserve Pubky/Pkarr defaults.
pkarr_relays = ["http://127.0.0.1:15411"]
auth_relay = "http://127.0.0.1:15412/inbox/"
```

Supported values:

- `testnet`: generated/default local development network.
- `mainnet`: public Pubky network for production/staging deployments.

`pubky.pkarr_relays` is an optional non-empty array of HTTP(S) relay URL strings shared by Pubky authentication/storage clients and Lock Server PKARR publication. Relay URLs must not contain credentials, query strings, or fragments. On `mainnet`, omitting it keeps Pkarr's current default relays:

```text
https://pkarr.pubky.app
https://pkarr.pubky.org
```

On `testnet`, omitting it preserves the Pubky SDK's local testnet relay (`http://127.0.0.1:15411`).

`resolution = "relay-only"` still disables Mainline DHT while retaining either configured relays or these defaults. The same relay list is used to publish and republish the Lock Server's own PKARR record.

`pubky.auth_relay` is an optional Pubky AUTH relay inbox URL, separate from the PKARR relays. Creator grant-connect and reader folded-auth URLs carry it, and the approving signer posts its response there, so it must be reachable from the signer. It must use `https`, without credentials, query strings, or fragments; `http` is accepted only on `localhost`, `127.0.0.1` or `[::1]` and only when `runtime.environment = "development"`. Omitting it keeps the network default: the Pubky SDK default relay on `mainnet` and `http://127.0.0.1:15412/inbox/` on `testnet`.

## Runtime environment and route gates

```toml
[runtime]
environment = "development"
```

Supported values:

| Environment | Dev completion route | Raw JSON connect-flow routes | Hosted connect/session routes | Creator publishing | `dev-static` verifier |
| --- | --- | --- | --- | --- | --- |
| `development` | mounted | mounted when `[creator_authority_acquisition].enabled = true` | mounted when `[creator_authority_acquisition].enabled = true` | authenticated, Pubky homeserver-backed | registered |
| `staging` | not mounted | not mounted | mounted when `[creator_authority_acquisition].enabled = true` | authenticated, Pubky homeserver-backed | not registered |
| `production` | not mounted | not mounted | mounted when `[creator_authority_acquisition].enabled = true` | authenticated, Pubky homeserver-backed | not registered |

`staging` behaves like `production`; it is a separate operator label.

Removed config keys fail during config parsing:

```toml
[runtime]
mode = "dev"
expose_dev_completion_route = true
expose_creator_connect_routes = false

[creator_repositories]
backend = "local-memory"
```

Creator repositories are not operator-selectable. Server runtime always uses Pubky homeserver-backed creator repositories. There is no `[creator_repositories]` config.

## Creator Authority Acquisition

```toml
[creator_authority_acquisition]
enabled = true
method = "grant-connect"
frontend_session_ttl_seconds = 86400
frontend_session_code_ttl_seconds = 120

[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = ["https://pubky.app"]
```

`grant-connect` is the production mode. It emits one `signin_grant` authorization URL and never starts or falls back to cookie auth. `client_id` is the Lock Server's deployment hostname without scheme, port, path, query, or fragment. `grant_connect.allowed_return_origins` must contain at least one origin. Concrete entries must be unique canonical HTTPS origins; explicit default ports, credentials, paths, query strings, fragments, and HTTP origins are rejected. Development and staging may instead use the sole entry `["*"]` for HTTP/HTTPS test return targets and canonical HTTPS browser Origins on folded-auth `/proof-bundles` and `/proof-bundles/auth-status` requests. Folded-auth CORS reflects the concrete accepted Origin and never emits literal `*`. Production rejects wildcard, and wildcard cannot be mixed with concrete origins. There is no fallback to top-level origins.

When enabled, the Lock Server derives a distinct PoP key for each pending flow from the Lock Server signing seed, starts grant auth, validates exact issuer/session identity, `client_id`, PoP key, exact requested capability set, and expiry, then stores only encrypted delegated restore state. PoP private keys, grant bearers, authorization URLs, and frontend session tokens are not stored in creator authority. The short-lived callback code and Locks-local frontend session protocol remain unchanged.

`grant-connect` is the only acquisition method and the default when `method` is omitted. The former `legacy-connect` (cookie session) mode was removed: `method = "legacy-connect"` and a `[creator_authority_acquisition.legacy_connect]` table are rejected during config loading, as are other removed or unknown methods such as `legacy-self-relay`. Creator authority rows or pending connect flows written by older versions in legacy mode (`auth_kind = "legacy_cookie"`) still load but are never authorized; those creators reconnect with a grant. No migration rewrites them. With `enabled = false` the `grant_connect` table may be omitted; creator authority is then unavailable.

Grant PoP keys depend on both the configured Lock Server signing seed and a fixed derivation context. Rotating that seed or changing the context makes stored grants unrestorable; reconnect creators before such a rotation. Restore exchanges delegated state with the homeserver stored at approval time; a creator who moves homeserver must reconnect. The delegated callback signs only a syntactically closed Pubky PoP JWS input (`EdDSA`, `pubky-pop`, exact `aud`/`gid`/`iat`/`nonce` claims); grant ID and homeserver audience validation remain inside the pinned SDK credential exchange because its callback does not expose expected context separately. Grant composition currently uses pinned Pubky SDK delegated-flow APIs that are `#[doc(hidden)]`; upgrading `pubky` requires explicit compatibility and signing-boundary review or an upstream public server-held delegated signer API.

The pinned Pubky SDK reports cached grant-bearer refresh transport/5xx failures through the same public error variants as ordinary homeserver storage transport/5xx failures. Upstream issue pubky/pubky#698 remains open, so in `grant-connect` mode Locks temporarily maps both classes to coarse `503 creator_authority_unavailable` and invalidates only the cache generation used by that operation. Grant-backed reads then reacquire creator storage and replay the same read once; this can add one read retry for an ordinary storage transport/5xx failure. Writes and deletes are never replayed because their side effects may already have occurred. Logs expose only operation stage and closed error class, never upstream bodies, paths, grants, or bearers.

## PKARR and browser SDK reachability

The Lock Server public key is also the PKARR service pointer clients resolve to reach the Lock Server. Locks publishes and republishes that record from configured signing material.

```toml
[pkdns]
public_ip = "203.0.113.10"
public_pubky_tls_port = 6287
public_icann_http_port = 80
icann_domain = "locks.example"
key_republisher_interval_seconds = 3600
```

`public_pubky_tls_port` and `public_icann_http_port` advertise externally reachable ports. `icann_domain` is browser/ICANN fallback target. Local testnet operators should set `pubky.pkarr_relays = ["http://127.0.0.1:15411"]`.

PKARR publishing starts when environment is `staging`/`production` or creator-authority acquisition is enabled, and republishes every `key_republisher_interval_seconds` seconds. Initial publication begins only after the HTTP listener binds successfully; it is cancellation-aware and bounded by `deletion_worker.shutdown_timeout_seconds`, the existing lifecycle deadline.

`credentials.lock_server_secret_key` must contain:

```text
keypair-seed:<base64url-no-pad-32-byte-seed>
```

The derived public key must equal `credentials.lock_server_public_key`; startup fails on mismatch.

## Paykit integration

`paykit-payment` support is enabled only when the optional `[paykit]` section is present:

```toml
[paykit]
server_url = "http://127.0.0.1:3001"
minimum_confirmations = 0
```

`server_url` must be a canonical exact HTTP(S) origin without credentials, path, query, fragment, or trailing slash. Provider-v2 graceful deletion requires Paykit Server `v0.1.1-rc3` or newer because it uses signed drain create/lookup/cleanup plus v2 invoice replay/status. Locks persists normalized authority from this existing URL with deletion state; changing origin during restart fails closed before provider status, absence, or cleanup. No separate deletion-provider config exists. Endpoint paths are appended only after this configuration boundary. For a new `{ creator, bundle_id }` payment lifecycle identity, `POST /proof-bundles` durably persists the pending verification task and immutable invoice-admission intent before any Reader homeserver or Paykit I/O, then returns that pending lifecycle. The intent contains `payment_in` copied from the validated canonical `paykit-payment` criterion. Task insertion and deletion start serialize on the same per-lock database fence: a committed task is included in the deletion snapshot, while a committed deletion cutoff rejects a genuinely new task. Exact persisted replay returns the same lifecycle. A claimed invoice-admission worker calls Paykit `POST /invoices` with persisted `bundle_id`, `lock_resource`, `reader`, and `payment_in`, plus the stable task UUID in `X-Request-ID`; Paykit independently reads the canonical lock and rejects a `payment_in` mismatch before side effects. Browser clients poll the existing task and never resubmit to drive admission. A deletion job cannot start Paykit draining while a snapshotted admission remains `invoice_pending`. Browser connection-state lookup calls Locks `POST /paykit-connection-state-lookups`; Locks derives the accepted task binding and calls Paykit `POST /connections/status`. Verification workers call `POST /payment-requests/status` only after invoice admission is ready. Every Paykit request body is canonical JSON. `X-Paykit-Signature` signs `b"paykit-http-signature-v1\0" + uppercase_method + b"\0" + exact_query_free_path + b"\0" + exact_raw_body` with the existing Lock Server keypair; body-only signatures are not supported. Therefore `credentials.lock_server_secret_key` must use the `keypair-seed:<base64url-no-pad-32-byte-seed>` format when `[paykit]` is configured.

An operator can route specific creators to their own Paykit Server:

```toml
[paykit.creator_server_urls]
"pubky<creator>" = "https://paykit.creator.example"
```

Each key must be a canonical creator pubky and each value must follow the `server_url` origin rules. Locks selects the Paykit Server from the creator of the lock or task for every call above: invoice admission, payment and connection status, setup status, v2 invoices and status, and payment drains. Creators without an entry use `server_url`. Only this runtime config sets these origins; Locks never takes a Paykit Server URL from creator data. Every request is signed with the same Lock Server keypair, so each configured Paykit Server must list this Lock Server's public key as trusted. A Paykit Server lets every key in its `signed_services.trusted_public_keys` call every signed route for every creator it serves; it cannot limit a key to some creators. A mapped Paykit Server therefore trusts this Lock Server for all of its creators, not only the mapped one, so map a Paykit Server only when every creator on it accepts this Lock Server's operator. Paykit responses are unsigned and trusted exactly as responses from `server_url` are. For correctness within Locks, an entry affects only that creator's locks. For availability it does not: every configured Paykit Server shares this Lock Server's workers and its connection-state lookup capacity. A slow or unreachable mapped server holds a worker for up to the 5-second connect or 20-second request timeout on each call, which delays other creators' tasks queued behind it, and its lookups occupy the process-wide `max_in_flight` connection-status slots (16 by default), so while they are full every creator's lookup receives `429`. Map only Paykit Servers the operator trusts to stay available. A deletion with provider-v2 obligations persists the normalized authority of the creator's Paykit Server, so changing that creator's entry while it is in progress fails closed, as for `server_url`. Paykit v1 drains persist no authority, so after a change their drain, status and cleanup calls go to the newly configured server. Change an entry only when that creator has no pending payment lifecycle and no deletion in progress, because status lookups for existing invoices also go to the newly configured server.

Public connection-state lookups have independent process-local admission control. Defaults are 60 requests per 60-second window for each `(client IP, creator, bundle_id)`, a process-wide token bucket of 50 requests per second with burst 50, 16 concurrent outbound Paykit status requests, and at most 10,000 retained windows across the process:

```toml
[rate_limits.paykit_connection_state_lookup]
max_requests = 60
window_seconds = 60
max_in_flight = 16
max_entries = 10000
global_requests_per_second = 50
global_burst = 50
```

Fixed-window rejection includes its remaining window in `Retry-After`; token-bucket and concurrency rejection use one second. When `max_entries` is full, new keys are rejected until expired windows are evicted. Any bound returns `429 rate_limited` before another request reaches Paykit. Defaults reserve half of Paykit Server `v0.1.0-rc3`'s default signed-request rate for invoice creation, payment-status checks, and other callers. Operators using non-default Paykit limits or multiple Locks processes must keep aggregate Locks limits below Paykit's signed-request budget.

Paykit HTTP connections have a 5-second connect timeout and every request has a 20-second whole-request timeout. Redirects are never followed for any signed Paykit request: `paykit.server_url` must name the final origin, and every `3xx` is handled as a non-success response. Invoice transport failures, invalid/ambiguous success responses, typed Reader setup or registry failures, `429`, and every `5xx` response remain durable and retryable with full jitter from a 2-second cap through a 60-second cap. Safe numeric `Retry-After` hints are clamped to 60 seconds. Retries never extend the DB-owned 10-minute admission deadline; deadline expiry fails the task without entitlement. Pending lifecycle responses expose that persisted deadline, while only the worker may persist failure; DB time owns enforcement, so browser/host clock skew makes local countdowns approximate. During Reader wallet setup or malformed/oversized registry retry, task polling projects the viewer-safe `Reader wallet setup needed` message and keeps it sticky across other transient retries; clients keep polling the same task. Connection-state timeouts fail only that read with `paykit_connection_state_timeout`; payment-status timeouts remain pending/retryable. When `[paykit]` and the in-process worker are both enabled, `worker.claim_timeout_seconds` must be greater than 20 so a Paykit request cannot outlive the worker claim lease. External worker deployments must preserve the same timeout/lease relationship operationally.

Every claimed verification task receives a fresh opaque claim token. Every transition requires the exact token, worker ID, and an unexpired lease. The task must also still be in the state that it was claimed in: `in_progress`, `publishing_entitlement`, or its final status if a worker checks its payment again. So a stale process cannot write after the same worker ID reclaims the task. Pubky entitlement publication cannot be atomic with the Postgres transition: a stale worker may publish a valid entitlement but cannot persist terminal task state. After any publication error, Locks reads the entitlement back; the current owner recovers only when the stored entitlement is exactly equal to the persisted publication payload, including `verified_at`. A missing or mismatched entitlement preserves the failure. The Pubky adapter remains check-then-put, so claim fencing does not make concurrent homeserver writes atomic; it only fences Postgres task state.

`minimum_confirmations` applies only to Bitcoin: zero permits mempool detection, and a positive threshold requires that many Bitcoin confirmations. USDT requires a successful, verified Arbitrum payment included in at least one block; it does not wait for finality. For either rail, `amount_matched` and `paid_on_time` must both be true on that observation. Partial payments on different rails never combine. Missing/reorged evidence, an underpayment, or a late payment cannot grant access. Locks uses the Paykit server's verified per-rail facts, never payer-submitted amounts or transaction hashes. Request rejection, cancellation, proposal expiry, or accepted-payment deadline expiry terminalizes the current task as `expired` with a typed reason and no entitlement, even when factual payment evidence is confirmed. Locks does not derive expiry from local time. A task that ended by proposal expiry or payment-deadline expiry can still complete if a payment made in time becomes known later; see [Worker](#worker). Transport failures, timeouts, response-body read failures, and every non-`200` response remain no-entitlement and pending/retryable; a typed `409 Conflict` remains operator-visible. A `200` response with malformed JSON, missing or unknown fields, unknown states, an oversized body, or invalid or misordered timestamps fails closed as `failed` with no entitlement. Both `failed` and `expired` require a fresh Bundle ID for another attempt.

Omitting `[paykit]` prevents creation of new payment lifecycle identities, invoice-admission worker startup, and connection-state lookup. In that state, non-payment verifier flows continue to run, every exact persisted `paykit-payment` replay still returns its existing lifecycle without calling Paykit, changed replay still conflicts, and a genuinely new `paykit-payment` submission returns `422 paykit_not_configured`. Staging deployments should omit `[paykit]` until a Paykit Server is deployed and reachable for that environment.

Mixed Graph+payment v2 also requires `[paykit]`. Mixed tasks use one worker/CAS/publication lifecycle. When Nexus is not configured, the mixed worker continues payment evaluation and records Graph dependency unavailability; payment satisfaction can still complete, while Graph-only acceleration cannot bypass unavailable payment evidence. See [`MIXED_GRAPH_PAYMENT_V2.md`](MIXED_GRAPH_PAYMENT_V2.md).

## Client address behind reverse proxies

Per-client rate limits for `POST /proof-bundles` and `POST /paykit-connection-state-lookups` are keyed by client IP. By default the client IP is the TCP peer address. Behind a reverse proxy or load balancer, the TCP peer is the proxy, so every client shares one key.

```toml
[rate_limits]
trusted_proxy_hops = 0

[rate_limits.verification_submission]
enabled = true
max_requests = 60
window_seconds = 60
```

A `[rate_limits]` table still requires `[rate_limits.verification_submission]`.

| `trusted_proxy_hops` | Client IP |
| --- | --- |
| `0` (default) | TCP peer address. `X-Forwarded-For` is ignored. |
| `1`–`8` | The `n`th `X-Forwarded-For` entry counted from the right, across all header lines in order. Entries further left are never used. |

Set `trusted_proxy_hops` to the number of proxies in front of the Lock Server that each append one `X-Forwarded-For` entry. One load balancer is `1`; a CDN in front of a load balancer is `2`. Proxies must append to an incoming `X-Forwarded-For` rather than pass it through unmodified, and the Lock Server must not be reachable except through them.

A value higher than the real proxy count selects an entry the client wrote, so any client can choose its own rate-limit key and bypass per-client limits. A value lower than the real proxy count keys clients by a proxy address, so clients behind that proxy share one key. When `X-Forwarded-For` has fewer than `n` entries, or the selected entry is not an IP address, the TCP peer is used. Values above `8` fail config loading. Real proxy chains are shorter, so a larger value is almost certainly a misconfiguration that trusts client-written entries.

Entries may be an IP address, `ipv4:port`, `[ipv6]`, or `[ipv6]:port`. A bare IPv6 address is never split at a colon. IPv4-mapped IPv6 entries (`::ffff:203.0.113.10`) are keyed as their IPv4 address. Header values are not logged. `X-Real-IP` and `Forwarded` are not read.

## Runtime storage

Operator-facing readiness uses semantic storage labels:

- `ephemeral`: in-process/in-memory private runtime composition.
- `persisted`: Postgres-backed private runtime composition.

Postgres is private runtime storage for verification tasks, task claiming, access credentials, frontend sessions, and creator-granted homeserver session material. It is not storage for Pubky-owned content locks, guarded resources, Lock Service Pointers, or verified proof bundles.

Migration `0010_reset_prototype_runtime_state` performs the approved one-time destructive reset for the coordinated Paykit Server `0.1.0-rc7` and Locks Server `0.1.0-rc8` prototype deployment. It clears Locks-owned verification tasks, access credentials, creator authority, pending connect flows, frontend session codes, and frontend sessions. SQLx records the migration once; later starts preserve post-upgrade state. It does not drop the schema or migration ledger, does not touch the separate Paykit database, and does not delete Pubky-hosted content locks, guarded resources, Lock Service Pointers, or verified proof bundles. Stop every Paykit Server and Locks Server instance, verify both configured databases are dedicated disposable databases, stage both revisions, then start one instance of each service and let both migrations complete. Do not deploy or start either revision alone. Reacquire creator authority, frontend sessions, and Paykit Creator setup after startup. No production data migration is claimed.

Migration `0011_verification_terminal_reason` performs the approved staging-only reset of `verification_tasks`, then adds the closed terminal-reason column and lifecycle constraint. Scope is limited to incompatible Locks verification-task rows; access credentials, creator authority, frontend sessions, unrelated Locks tables, the Paykit database, and Pubky-hosted data are untouched. Existing staging attempts must be resubmitted with fresh Bundle IDs after the coordinated cutover.

Migration `0013_invoice_admission_foundation` adds Lock-Server-private, versioned invoice-admission intent, `invoice_pending`/`ready`/`failed` phase, database-time ten-minute deadline, due/attempt fields, and claim-token lease fencing to existing verification tasks. Existing tasks are marked `ready` because tasks created before this migration were already admitted. Verification claims exclude `invoice_pending` tasks. Current runtime wires new payment submission to this durable phase and runs invoice admission through its separately claimed worker before verification.

Migration `0014_invoice_admission_retry_reason` adds the closed `reader_wallet_setup_needed` retry projection for pending invoice admission. It supports viewer-safe task polling while Reader wallet registry setup is retried; it does not grant entitlement or mark invoice admission ready.

Migration `0023_content_lock_deleted_terminal_reason` extends the closed verification terminal-reason constraint with `content_lock_deleted`. Graceful deletion uses it when unresolved non-Paykit tasks are expired, preserving valid lifecycle timestamps and preventing untyped terminal state.

Sensitive runtime material is encrypted before storage. A root key comes from an env var named by config:

```toml
[secrets]
runtime_master_key_env = "PUBKY_LOCK_RUNTIME_MASTER_KEY"
```

The named env var must contain a 32-byte key encoded as base64url without padding. Locks derives separate fixed-domain keys for creator-authority material and replayable final deletion credentials; the root key is never used directly as an AEAD key. Rotating it requires an explicit data migration. In the local Compose flow, an explicitly supplied `PUBKY_LOCK_RUNTIME_MASTER_KEY` is validated and persisted only when `.pubky-lock/runtime-master-key` does not yet exist. Once persisted, an override must match those exact bytes or startup fails closed; later starts without the override reuse the persisted key. Changing the key therefore requires an explicit encrypted-data migration or an intentional reset that discards the dependent ciphertext and its old key together.

Migration `0024_content_lock_access_drains` fails closed when an older database contains a resumable `queued`, `running`, or `failed` deletion job, because earlier rows do not contain enough information to reconstruct cutoff credential classification safely. Failed jobs are resumable by graceful-deletion replay, so they cannot be treated as terminal for this upgrade. Before upgrading, stop new writes and check:

```sql
SELECT job_id, state, phase
FROM content_lock_deletion_jobs
WHERE state IN ('queued', 'running', 'failed');
```

If rows are returned, resume/retry them on the pre-0021 release until every deletion reaches `completed` and then retry the upgrade, or explicitly reset the pre-production environment: stop the stack, back up anything needed, recreate the Locks PostgreSQL database/volume, reconcile or republish any public tombstones/content locks, and reacquire creator authority. Do not bypass the guard by deleting only the job rows; that can strand external Pubky state and accepted obligations.

Migration `0035_payment_rechecks` lets workers claim tasks that ended only because of time and adds two indexes for them. It changes no rows. Tasks that ended this way within the last seven days before the upgrade are checked too. Upgrade in this order:

1. Stop all workers of older versions, including API servers with `[worker] enabled = true`. They would still end payment tasks for good that this version keeps open.
2. Upgrade all API servers, before the new workers or together with them. If the Graph condition of a mixed task was met by the deadline and its payment was confirmed after it, an older API server can't read the completed task and answers `500`.
3. Start the new workers.

There is no way back to an older version once such a task is completed. With `run_migrations_on_startup = true`, an older version doesn't start at all on a database that has this migration.

Migration `0032_provider_v2_deletion` upgrades ordinary graceful payment deletions that already reached `completed` on `v0.1.1-rc3`; it retains their frozen evaluator snapshot, terminal resolution, and final-credential evidence. Only those rows already stored before `0032` may retain the rc3 terminal shape without provider replay/status evidence; PostgreSQL rejects that shape for every later insert or update. It still fails closed if a completed payment deletion has an unresolved snapshot, because that contradicts graceful completion and cannot be repaired by replaying a completed job. Before upgrading from rc3, stop writes and run:

```sql
SELECT deletion.job_id,
       deletion.creator,
       deletion.lock_id,
       snapshot.verification_task_id,
       snapshot.status_at_cutoff,
       snapshot.resolved_status,
       task.status AS current_task_status
FROM content_lock_deletion_jobs AS deletion
JOIN content_lock_deletion_task_snapshot AS snapshot
  ON snapshot.deletion_job_id = deletion.job_id
JOIN verification_tasks AS task
  ON task.task_id = snapshot.verification_task_id
WHERE deletion.state = 'completed'
  AND deletion.force_requested_at IS NULL
  AND task.evaluator_mode = 'payment'
  AND snapshot.resolved_status IS NULL;
```

No rows means completed rc3 payment deletions are safe to migrate. If rows exist, keep rc3 data and public state unchanged, retain a database backup, and escalate the listed IDs for evidence-specific reconciliation before retrying. Do not delete the job or snapshot, rewrite it to a retryable phase, or invent terminal/provider evidence: completed jobs cannot be resumed and those edits can erase the only retained cutoff record.

The runtime-master-key cutover intentionally cannot decrypt creator-authority rows written with the retired Compose `creator-authority-encryption-key`. An existing Compose volume containing that file fails startup instead of silently stranding encrypted authority. To upgrade a local stack:

1. Stop the stack and back up any data that must be retained.
2. Either discard the existing creator-authority rows and reacquire authority after restart, or recreate the local PostgreSQL database/volume.
3. Remove `.pubky-lock/creator-authority-encryption-key` from the Locks service volume.
4. Restart. Compose creates `.pubky-lock/runtime-master-key`; keep that file stable with the database.

Removing only the retired key file while retaining its encrypted creator-authority rows is unsupported.

```bash
python3 - <<'PY'
import base64, os
print(base64.urlsafe_b64encode(os.urandom(32)).decode().rstrip('='))
PY
```

Deletion retry and final-access bounds are a closed configuration section:

```toml
[deletion]
retry_max_attempts = 10
retry_initial_backoff_seconds = 1
retry_max_backoff_seconds = 300
final_credential_issuance_window_seconds = 900
final_read_window_seconds = 900
```

All values must be positive, initial backoff cannot exceed maximum backoff, and both final-access windows must be at most 3600 seconds.

## Development integration shape

```toml
[pubky]
network = "testnet"

[runtime]
environment = "development"

[creator_authority_acquisition]
enabled = true
method = "grant-connect"

[creator_authority_acquisition.grant_connect]
client_id = "localhost"
allowed_return_origins = ["*"]
```

This development shape mounts authenticated Pubky-backed creator publishing routes, hosted grant-connect routes, and the dev-only manual verification completion route. The wildcard return origin is accepted only outside production.

## Staging/production shape

```toml
[pubky]
network = "mainnet"
resolution = "relay-only"
pkarr_relays = ["https://pkarr.pubky.app", "https://pkarr.pubky.org"]
# Optional; omit to keep the Pubky SDK default AUTH relay.
# auth_relay = "https://auth-relay.example/inbox/"

[runtime]
environment = "staging" # or "production"

[creator_authority_acquisition]
enabled = true
method = "grant-connect"

[creator_authority_acquisition.grant_connect]
client_id = "locks.example"
allowed_return_origins = ["https://pubky.app"]
```

This mounts authenticated Pubky-backed creator publishing routes and grant-only hosted connect/session routes. It does not mount the dev completion route.

## Worker

```toml
[worker]
enabled = true
poll_interval_ms = 250
paykit_payment_retry_interval_seconds = 3
```

`worker.poll_interval_ms` and `worker.paykit_payment_retry_interval_seconds` must be greater than zero whether the in-process worker is enabled or disabled. When enabled, the worker claims due pending verification tasks through private runtime storage and completes them through application use cases. Newly submitted tasks are immediately due. A retryable `paykit-payment` result returns the task to durable `pending` state with `next_attempt_at` set to the configured Paykit retry interval (3 seconds by default); other verifier types retain the 30-second retry interval. A task is not claimable again before `next_attempt_at`. Queue polling remains independently controlled by `worker.poll_interval_ms`, so retry eligibility does not guarantee completion at exactly 3 seconds. Lower Paykit retry intervals can reduce status-to-entitlement latency but increase Paykit requests and database traffic. Retry scheduling preserves the current attempt count and releases the active claim.

`dev-static` verification is registered only in `environment = "development"`. `paykit-payment` verification is registered when `[paykit]` is configured, regardless of environment. Staging/production completion uses the worker path, not the dev-only `POST /verification-task-completions` route.

For `paykit-payment`, valid request rejection/cancellation and proposal/payment expiry persist an `expired` task with typed `terminal_reason`, no failure message, and no entitlement. Retryable availability failures schedule a normal pending retry and are logged as retry telemetry rather than verification failure. This includes network and response-body read errors, timeouts, and non-`200` responses such as authentication/authorization failures; `409 Conflict` remains operator-visible and is not converted into payment rejection. Malformed JSON, missing or unknown fields, unknown states, oversized bodies, and invalid or misordered timestamps in a `200` response are permanent contract failures: the worker persists `failed` with a viewer-safe failure message, issues no entitlement, and does not retry that Bundle ID.

Workers of all payment lanes also check tasks that ended only because of time, until seven days and one hour after their deadline, in case a payment made in time becomes known later. Each check is a normal claim that leaves the visible status unchanged. Checks start 45 seconds after the task ended, slow down to one an hour, and run only when no open task is due. They have no setting of their own.

Scheduled retries and crash recovery are separate mechanisms. Expected retryable results explicitly release the current claim and set `next_attempt_at`. If a worker crashes while a task is `in_progress`, another worker may reclaim it only after `claim_expires_at`; only the worker that still owns an active claim may schedule its retry.

The deletion worker has an independent closed runtime section:

```toml
[deletion_worker]
enabled = true
poll_interval_ms = 250
claim_timeout_seconds = 60
shutdown_timeout_seconds = 30
worker_id = "deletion-worker"
```

All three numeric values must be positive and `worker_id` must be nonblank. Queue polling cadence is independent from durable deletion retry backoff. `shutdown_timeout_seconds` bounds coordinated worker and HTTP shutdown; once shutdown begins, the deletion worker must stop acquiring new claims.

## Health and readiness

`GET /healthz` reports process liveness:

```json
{ "status": "ok" }
```

`GET /readyz` reports runtime dependency and enabled-worker readiness:

```json
{
  "status": "ready",
  "runtime_storage": "persisted",
  "worker_enabled": true
}
```

Health/readiness responses must remain secret-free. They must not include database URLs, secret paths, worker IDs, task counts, public keys, credentials, raw errors, or submitted proof material.

The response status is `not_ready` while an enabled worker is starting, stopping, or unexpectedly stopped. A transient deletion dependency failure reports `degraded` until successful dependency evidence. Ordinary pending deletion work, advisory-lock contention, and a correctly terminalized failed deletion job do not degrade readiness.
