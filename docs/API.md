# Locks HTTP API Reference

## Scope

This document describes the current Lock Server HTTP API contract for local development, tests, and implemented production creator-route authorization.

Creator publishing is authenticated. Creator routes require `Authorization: Bearer <frontend_session_token>`, derive creator identity from the Locks-local frontend session, reject request-body `creator`, and always use Pubky homeserver-backed creator storage.

This document is the living HTTP contract reference. ADRs explain why the boundaries exist; this file describes what callers can send and receive.

Reader challenge/session routes, exact request and response shapes, CORS behavior, folded-auth fallback, and no-downgrade rules are specified in [Reader authentication and sessions](READER_AUTH.md).

Executable creator-publishing examples live under `locks-server/tests/fixtures/creator_publishing/` and are exercised by route contract tests named `creator_publishing_contract_fixtures_*`. The inline JSON below mirrors those fixtures; when changing route shapes, update the fixture and this document together.

For an executable creator-to-viewer local flow using the test-support client, see [`LOCAL_DEMO.md`](LOCAL_DEMO.md).

## Runtime gates

The Lock Server has one non-production route family and one authenticated creator route family:

- `POST /verification-task-completions`
  - Requires `runtime.environment = "development"`.
  - `staging` and `production` never mount it.
- Authenticated creator publishing routes: `PUT /creator/priv-resources/content/<path>`, `DELETE /creator/priv-resources/content/<path>`, `POST /creator/content-locks`, `DELETE /creator/content-locks/{lock_id}`, `GET /creator/content-locks/{lock_id}/deletion`, `POST /creator/lock-service-config`
  - Always Pubky homeserver-backed.
  - Can run in `development`, `staging`, or `production`.
  - Require `Authorization: Bearer <frontend_session_token>`.
  - Derive creator identity from the frontend session. Request-body `creator` is rejected for authenticated routes.
  - A guarded path can be owned by only one managed Content Lock for that creator. Creating a different Lock ID for an owned path returns `409 content_lock_path_conflict`.
  - Missing/unknown/expired frontend sessions use the JSON error envelope (`401 frontend_session_unavailable` or `401 frontend_session_expired`).
  - Ordinary creator Pubky reads and writes use cached creator-granted homeserver authority without a live status round trip. Unavailable cached authority remains a separate operational error (`503 creator_authority_unavailable`).
- Creator authority status route: `GET /creator/authority-status`
  - Requires `Authorization: Bearer <frontend_session_token>`.
  - Derives creator from the Locks-local frontend session.
  - Live-revalidates the cached grant session. Confirmed missing, revoked (`401`), expired, or wrong-kind authority returns secret-free `200` with `authorized: false`. Permission (`403`) and other operational live/restore failures return secret-free `503 creator_authority_unavailable`; every response carries `Cache-Control: no-store`.
- Paykit setup readiness route: `GET /creator/paykit/setup-status`
  - Requires `Authorization: Bearer <frontend_session_token>`.
  - Derives Creator identity from the Locks frontend session and sends no browser-supplied Creator.
  - Returns only `ready`, `setup_required`, or `unavailable`.
- Hosted creator connect/session routes: `GET /connect`, `POST /connect/{flow_id}/complete`, `POST /frontend-sessions`, `DELETE /frontend-sessions/current`
  - Mount when explicit `[creator_authority_acquisition].enabled = true`.
  - `DELETE /frontend-sessions/current` requires `Authorization: Bearer <frontend_session_token>` and revokes the current frontend session.
  - `GET /connect` validates `return_to` against the selected method's `allowed_return_origins` before starting a flow.
  - `POST /connect/{flow_id}/complete` completes the Lock-Server-owned flow, revalidates the stored `return_to`, and redirects with only `state` and one-time `code`.

When gated routes are disabled, they are not mounted and return `404 Not Found`.

## Route status summary

Gated-off routes are plain Axum `404 Not Found` responses because the route is intentionally not mounted; they may not use the JSON error envelope.

| Route | Success | Auth / mount | Secret handoff | Representative errors |
| --- | --- | --- | --- | --- |
| `PUT /creator/priv-resources/content/<path>` | `200` JSON storage-authoritative guarded-resource descriptor | Requires `Authorization: Bearer <frontend_session_token>`. Raw bytes body; declared `Content-Type` is validated. | No bearer secrets or raw bytes in response. The returned MIME comes from storage readback and may differ from the request header. | `400 invalid_request`, `401 frontend_session_unavailable`, `401 frontend_session_expired`, `413 payload_too_large`, `503 creator_authority_unavailable` |
| `DELETE /creator/priv-resources/content/<path>` | `204` empty response | Requires `Authorization: Bearer <frontend_session_token>`. | No bearer secrets or raw bytes in response. | `401 frontend_session_unavailable`, `401 frontend_session_expired`, `404 guarded_resource_not_found`, `503 creator_authority_unavailable` |
| `POST /creator/content-locks` | `200` JSON content lock | Requires `Authorization: Bearer <frontend_session_token>`. | No bearer secrets in response. | `400 invalid_request`, `401 frontend_session_unavailable`, `401 frontend_session_expired`, `404 guarded_resource_not_found`, `409 content_lock_path_conflict`, `409 content_lock_deletion_in_progress`, `503 creator_authority_unavailable` |
| `DELETE /creator/content-locks/{lock_id}` | Graceful: `202` redacted lifecycle, or `200` completed absent postcondition. Replaying a failed graceful job requeues the same frozen manifest. `force=true`: synchronous `200` force summary when no active graceful job exists; a queued or running job is requeued for worker force processing and returns `202`. A failed job with unresolved entitlement publication is safely resumed as graceful work before force may be retried. | Requires `Authorization: Bearer <frontend_session_token>`. Default and `graceful=true` are graceful; `force=true` is explicit and mutually exclusive. | No snapshots, task IDs, attempts, dependency errors, or force marker in lifecycle responses. Force summary contains only Lock ID, lock-deleted boolean, and failed guarded paths. | `400 invalid_request`, `400 invalid_identifier`, `401 frontend_session_unavailable`, `401 frontend_session_expired`, `503 creator_authority_unavailable` |
| `GET /creator/content-locks/{lock_id}/deletion` | `200` redacted lifecycle JSON | Requires `Authorization: Bearer <frontend_session_token>`. | Contains only Lock ID, stable status, and an optional closed failure code. Pending force receipts project as queued until cleanup is verified; completed receipts project as completed. | `400 invalid_identifier`, `401 frontend_session_unavailable`, `401 frontend_session_expired`, `404 content_lock_deletion_not_found` |
| `POST /creator/lock-service-config` | `200` JSON lock-service pointer | Requires `Authorization: Bearer <frontend_session_token>`. | No bearer secrets in response. | `400 invalid_request`, `401 frontend_session_unavailable`, `401 frontend_session_expired`, `503 creator_authority_unavailable` |
| `GET /connect` | `200` HTML Lock-Server-hosted connect shell | No bearer auth. Mounted when `[creator_authority_acquisition].enabled = true`; `return_to` must match `allowed_return_origins` or explicit wildcard policy. | HTML intentionally contains the secret-bearing Pubky authorization URL on Lock Server origin; response must not contain frontend session token, one-time code, or creator authority secret. | `400 invalid_request`, `503 creator_authority_unavailable`, `404` when route gated off |
| `POST /connect/{flow_id}/complete` | `303` redirect to stored `return_to` | No bearer auth. Mounted when `[creator_authority_acquisition].enabled = true`; stored `return_to` is revalidated before redirect. | `Location` contains only callback `state` and one-time `code`; no authorization URL, frontend session token, or creator authority secret. | `400 invalid_request`, `404 creator_connect_flow_unavailable`, `410 creator_connect_flow_expired`, `503 creator_authority_unavailable`, `404` when route gated off |
| `POST /frontend-sessions` | `200` JSON frontend session token handoff | No bearer auth. Requires one-time `code` plus matching `state`. | Response intentionally contains raw `session_token` exactly once; no creator authority secret, authorization URL, or one-time code reuse. | `400 invalid_request`, `400 frontend_session_state_mismatch`, `404 frontend_session_code_unavailable`, `410 frontend_session_code_expired`, `410 frontend_session_code_already_consumed`, `404` when route gated off |
| `DELETE /frontend-sessions/current` | `204` empty response | Requires `Authorization: Bearer <frontend_session_token>`. Mounted with creator authority acquisition. | Token is request-only and is deleted from the frontend session store. | `401 frontend_session_unavailable`, `401 frontend_session_expired`, `404` when route gated off |
| `GET /.well-known/locks-server` | `200` JSON service identity | Public. Always mounted. CORS-enabled. | No secrets. Used by browser SDK to verify service, API version, and Lock Server Pubky identity. | n/a |
| `GET /creator/authority-status` | `200` JSON secret-free authority status | Requires `Authorization: Bearer <frontend_session_token>`. Creator is derived from the frontend session. | Response contains only creator, boolean status, auth kind, scopes, and optional expiry; no tokens, codes, authorization URLs, secrets, or DB/config values. | `401 frontend_session_unavailable`, `401 frontend_session_expired`, `503 creator_authority_unavailable`, `404` only if route absent in older deployments |
| `GET /creator/paykit/setup-status` | `200` JSON coarse Paykit setup status | Requires `Authorization: Bearer <frontend_session_token>`. Creator is derived from the session; query/body Creator input is rejected. | Response contains only `status`; Paykit URL, HTTP status, authority details, credentials, and internal failures are never exposed. | `401 frontend_session_unavailable`, `401 frontend_session_expired`; authenticated Paykit failures return `200 {"status":"unavailable"}` |
| `POST /proof-bundles` | `200` payment-v1 lifecycle, direct Reader-auth graph/mixed admission, or accepted graph/mixed replay; `202` payment-v2 lifecycle or new folded-auth graph/mixed `auth_pending` | Public viewer route. Graph-only and mixed v2 prefer `Authorization: Bearer <reader-session-token>` plus its exact bound browser `Origin`; server derives Reader from session. Omitting Authorization starts folded auth. Payment v1 and payment-only v2 use durable worker-owned provider admission. Mixed omits wire Reader. | No folded-auth secret, bearer credential, invoice data, connection state, or raw proof material. | `400 invalid_request`, `401 reader_session_unavailable`, `409 task_state_conflict`, `409 content_lock_deletion_in_progress`, `422 unsupported_verifier_type`, `422 paykit_not_configured`, `429 rate_limited` |
| `POST /proof-bundles/auth-status` | `200` graph or mixed auth status | Public folded-auth route; body is public `state`. | Returns only `pending`, `accepted`, `restart_required`, or `expired`; no flow secret or Reader before approval. | `400 invalid_request`, `404 folded_auth_state_not_found` |
| `POST /verification-task-lookups` | `200` JSON lifecycle | Public viewer route. | No bearer secrets in response. | `400 invalid_request`, `404 verification_task_not_found` |
| `POST /paykit-connection-state-lookups` | `200` JSON Paykit-local connection state | Public viewer route bound to an existing `paykit-payment` task handle. | No arbitrary peer/path input, invoice data, payment status, or raw proof material. | `400 invalid_request`, `404 verification_task_not_found`, `422 not_paykit_payment`, `422 paykit_not_configured`, `429 rate_limited`, `502 paykit_connection_state_unavailable`, `504 paykit_connection_state_timeout` |
| `POST /verification-task-completions` | `200` JSON lifecycle | Dev-only completion gate. | No bearer secrets in response. | `400 invalid_request`, `404 verification_task_not_found`, `409 task_state_conflict`, `404` when route gated off |
| `POST /creator/verification-evidence` | `200` redacted graph or mixed evidence | Requires `Authorization: Bearer <frontend_session_token>`. Creator is derived from session. Mixed evidence contains both closed Graph and payment blocks. | No claim token, folded-auth secret, raw Nexus/provider body, dependency history, or internal task UUID. | `400 invalid_request`, `401 frontend_session_unavailable`, `404 verification_task_not_found` |
| `POST /access-credentials` | `200` JSON credential | Viewer route after entitlement. Graph/mixed tasks require either matching Reader-session bearer plus exact bound browser `Origin`, or exact accepted folded-auth state bearer for fallback tasks. Bearer forms are disjoint; failed Reader auth never downgrades. Payment-only remains anonymous. | Response intentionally contains raw viewer access credential exactly once; every response is `Cache-Control: no-store`. | `400 invalid_request`, `401 reader_session_unavailable`, `403 entitlement_not_authorized`, `404 verification_task_not_found` |
| `GET /priv-resources/content/<path>` | `200` raw bytes | Requires viewer `Authorization: Bearer <access_credential>`. | No JSON response; credential is request-only. | `401 invalid_access_credential`, `401 expired_access_credential`, `403 entitlement_not_authorized`, `404 guarded_resource_not_found` |

## Error envelope

Non-2xx JSON errors use the stable envelope:

```json
{
  "error": {
    "code": "invalid_request",
    "message": "human-readable explanation"
  }
}
```

Error `code` is the stable programmatic field. Error `message` is diagnostic and may change.

Representative error examples live under `locks-server/tests/fixtures/errors/` and are checked by `locks-server/src/api/errors.rs` serialization tests.

Stable error codes and statuses mirror `locks-server/src/api/errors.rs` tests:

| Code | Status | Meaning |
| --- | ---: | --- |
| `invalid_request` | 400 | JSON shape, validation, or malformed domain object failed. |
| `invalid_identifier` | 400 | Identifier syntax is invalid. |
| `invalid_access_credential` | 401 | Bearer credential is missing, malformed, unknown, or supplied outside the Authorization header. |
| `expired_access_credential` | 401 | Bearer credential existed but expired. |
| `entitlement_not_authorized` | 403 | Credential exists but entitlement/content-lock checks no longer authorize access. |
| `verification_task_not_found` | 404 | No verification task exists for the public handle. |
| `guarded_resource_not_found` | 404 | Referenced guarded resource bytes are unavailable. |
| `content_lock_not_found` | 404 | Referenced content lock is unavailable. |
| `creator_connect_flow_unavailable` | 404 | Pending creator connect flow is missing. |
| `creator_connect_flow_expired` | 410 | Pending creator connect flow expired. |
| `frontend_session_code_unavailable` | 404 | One-time frontend session code is missing. |
| `frontend_session_code_expired` | 410 | One-time frontend session code expired. |
| `frontend_session_code_already_consumed` | 410 | One-time frontend session code was already used. |
| `frontend_session_unavailable` | 401 | Frontend session token is missing or unknown. |
| `frontend_session_expired` | 401 | Frontend session token existed but expired. |
| `frontend_session_state_mismatch` | 400 | One-time code exchange state did not match. |
| `creator_authority_unavailable` | 503 | Creator-granted homeserver authority is unavailable or could not be revalidated. |
| `content_lock_path_conflict` | 409 | A creator-scoped guarded path already has an in-flight/published owner, or the canonical Content Lock publication itself is still in flight. |
| `task_state_conflict` | 409 | Submission or completion conflicts with existing task state. |
| `content_lock_deletion_in_progress` | 409 | A deletion cutoff committed before this new proof Bundle could be admitted. |
| `unsupported_verifier_type` | 422 | Proof references a verifier unavailable in the current runtime. |
| `paykit_not_configured` | 422 | A payment-only or mixed Graph+Paykit proof was submitted to a Lock Server without a `[paykit]` runtime section. |
| `not_paykit_payment` | 422 | Connection state was requested for a verification task that is not Paykit-backed. |
| `rate_limited` | 429 | Submission or Paykit connection-state lookup exceeded configured admission limits. |
| `payload_too_large` | 413 | Raw guarded-resource upload exceeded `[content_locks].max_resource_bytes`. |

| `paykit_connection_state_unavailable` | 502 | Paykit connection-state lookup failed or returned an invalid response. |
| `paykit_connection_state_timeout` | 504 | Paykit connection-state lookup exceeded its whole-request deadline. |
| `internal_error` | 500 | Unexpected server-side failure. |

## Service discovery

### `GET /.well-known/locks-server`

Returns minimal public service identity for browser SDK bootstrap and compatibility checks.

```json
{
  "service": "pubky-locks-server",
  "api_version": "0.1",
  "lock_server": "pubkyserver123"
}
```

The SDK should verify all three fields:

- `service == "pubky-locks-server"`
- `api_version == "0.1"` for milestone 1
- `lock_server` matches the explicit Lock Server Pubky resolved through PKARR

The endpoint is public, always mounted, CORS-enabled, and must not return secrets or runtime storage details.

## Creator connect/session routes

These routes implement Creator Authority Acquisition with `grant-connect`, the only supported method: it emits exactly one `signin_grant` QR/deeplink and never starts cookie auth. The former `legacy-connect` mode was removed; a pending flow it left behind is refused with `503 creator_authority_unavailable`.

The hosted browser routes are mounted when `[creator_authority_acquisition].enabled = true`:

- `GET /connect`
- `POST /connect/{flow_id}/complete`
- `POST /frontend-sessions`
- `DELETE /frontend-sessions/current`

The Lock Server owns a per-flow deterministic PoP signer, validates grant issuer/session identity, configured `client_id`, PoP key, exact requested capability set, and expiry, then stores encrypted delegated restore state without storing the PoP private key. Creator I/O restores and revalidates the grant against the current configured client ID and exact required scopes, including after a Postgres-backed restart. Restore uses the homeserver stored at approval time, so a creator who moves homeserver must reconnect. Flows and creator authority records left by the removed `legacy-connect` mode are refused and require creator reconnection. The flow preserves the hosted shell callback, one-time frontend code, Locks-local frontend session, `return_to` validation, and CSP contract.

### `GET /connect`

Starts the human-facing Lock-Server-hosted grant-connect shell.

```http
GET /connect?return_to=https%3A%2F%2Fpubky.app%2Flocks%2Fcallback&state=opaque-state
```

`return_to` must have an origin allowed by the grant-connect configuration, which normally requires an exact match against a unique canonical HTTPS origin in `[creator_authority_acquisition.grant_connect].allowed_return_origins`; explicit default ports, credentials, paths in the configured origin, query strings, fragments, and HTTP origins are rejected. In development and staging only, a sole wildcard entry (`["*"]`) instead admits any syntactically valid HTTP/HTTPS `return_to`; production rejects the wildcard, and it cannot be mixed with concrete origins. There is no fallback to top-level origins. Wildcard policy still derives a concrete origin from `return_to` for CSP and `postMessage`; it is never emitted as a literal browser target. The Lock Server validates this before starting Pubky auth.

`creator` is optional. An embedding app that already knows its signed-in creator passes that pubky (z32 or `pubky<z32>`) so the grant link names it as `spk` and Pubky Ring opens that key instead of its key picker. The approval must then come from that key; an approval from another key does not complete the flow. A malformed `creator` returns `400 invalid_request`.

Success returns `200 text/html; charset=utf-8`. The HTML contains one Pubky authorization QR SVG and, for touch devices, deeplink buttons on the Lock Server origin: "Continue with Pubky Ring" and "Continue with Bitkit". The URL host is `signin_grant`; no cookie-auth URL is generated. On Android, each button opens an `intent://` URL for its app's package, except in Firefox for Android, which keeps the plain `pubkyauth://` link. Ring uses `to.pubky.ring`, while Bitkit uses `to.bitkit` when `[runtime].environment = "production"` and `to.bitkit.dev` for `staging` or `development`. On iOS the Bitkit button uses `bitkit://pubky-auth/signin` with the same query. On desktop, clicking the QR copies the same `pubkyauth://` URL to the clipboard and shows a "Copied" label on it. In Chromium browsers an embedding iframe needs `allow="clipboard-write"` for that copy.

The HTML form posts back to:

```http
POST /connect/{flow_id}/complete
```

### `POST /connect/{flow_id}/complete`

Completes the pending Lock-Server-owned auth flow, stores creator authority, issues a one-time frontend-session code, revalidates the stored `return_to`, and redirects back to pubky.app:

```http
303 See Other
Location: https://pubky.app/locks/callback?state=opaque-state&code=<one-time-code>
```

Approval/retrieval errors leave the pending flow available for bounded client retry. After approval succeeds, completion atomically consumes the pending flow before the creator-authority and one-time-code stores are updated, preventing concurrent completion from issuing two codes. Those final two writes are not one cross-store transaction: a storage failure after flow consumption can require a new connect flow and can leave already-validated creator authority stored without a frontend code. It cannot make unvalidated authority usable.

The callback URL carries only `state` and `code`. It must not contain `authorization_url`, `pubkyauth`, creator-authority session material, or frontend session tokens. pubky.app then calls `POST /frontend-sessions` with the code and state.

### `POST /frontend-sessions`

Exchanges a one-time code plus original state for a Locks-local frontend session token.

#### Request

```json
{
  "code": "<one-time-code>",
  "state": "opaque-state"
}
```

#### Success response

```json
{
  "session_token": "<locks-local-session-token>",
  "creator": "pubkycreator123",
  "expires_at": "2026-06-17T13:00:00Z"
}
```

The raw `session_token` is returned exactly once. Frontend session tokens authenticate only future `pubky.app/browser -> Lock Server` APIs; they are not Pubky homeserver sessions and must not be confused with Locks-issued reader access credentials.

### `DELETE /frontend-sessions/current`

Revokes the current Locks-local frontend session token.

```http
DELETE /frontend-sessions/current
Authorization: Bearer <frontend_session_token>
```

Success returns `204 No Content`. The request token is deleted from the frontend session store; subsequent authenticated creator requests with that token return `401 frontend_session_unavailable`. The response body is empty and must not echo the raw token.

## Creator authority status route

### `GET /creator/authority-status`

Returns secret-free status for the Lock Server's creator-granted homeserver authority, derived from the authenticated Locks-local frontend session.

Request:

```http
GET /creator/authority-status
Authorization: Bearer <frontend_session_token>
```

No request body, no query-string creator, and no query-string token are accepted. The creator identity is derived from the frontend session token.

Missing authority response:

```json
{
  "creator": "pubkycreator123",
  "authorized": false,
  "auth_kind": null,
  "granted_scopes": [],
  "session_expires_at": null
}
```

Authorized response:

```json
{
  "creator": "pubkycreator123",
  "authorized": true,
  "auth_kind": "grant",
  "granted_scopes": ["/pub/app.locks/:rw", "/priv/app.locks/:rw"],
  "session_expires_at": null
}
```

The response must not include creator authority secrets, frontend session tokens, one-time codes, authorization URLs, or database configuration. Each status read live-revalidates the cached grant session with the homeserver and returns `Cache-Control: no-store`. Confirmed missing, revoked, expired, or wrong-kind authority returns `authorized: false`; transport, server, permission, or decoding failures remain operational failures rather than being reported as revoked. Ordinary creator Pubky reads and writes keep using the cached session without this extra status round trip.

Error cases:

- Missing/malformed frontend session bearer: `401 frontend_session_unavailable`.
- Expired frontend session: `401 frontend_session_expired`.
- Live authority check unavailable: `503 creator_authority_unavailable`.

## Paykit setup readiness route

### `GET /creator/paykit/setup-status`

Returns whether the authenticated Creator already has usable authority configured on Paykit
Server. Creator identity comes only from the Locks frontend session.

```http
GET /creator/paykit/setup-status?asset=USD
Authorization: Bearer <frontend_session_token>
```

The required `asset` query parameter is `BTC`, `USD`, or `USDT`, matching the invoice denomination. Other query fields and a request body are rejected. Readiness covers authority and a receiving method usable for that denomination; USDT address sharing remains optional for Bitcoin-only creators. Success is always a closed one-field object:

```json
{"status":"ready"}
```

```json
{"status":"setup_required"}
```

```json
{"status":"unavailable"}
```

- `ready`: skip Paykit authorization.
- `setup_required`: launch the Paykit setup iframe.
- `unavailable`: show a retry/degraded state. **Never** treat this as `setup_required` and never
  launch authorization from it.

For authenticated requests, missing Paykit configuration, timeout/network failure, non-success
Paykit responses, and malformed/unsupported Paykit success bodies all project to
`{"status":"unavailable"}`. Frontend-session failures retain the existing `401` error envelope.
The browser response never exposes Paykit failure details, configured URLs, Creator authority
details, or credentials.

## Creator publishing routes

Creator publishing routes always use Pubky homeserver-backed repositories. Callers must pass `Authorization: Bearer <frontend_session_token>`. Handlers derive creator from the Locks-local frontend session and reject request-body `creator`; frontend session tokens must not be supplied in query strings, request bodies, or cookies.

### `PUT /creator/priv-resources/content/<path>`

Response-shape fixture: `locks-server/tests/fixtures/creator_publishing/register_guarded_resource_response_shape.json`

Registers or replaces the current guarded resource bytes for the authenticated creator and decoded relative content path. The server reconstructs the canonical private guarded resource path as `/priv/app.locks/content/<path>`. With Pubky-backed repositories, it writes bytes to the creator homeserver under that path.

#### Request

```http
PUT /creator/priv-resources/content/example.txt
Authorization: Bearer <frontend_session_token>
Content-Type: text/plain

guarded bytes
```

The request body is raw resource bytes, not JSON. `Content-Type` is required and validated before upload, but Pubky homeserver storage determines the MIME type recorded for the resource. After writing, the Lock Server performs a metadata-only `HEAD`, verifies its ETag/content hash and length against the upload, and returns a descriptor containing the storage-authoritative `content_type`. It may differ from the request header—for example, an extensionless SVG may be returned as `application/octet-stream`, and WAV may be returned as `audio/x-wav`. The resource body is not downloaded again.

Path rules:

- MUST be non-empty after percent-decoding.
- MUST be relative to `/priv/app.locks/content/`; callers supply only the relative path, not the full private path.
- MAY contain nested slash-separated segments.
- MUST NOT start with `/`.
- MUST NOT contain `..` traversal segments, including encoded traversal.
- MUST NOT contain `//` ambiguity.
- MUST NOT be URL-like content.

Upload size is limited by `[content_locks].max_resource_bytes` and defaults to 10,000,000 bytes.

#### Success response

```json
{
  "creator": "pubkycreator123",
  "guarded_resource": {
    "path": "/priv/app.locks/content/example.txt",
    "hash": "<guarded_resource_hash>",
    "content_type": "text/plain",
    "size": 13
  }
}
```

The response is descriptor-only. It does not return raw bytes. Clients must use the returned descriptor unchanged when creating a content lock; they do not need to predict or normalize the homeserver's MIME type.

#### Error cases

- Missing, unknown, or expired frontend session: `401 frontend_session_unavailable` or `401 frontend_session_expired`.
- Missing or invalid `Content-Type`: `400 invalid_request`.
- Invalid relative path: `400 invalid_request`.
- Empty body: `400 invalid_request`.
- Body exceeds configured upload limit: `413 payload_too_large`.
- Missing, malformed, or mismatched metadata after a successful upload: `500 internal_error`. This includes concurrent replacement between `PUT` and `HEAD`; clients may retry.
- Missing/revoked creator-granted homeserver authority: `503 creator_authority_unavailable`.
- Old `POST /creator/priv-resources` JSON/base64 route: `404 Not Found`.

### `DELETE /creator/priv-resources/content/<path>`

Deletes the current guarded resource bytes for the authenticated creator and decoded relative path. Deleting or replacing a guarded resource path makes existing content locks that reference the previous descriptor unreadable for that path.

```http
DELETE /creator/priv-resources/content/example.txt
Authorization: Bearer <frontend_session_token>
```

Success returns `204 No Content`. Missing resources return `404 guarded_resource_not_found`.

### `DELETE /creator/content-locks/{lock_id}`

Requires the authenticated creator frontend session. With no query, or with `graceful=true`, it starts or replays the durable graceful deletion job. Queued and running work returns `202` with only `lock_id` and `status`; a completed-and-forgotten absent lock returns `200 { "lock_id": "...", "status": "completed" }`.

`force=true` is explicit and cannot be combined with `graceful=true`. Provider-v2 graceful deletion freezes evaluator facts, completes Paykit Server rc3 drain and exact invoice reconciliation, then replays remote drain cleanup before purging operational state. It never creates a fresh invoice during deletion. Provider authority changes fail closed. Deletion cutoff wins over unpublished entitlement; already completed published payload stays unchanged.

Paykit Server rc3 permanently retains the provider-v2 creation fence after graceful cleanup. Fresh
invoice creation for the same canonical lock resource remains blocked; republishing paid content
requires a new Lock ID. This API does not reset the provider fence.

With no active graceful job, force deletion synchronously stores a permanent blocking receipt with the frozen manifest, removes the public lock/tombstone, verifies absence, and then attempts every guarded-resource deletion. Force performs no provider call: any provider-v2 invoice is abandoned and may remain externally active, unpublished payment tasks terminalize as `expired/content_lock_deleted`, completed tasks remain unchanged, and permanent task/publication fences prevent late effects. The receipt becomes completed only after public absence and every guarded-resource delete attempt succeeds; otherwise it remains queued and a repeated graceful or force DELETE retries cleanup from the retained manifest. Queued or running graceful jobs keep their frozen manifest, are requeued for worker force processing, and return `202`; worker cleanup likewise remains pending and retryable until every guarded-resource deletion succeeds. Terminal jobs normally enter synchronous receipt-backed cleanup. A failed job that still owns an unresolved entitlement-publication claim is instead requeued for graceful reconciliation; retry force after that publication fence clears. Frozen-manifest retries validate immutable identity and resource-set integrity but do not reapply mutable admission limits, so lowering limits after admission cannot strand cleanup. A corrupt frozen manifest fails closed as `state_corrupt` while retaining the pending receipt. Synchronous success returns exactly `{ "lock_id": "...", "lock_deleted": true, "failed_resource_paths": ["..."] }`. An in-flight canonical publication returns redacted `409 content_lock_path_conflict`; force has not started and no receipt exists, so the creator may retry after publication reconciles.

Unknown query keys, malformed or false booleans, and ambiguous modes return `400 invalid_request`. The accepted wire forms are exactly no query, `graceful=true`, or `force=true`.

Rust SDK callers use `CreatorLocks::delete_content_lock(DeleteContentLockRequest { lock_id, mode })`, where `DeleteContentLockMode` is closed to `DefaultGraceful`, `ExplicitGraceful`, and `Force`. JS/WASM callers use `creator.deleteContentLock(lockId, options?)`; omitting `options` selects default graceful, while `new DeleteContentLockOptions(DeleteContentLockMode.ExplicitGraceful)` and `new DeleteContentLockOptions(DeleteContentLockMode.Force)` select the two explicit query modes.

### `GET /creator/content-locks/{lock_id}/deletion`

Returns only `{ "lock_id": "...", "status": "queued|running|completed|failed", "failure_code"?: "..." }`. The optional failure vocabulary is closed to `tombstone_missing`, `tombstone_replaced`, `retry_exhausted`, and `state_corrupt`. A pending force receipt returns `queued`; only a receipt whose external cleanup completion is durable returns `completed`. If neither a job nor permanent force receipt exists, it returns `404 content_lock_deletion_not_found`.

### `POST /creator/content-locks`

Fixtures:

- Request: `locks-server/tests/fixtures/creator_publishing/create_content_lock_request.json`
- Response shape: `locks-server/tests/fixtures/creator_publishing/create_content_lock_response_shape.json`

Creates or replaces either an existing unversioned v1 content lock or an explicitly versioned v2 content lock from a resource set. Both versions use this route and response envelope. A content lock may contain:

- `primary_resource`: optional full [`GuardedResource`](#success-response) descriptor.
- `secondary_resources`: optional map keyed by full canonical private path. Values contain `hash`, `content_type`, and `size` only.

At least one resource is required. If a primary resource is present, its path must not also appear in `secondary_resources`. `secondary_resources` keys are full canonical private paths such as `/priv/app.locks/content/attachments/a.txt`.

With Pubky-backed repositories, this writes the public content lock JSON to the creator homeserver under its derived `content_lock_path`. Before external publication, Locks persists an opaque per-lock publication intent plus the complete canonical original lock (including its original `created_at`) under the same PostgreSQL fence used by graceful deletion and force-receipt establishment. Deletion cannot start while that intent exists; force therefore cannot report permanent deletion and then lose a race to a late Pubky write. Creator authority, session, grant, serialization, typed homeserver `401`/`403`, connect failures, and other failures proved to occur before external dispatch verify the exact uncompleted token and remove its intent; newly reserved ownership is removed, while ownership retained from an earlier completed publication stays `Reserved`. Cached grant sessions get one bounded reacquisition attempt. Publication bookkeeping gets three bounded attempts. HTTP handler cancellation does not cancel admitted publication work. A failure after possible dispatch, process termination, or exhausted bookkeeping attempts remains fail-closed and retains the intent. An authenticated identical retry is checked against the retained canonical original but returns `409 content_lock_path_conflict` until that original token has durably recorded write completion. It neither trusts public readback, which may predate the in-flight attempt, nor dispatches a replacement PUT, because the original write may still land. Changed requests cannot recover the intent. Ownership is never promoted and success is never returned while reconciliation remains incomplete. Exact replay also checks graceful jobs and force receipts under the same per-lock fence and returns `409 content_lock_deletion_in_progress` once deletion wins admission. Test-support composition may use in-memory repositories behind the same authenticated route contract.

Operator recovery is deliberately offline. First quiesce publication for the creator and confirm no publication task or old process can still issue the PUT. Under the same `pg_advisory_xact_lock(hashtextextended('locks:proof-admission:v1:<creator>:<lock_id>', 0))` transaction fence, decode both public JSON and retained `original_content_lock` JSONB as the version-dispatched `ContentLockPayload` type (`V1(ContentLock)` or `V2(ContentLockV2)`). Reject unsupported versions and malformed policy shapes. Validate exact creator, derived Lock ID, canonical typed payload equality, and guarded paths. If they match, set `external_write_completed_at` only on the exact retained creator/Lock-ID/publication-token row, then let an identical authenticated POST perform token-fenced reconciliation and ownership promotion. If the public path is absent and no write can still land, invoke fenced `compensate_publication`: in one transaction it verifies exact creator, Lock ID, publication token, and uncompleted state, removes only that lock's `Reserved` ownership rows, then removes intent. Never decode v2 as v1, update by creator/Lock ID without exact token, or delete only intent for first publication. Replaced, malformed, version-mismatched, or uncertain public values stay fenced; readback alone cannot clear them.

Every referenced guarded resource must currently exist for the same creator/path and must match hash, content type, and size. If the creator has overwritten or deleted a guarded resource path, content lock creation rejects the stale descriptor.

#### Explicit v2 request

V2 requires top-level `version: 2`, `verification_window_seconds` in `60..=604800`, and at least one of `payment` or `graph`. Payment-only, graph-only, and mixed payment+graph requests are accepted. Payment asset is exactly uppercase `BTC` or `USDT`; amount is a positive rail-native base-unit integer string (BTC satoshis, USDT millionths), `minimum_confirmations` is in `0..=6`, and session-derived creator equals `recipient_pubky`. BTC alone applies that confirmation threshold. USDT requires amount-matched, on-time verified Arbitrum inclusion and does not compare confirmation counts across rails. Graph policy contains one through eight closed predicates; one predicate omits `operator`, while two through eight require `and` or `or`.

```json
{
  "version": 2,
  "primary_resource": {
    "path": "/priv/app.locks/content/post.json",
    "hash": "<primary_hash>",
    "content_type": "application/json",
    "size": 123
  },
  "payment": {
    "recipient_pubky": "pubky<authenticated_creator>",
    "amount": "50000",
    "asset": "BTC",
    "minimum_confirmations": 1
  },
  "graph": {
    "predicates": [
      { "type": "follows", "follower": "reader", "followed": "creator" }
    ]
  },
  "verification_window_seconds": 300,
  "access_policy": { "requested_credential_ttl_seconds": 900 },
  "lock_server": { "override": null }
}
```

Graph-only omits `payment`; payment-only omits `graph`. V2 rejects missing policy, unsupported version, lowercase, `USD`, or unknown assets, invalid amount/confirmation/window/graph values, nested unknown fields, body `creator`, and any mixed v1 fields such as `criteria` or `lock_logic` with `400 invalid_request`. Unversioned v1 wire shape remains unchanged. V2 success returns same envelope shown below with `content_lock.version = 2`, exact canonical v2 payload, derived hash-backed `lock_id`, and matching `content_lock_path`.

`paykit-payment` is the only active payment verifier wire value. Its v1 criterion params are exactly:

```json
{
  "recipient_pubky": "pubky<recipient>",
  "amount": "50000",
  "asset": "BTC",
  "payment_in": 24
}
```

`recipient_pubky` must be a valid Pubky public key string equal to the content-lock creator, `amount` must be a positive base-unit integer encoded as a string, `asset` must be a non-empty string, and `payment_in` must be a positive whole-hour JSON `u64`. The lock params do not include Paykit server URLs, account IDs, memos, expiry, payment references, or reader identity. A v1 content lock that uses `paykit-payment` must contain exactly that one criterion, and its `all` or `any` lock logic must reference that criterion exactly once. Mixed criteria, multiple payment criteria, recipient/creator mismatch, and duplicate or mismatched logic references return `400 invalid_request`.

#### Request

```json
{
  "primary_resource": {
    "path": "/priv/app.locks/content/post.json",
    "hash": "<primary_hash>",
    "content_type": "application/json",
    "size": 123
  },
  "secondary_resources": {
    "/priv/app.locks/content/attachments/a.txt": {
      "hash": "<attachment_hash>",
      "content_type": "text/plain",
      "size": 13
    }
  },
  "criteria": [
    {
      "criterion_id": "criterion-1",
      "verifier_type": "dev-static",
      "params": { "satisfied": true }
    }
  ],
  "lock_logic": {
    "type": "all",
    "criteria": ["criterion-1"]
  },
  "access_policy": {
    "requested_credential_ttl_seconds": 900
  },
  "lock_server": {
    "override": "pubkyserver123"
  }
}
```

#### Success response

```json
{
  "lock_id": "<lock_id>",
  "content_lock_path": "/pub/app.locks/<lock_id>.json",
  "content_lock": {
    "version": 1,
    "creator": "pubkycreator123",
    "primary_resource": {
      "path": "/priv/app.locks/content/post.json",
      "hash": "<primary_hash>",
      "content_type": "application/json",
      "size": 123
    },
    "secondary_resources": {
      "/priv/app.locks/content/attachments/a.txt": {
        "hash": "<attachment_hash>",
        "content_type": "text/plain",
        "size": 13
      }
    },
    "criteria": [
      {
        "criterion_id": "criterion-1",
        "verifier_type": "dev-static",
        "params": { "satisfied": true }
      }
    ],
    "lock_logic": {
      "type": "all",
      "criteria": ["criterion-1"]
    },
    "access_policy": {
      "requested_credential_ttl_seconds": 900
    },
    "lock_server": {
      "override": "pubkyserver123"
    },
    "created_at": "2026-06-03T12:00:00Z"
  }
}
```

The response does not include raw guarded resource bytes.

#### Error cases

- Invalid JSON shape: `400 invalid_request`.
- Authenticated request includes body `creator`: `400 invalid_request`.
- Empty resource set: `400 invalid_request`.
- Too many resources or aggregate descriptor size over `[content_locks]` limits: `400 invalid_request`.
- Guarded resource descriptor is malformed: `400 invalid_request`.
- Guarded resource descriptor exists but is stale/mismatched: `400 invalid_request`.
- Guarded resource is missing for creator/path: `404 guarded_resource_not_found`.

### `POST /creator/lock-service-config`

Fixtures:

- Request: `locks-server/tests/fixtures/creator_publishing/set_lock_service_config_request.json`
- Response shape: `locks-server/tests/fixtures/creator_publishing/set_lock_service_config_response_shape.json`

Stores or replaces the creator's default Lock Service Pointer for the canonical Pubky path `/pub/app.locks/config.json`.

With Pubky-backed repositories, this writes the pointer JSON to the creator homeserver at `/pub/app.locks/config.json`. Test-support composition may use in-memory repositories behind the same authenticated route contract.

Content lock creation does not require a Lock Service Pointer. A content lock may carry `lock_server.override`; future viewer discovery can use the pointer when no override exists.

#### Request

```json
{
  "default_lock_server": "pubkyserver123"
}
```

#### Success response

```json
{
  "creator": "pubkycreator123",
  "path": "/pub/app.locks/config.json",
  "lock_service_pointer": {
    "version": 1,
    "default_lock_server": "pubkyserver123",
    "created_at": "2026-06-03T00:00:00Z"
  }
}
```

#### Error cases

- Invalid JSON shape: `400 invalid_request`.
- Authenticated request includes body `creator`: `400 invalid_request`.
- Invalid `default_lock_server`: `400 invalid_request`.

## Viewer/access routes

### `POST /proof-bundles`

Submits a viewer proof bundle for asynchronous verification.

Fixtures:

- Request: `locks-server/tests/fixtures/viewer_access/submit_proof_bundle_request.json`
- Response shape: `locks-server/tests/fixtures/viewer_access/submit_proof_bundle_response_shape.json`

Request envelope:

```json
{
  "submitted_proof_bundle": {
    "version": 1,
    "bundle_id": "<bundle_id>",
    "pubky_lock_resource": "pubky<creator>/pub/app.locks/<lock_id>.json",
    "reader_public_key": "pubky<reader>",
    "proofs": [
      {
        "criterion_id": "criterion-1",
        "verifier_type": "paykit-payment",
        "payload": {}
      }
    ]
  }
}
```

Success response returns lifecycle metadata only. It does not return connection state, internal `task_id`, raw proof material, entitlement evidence, or access credentials.

Graph-only v2 submissions always omit Reader identity. Preferred clients send a valid Reader-session bearer plus its exact bound browser `Origin`; Locks derives Reader from that session and returns the admitted lifecycle with `200`. Without Authorization, Locks starts folded auth and returns `202 auth_pending` with `auth_url`, public `state`, and `expires_at`; current child/delegated grants require this fallback because direct Custom PoP supports direct grants only. Poll `POST /proof-bundles/auth-status` with `{ "state": "..." }`. `pending` is retryable; `restart_required` means the previous dependency poll was attempted but ambiguous and the caller must resubmit the same immutable bundle for fresh state; `expired` requires a new flow. Approval creates a durable task. Accepted folded state remains valid for credential issuance and reissue through the task verification window (or 24 hours when that is longer), ending exactly at the retained deadline. Graph submissions do not require Paykit configuration and do not create invoice intent, Paykit connection state, payment drains, or outbound Paykit calls. See [`GRAPH_STAGE1.md`](GRAPH_STAGE1.md).

Browser folded-auth submission, status, and preflight requests apply `[creator_authority_acquisition.grant_connect].allowed_return_origins`. Concrete entries require exact canonical HTTPS Origin equality. In development and staging, the sole wildcard entry (`["*"]`) accepts any canonical HTTPS browser Origin for these endpoints; malformed, opaque, credential-bearing, HTTP, or path-bearing Origins remain denied. Responses reflect the accepted concrete Origin in `Access-Control-Allow-Origin` and never emit literal `*`. Production rejects wildcard, and wildcard cannot be mixed with concrete origins.

For v1 non-payment verifier types, `reader_public_key` may be omitted. For v1 `paykit-payment`, `reader_public_key` is required as a top-level field on `submitted_proof_bundle`; the payment proof payload itself must be `{}`. V1 payment submissions are single-proof only: a bundle with more than one `paykit-payment` proof, or a mix of `paykit-payment` and any other proof type, is rejected with `400 invalid_request`.

Payment-only v2 submits the closed v2 bundle shape with required `reader_pubky` and no proof payload. Server reads one payment object from canonical Content Lock v2, stores immutable policy/deadline snapshot with explicit `payment` evaluator mode, then workers call signed provider-v2 `/v2/invoices` and `/v2/invoices/status`. Exact replay is returned before mutable lookup or provider I/O; changed bundle data conflicts. Locks creates the invoice only before its deadline and can ask for the payment status for up to seven days and one hour after it. Threshold evidence observed exactly at deadline is timely. See [`PAYMENT_ONLY_V2.md`](PAYMENT_ONLY_V2.md).

`client_reference` is an optional top-level field on `submitted_proof_bundle`: an opaque value a relying service mints for one of its own business objects (for example one payment) and asks the reader to carry. It is 1 to 64 bytes of UTF-8 without control characters; anything else is `400 invalid_request`. Locks stores it verbatim and never interprets it. Bundles without it behave as before. Fixtures: `locks-server/tests/fixtures/viewer_access/submit_proof_bundle_with_client_reference_request.json` and `submit_proof_bundle_with_client_reference_response_shape.json`.

Locks does not check how a reference was made, so the relying service must:

- mint each reference from a cryptographically secure random source, with at least 128 bits of entropy (for example 32 random bytes, base64url-encoded);
- mint one reference per business object and never reuse it for another object;
- keep it free of personal data, credentials and meaningful business detail (no order numbers, amounts, emails or names);
- store it with the object it was minted for and compare it exactly.

The lifecycle lookup echoes the reference to anyone holding `{ creator, bundle_id }`. A predictable or reused reference weakens the binding it exists for, and a meaningful one leaks that detail if a bundle ID is exposed.

Submission processing applies rate limiting, then checks permanent lifecycle identity `{ creator, bundle_id }`. Changed submitted proof material, including a changed, added, or removed `client_reference`, returns `409 task_state_conflict`; exact persisted replays return the existing lifecycle without depending on mutable current lock state. New submissions validate proof shape, load the current canonical content lock referenced by `pubky_lock_resource`, verify its lock identity and payment policy (including recipient/creator equality), then atomically persist a pending verification task plus immutable invoice-admission intent. The intent includes `payment_in` copied from the validated canonical `paykit-payment` criterion and is stored before any Reader homeserver or Paykit I/O. The response returns that pending lifecycle immediately; browser clients poll it and must not resubmit to drive invoice creation.

A claimed background worker sends the persisted body below to Paykit `POST /invoices`, using the task UUID as stable `X-Request-ID` for exact Paykit replay after an ambiguous response or process restart:

```json
{
  "bundle_id": "<bundle_id>",
  "lock_resource": "pubky<creator>/pub/app.locks/<lock_id>.json",
  "reader": "pubky<reader>",
  "payment_in": 24
}
```

Paykit independently reads the canonical lock and rejects a request whose `payment_in` differs from the canonical criterion before side effects. Invoice success is `200 OK` with `invoice_created_at` and `payment_deadline` RFC 3339 timestamps. Locks validates the response, marks invoice admission ready with the exact live claim token, then leaves existing payment-status/outbox processing unchanged. No entitlement can be issued before admission is ready.

Transport errors, typed Reader setup/registry failures (including malformed or oversized registry data), `429`, and every `5xx` response schedule durable full-jitter retry (2-second initial cap, then exponential caps through 60 seconds) without extending the DB-owned 10-minute admission deadline. Numeric `Retry-After` is clamped to 60 seconds. `409 reader_not_payable` maps to `reader is not payable`; `409 invoice_conflict` maps to `paykit invoice conflict`; any other `409` and other terminal Paykit admission errors map to `paykit invoice admission failed`. A status-only `409` (no typed code, such as Paykit `creator_session_invalid`) is a terminal creator-side failure: it is not retried, and the purchase ends on the first attempt. `400` remains terminal. Deadline expiry maps to `invoice admission deadline exceeded`; it bounds when new Paykit attempts start, so a claim taken before the deadline is not cut off by it. If Paykit's `200` for such a claim arrives after the deadline but while the claim lease is still live, the admission still becomes ready, because Paykit has already created the invoice and durably queued its delivery to the Reader's wallet. A late `200` whose lease was lost, or whose claim token was superseded, is dropped. These four messages are the closed invoice-admission failure vocabulary; every failure is worker-owned and issues no entitlement.

Task insertion and deletion start serialize on one per-lock database fence. If task insertion commits first, deletion snapshots it; if deletion commits first, a genuinely new task returns `409 content_lock_deletion_in_progress`. Exact pre-cutoff replay remains available after tombstoning. A deletion job cannot start Paykit draining while any snapshotted task remains `invoice_pending`.

### `POST /paykit-connection-state-lookups`

Reads Paykit Server's local Noise peer state for an existing payment verification task. Request body is the same `{ creator, bundle_id }` handle used for lifecycle lookup. Locks loads the persisted task, rejects non-`paykit-payment` tasks, derives the accepted Creator and bundle binding, then sends signed canonical JSON to Paykit `POST /connections/status`. Browser callers cannot supply a peer key or receiver path.

Success response is exactly one of `none`, `handshake`, `connected`, `recovery_required`, or `blocked`:

```json
{ "state": "handshake" }
```

This lookup is independent from verification lifecycle. `connected` does not mean payment or verification completed. Connection lookup errors do not fabricate connection states and should not stop lifecycle polling. `blocked` requires authorized operator action; `recovery_required` means the current local cryptographic generation must be recovered or relinked.

Locks limits this public outbound proxy independently from proof submission. Default admission is 60 requests per 60 seconds for each `(client IP, creator, bundle_id)` plus 16 concurrent outbound Paykit status requests process-wide. Fixed-window rejection includes `Retry-After`; either limit returns `429 rate_limited` before another Paykit request is sent.

Paykit status verification is worker-owned. The Lock Server sends canonical JSON `{ "creator": "pubky...", "bundle_id": "..." }` to `POST /payment-requests/status`. `X-Paykit-Signature` signs `b"paykit-http-signature-v1\0" + uppercase_method + b"\0" + exact_query_free_path + b"\0" + exact_canonical_body`; body-only signatures are unsupported. The closed response keeps `request_state` (`proposed`, `proposal_expired`, `accepted`, `rejected`, `canceled`, `proof_submitted`, `active_recurring`) separate from `payment_state` (`undetected`, `detected`, `confirmed`, `expired`) and includes `invoice_created_at`, `payment_deadline`, and nullable `bitcoin` and `usdt_arbitrum` observations. Each observation contains `confirmations`, `amount_matched`, and `paid_on_time`; USDT also reports `finalized`. Amount and timing must qualify on the same rail. Bitcoin uses the configured confirmation threshold; USDT unlocks after verified successful Arbitrum inclusion, without waiting for `finalized`. No raw transaction hash or payer claim can grant access. Locks validates timestamp syntax and strict ordering but never infers expiry from its local clock.

Rejected, canceled, proposal-expired, and payment-expired attempts return lifecycle `status: "expired"` with `terminal_reason` equal to `payment_request_rejected`, `payment_request_canceled`, `proposal_expired`, or `payment_deadline_expired`. Such responses have `failure_message: null` and issue no entitlement. Transport failures, timeouts, response-body read failures, and every non-`200` response remain no-entitlement and retryable; `409 Conflict` is preserved as an operator-visible conflict. A `200` response with malformed JSON, missing or unknown fields, an unknown state, an oversized body, or invalid or misordered timestamps is a permanent contract failure: the worker transitions the attempt to `failed` with a viewer-safe `failure_message` and no entitlement. `failed` remains distinct from payment-lifecycle `expired`; after either, another attempt requires a new Bundle ID.

A payment made by the deadline counts even if Paykit learns of it later. The worker therefore keeps asking about an attempt that ended with `proposal_expired` or `payment_deadline_expired`, from about once a minute down to once an hour, until seven days and one hour after its deadline. The attempt stays `expired` for every caller during that time, so a reader can start a new one at once. If Paykit then reports a qualifying on-time payment, the same Bundle ID moves through `publishing_entitlement` to `completed`, exactly once. A payment made after the deadline never changes the result. All other `expired` and `failed` results are final, and deleting the Content Lock ends the checks.

Rate limiting, when enabled, returns `429 rate_limited` with the stable error envelope.

### `POST /verification-task-lookups`

Looks up lifecycle metadata by public handle `{ creator, bundle_id }` using a JSON body. Bundle ID is bearer-secret-like, so it is not placed in URL paths or query strings.

Lifecycle responses include nullable `status_message` and `admission_deadline_at`. While invoice admission is pending, `admission_deadline_at` exposes the persisted DB-owned RFC 3339 cutoff; clients may use it to distinguish ordinary progress from an overdue/stalled worker, but must keep polling because only the worker may persist terminal failure. It becomes `null` after admission reaches ready or failed. Compare against a server-synchronized clock: DB time owns enforcement, so host/browser clock skew can make a local countdown approximate.

While invoice admission is durably retrying `reader_setup_pending` or malformed/oversized Reader registry data, `status_message` is `"Reader wallet setup needed"`; clients should show that safe message and continue polling the existing task. Once observed, this reason remains sticky across unrelated transient retries until admission becomes ready or failed. Other states use `null`. Neither projection implies entitlement, invoice readiness, worker execution, or synthetic failure.

When the stored bundle carries a `client_reference`, this response and the submission response add:

```json
{
  "client_binding": {
    "client_reference": "<as submitted>",
    "pubky_lock_resource": "pubky<creator>/pub/app.locks/<lock_id>.json",
    "criterion_ids": ["criterion-1"]
  }
}
```

`criterion_ids` lists the submitted proofs' `criterion_id` values in submission order. A relying service accepts a `completed` task for its object only when all three match what it expects; an absent `client_binding` never matches. Bundles without a reference return no `client_binding` key at all, so their responses keep the shape earlier SDK releases parse. The route has no authentication beyond the `{ creator, bundle_id }` handle, whose one secret is the bundle ID, so lifecycle responses never include `reader_public_key`: a leaked bundle ID must not also name the reader. The stored reference is write-once; task updates never rewrite it.

Fixture: `locks-server/tests/fixtures/viewer_access/verification_task_handle_request.json`

### `POST /verification-task-completions`

Dev/test-only route that completes a verification task by public handle. It is not mounted in production mode and is separate from normal worker-owned completion.

Request fixture: `locks-server/tests/fixtures/viewer_access/verification_task_handle_request.json`

### `POST /access-credentials`

Issues a raw opaque bearer access credential after a verified entitlement exists.

Fixtures:

- Request: `locks-server/tests/fixtures/viewer_access/verification_task_handle_request.json`
- Response shape: `locks-server/tests/fixtures/viewer_access/access_credential_response_shape.json`

Request:

```json
{
  "creator": "pubkycreator123",
  "bundle_id": "<bundle_id>"
}
```

Response includes the raw credential exactly once. Polling routes never return credentials.

### `GET /priv-resources/content/<path>`

Proxy-reads one guarded resource from the content lock authorized by a bearer credential. The `<path>` segment is the same relative path used for upload; the server reconstructs `/priv/app.locks/content/<path>` and verifies that path is in the credential's content lock resource set before reading bytes.

Credentials are accepted only through:

```http
Authorization: Bearer <credential>
```

Successful response:

- status `200 OK`
- `Content-Type` is the locked resource descriptor `content_type`
- `Content-Length` is the returned byte length
- `ETag` is the verified resource hash quoted as an HTTP entity tag
- body is raw guarded resource bytes
- no JSON/base64 wrapping

Missing or malformed bearer credentials return `401 invalid_access_credential`. Unknown paths, deleted resources, or stale/reuploaded resources return opaque `404 guarded_resource_not_found`.

The old no-path `GET /priv-resources` route is removed and returns plain `404 Not Found` because it is not mounted.
