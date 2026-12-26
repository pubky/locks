# Payment-only Content Lock v2

Payment-only v2 supports one BTC or USDT payment policy without Graph predicates. Mixed Graph+payment behavior is documented in [`MIXED_GRAPH_PAYMENT_V2.md`](MIXED_GRAPH_PAYMENT_V2.md).

## Closed policy and submission shapes

Content Lock v2 payment mode contains exactly one `payment` object and no `graph` object:

```json
{
  "payment": {
    "recipient_pubky": "<content creator Pubky>",
    "amount": "50000",
    "asset": "BTC",
    "minimum_confirmations": 1
  },
  "verification_window_seconds": 300
}
```

Rules:

- `asset` is exactly uppercase `BTC` or `USDT`; lowercase, `USD`, and unknown values are rejected.
- `amount` is a non-zero unsigned 64-bit decimal string. BTC uses satoshis; USDT uses millionths. The exact decimal lexeme is preserved.
- `recipient_pubky` equals Content Lock creator.
- `minimum_confirmations` is `0..=6`.
- `verification_window_seconds` is `60..=604800`.
- Submitted Proof Bundle v2 carries `reader_pubky`; it carries no payment proof payload.

## Viewer flow

JS/WASM exposes payment-specific methods so callers cannot accidentally select Graph response parsing:

```js
const lifecycle = await locks.viewer.submitPaymentProofBundle({
  version: 2,
  bundle_id,
  pubky_lock_resource,
  reader_pubky,
});

const current = await locks.viewer.lookupPaymentVerificationTask(
  new VerificationTaskHandleOptions(creator, bundle_id),
);
```

Rust callers use `ViewerLocks::submit_payment_proof_bundle`, `ViewerLocks::lookup_payment_verification_task`, and `ViewerLocks::parse_payment_lifecycle_response`.

Both methods use existing public routes:

- `POST /proof-bundles` with `{ "submitted_proof_bundle": ... }`
- `POST /verification-task-lookups` with `{ "creator", "bundle_id" }`

Lifecycle responses use existing `pending | in_progress | publishing_entitlement | completed | failed | expired` vocabulary. `publishing_entitlement` remains retryable until durable publication completes. Payment terminal reasons are closed to payment outcomes. Parsers ignore additive viewer-safe fields but reject known secret-bearing fields.

## Admission, provider, and deadline behavior

Locks classifies exact replay or conflict before mutable lock lookup. New admission atomically persists immutable snapshot, `evaluator_mode = payment`, and Locks-owned deadline before outbound I/O. Provider calls use signed canonical JSON:

- `POST /v2/invoices`
- `POST /v2/invoices/status`

Locks creates an invoice only while `now < deadline`, but keeps asking for its status afterwards, because a payment made by the deadline counts whenever it becomes known. BTC provider evidence with `observed_at == deadline` is timely even when response arrives later. BTC `current_sample` can decrease or disappear after reorg; first threshold-satisfying evidence is immutable. If the provider reports an expired proposal or payment next to that evidence, the payment has disappeared again and doesn't satisfy the lock unless it comes back. USDT satisfaction instead requires amount-matched, on-time verified Arbitrum inclusion with at least one Arbitrum confirmation. BTC confirmation thresholds are never compared with USDT confirmation counts. A USDT denomination, aggregate payment state, or offered BTC conversion is not USDT payment evidence.

HTTP `400`, `401`, `403`, or malformed success data terminalize as `invalid_verifier_response`; `409` terminalizes as `verification_conflict`. `404`, `429`, `5xx`, and transport failures are retried. Proposal expiry is distinct from Locks verification deadline.

At the deadline:

- A task stays `pending` while the provider has not decided whether it was paid in time. That is the case until the provider answers with an expired proposal or payment, and while a full payment that it saw in time waits for confirmations.
- Without an answer that leaves the payment open, the task ends as `failed/verification_unavailable_by_deadline`.
- An unpaid task ends as `expired/proposal_expired` or `expired/payment_deadline_expired` when the provider says so, normally within three minutes.

Locks keeps checking tasks that ended with one of these three reasons, from about once a minute down to once an hour, until seven days and one hour after the deadline. Their public status does not change meanwhile, so a reader can start a new purchase at once. If the provider then reports qualifying evidence from before the deadline, the task moves through `publishing_entitlement` to `completed`, exactly once. A payment made after the deadline never satisfies the lock. Tasks that ended as rejected, canceled, conflicting, or invalid are never checked again, and neither are those of deleted locks. A task that is still `pending` seven days and one hour after its deadline ends.

Payment task claims, retries, snapshot writes, and publication use revision/lease fencing. Satisfied entitlement publication is durable and restart-safe. Graph-only v2 and payment v1 stay in separate evaluator lanes.

## Provider-v2 deletion

Graceful deletion requires compatible Paykit Server provider-v2 support. Locks freezes exact payment evaluator facts, posts/replays `/payment-request-drains`, then reconciles provider-v2 invoices only after drain acknowledgment and completion. Reconciliation uses exact `/v2/invoices` replay plus `/v2/invoices/status`; it preserves frozen asset and rail-native amount and never creates a fresh invoice or uses legacy payment status. Live provider status defers deletion. Conflict plus status `404` proves absence; conflict plus a found invoice, changed binding/timestamps, malformed success, or changed Paykit authority fails closed.

Deletion cutoff blocks unpublished entitlement effects. Completed published entitlement payloads remain unchanged. Graceful purge replays `/payment-request-drain-cleanups` with durable cleanup token under live deletion claim before operational state is removed; lost responses are safe to replay. Force deletion makes no provider call, abandons provider obligation, terminalizes unpublished task as `expired/content_lock_deleted`, preserves completed task, and leaves permanent same-resource task/publication fences. External invoice may remain active after force.

Paykit Server rc3 also keeps its provider-v2 creation fence permanently after graceful cleanup.
The same canonical lock resource may replay its exact old invoice, but cannot create a fresh invoice.
Publish under a new Lock ID instead; Locks has no provider-fence reset.

## Runtime and verification

Payment-only v2 reuses existing `[paykit]` server URL and Lock Server signing key. V2 threshold comes from immutable lock policy; existing `[paykit].minimum_confirmations` remains v1-only.

Migration `0031_payment_only_v2.sql` adds explicit `graph | payment` evaluator mode plus payment snapshot constraints/indexes. Run DB-backed tests against PostgreSQL 16.

Generated browser package verification:

```bash
npm --prefix locks-sdk/bindings/js run test
npm --prefix locks-sdk/bindings/js pack --dry-run
```

Repository verification:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace --all-targets
RUSTDOCFLAGS='-D warnings' cargo doc --workspace --no-deps
```

Deterministic provider-v2/PostgreSQL flow: [`PAYMENT_ONLY_V2_COMPOSE_E2E.md`](PAYMENT_ONLY_V2_COMPOSE_E2E.md).
