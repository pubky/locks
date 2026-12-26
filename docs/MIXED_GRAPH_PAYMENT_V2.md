# Mixed Graph + Payment V2

Mixed Content Lock v2 combines one graph policy with one Paykit payment policy. It is an acceleration lane, not debt forgiveness:

1. Locks durably admits or exact-replays payment obligation before evaluator work.
2. A Locks-local Reader session derives Reader server-side; folded auth remains the explicit compatibility fallback. Mixed submissions MUST omit wire `reader_pubky`.
3. Each evaluation wave keeps payment evidence live and eligible. Payment unavailability, conflict, ineligibility, or expiry blocks Graph bypass.
4. Timely qualifying payment evidence **or** Graph success paired with same-wave eligible payment evidence can satisfy the lock. BTC eligibility retains its `minimum_confirmations = 0` rule. USDT requires amount-matched, on-time verified Arbitrum inclusion; denomination, offered BTC conversion, and Bitcoin thresholds cannot qualify USDT. Accepted request state alone is never enough. Graph success never cancels, erases, or forgives payment.
5. Canonical `satisfied_by` values are `payment`, `zero_conf_graph`, or `[payment, zero_conf_graph]` in that order.

## Lifecycle

Mixed tasks use one deadline, revision, claim lease, CAS transition stream, publication fence, and immutable entitlement payload. Public states are `pending`, `in_progress`, `publishing_entitlement`, `completed`, `expired`, and `failed`.

The Graph condition must be true by the deadline, and Locks does not ask Nexus after it. The payment part follows the [payment-only rules](PAYMENT_ONLY_V2.md#admission-provider-and-deadline-behavior): the task stays `pending` while the provider has not decided whether it was paid in time.

After that, terminal precedence is:

1. payment rejected/canceled/proposal-expired/deadline-expired -> `expired`;
2. payment conflict/invalid response -> `failed`;
3. payment or Graph dependency unavailable -> `failed/verification_unavailable_by_deadline`;
4. Graph invalid response -> `failed/invalid_verifier_response`;
5. Graph false -> `expired/graph_condition_not_observed_by_deadline`.

First timely payment threshold and first true Graph observations are sticky audit evidence. Current provider status remains authoritative for payment eligibility. Payments made and Graph conditions met after the deadline are ignored.

Tasks that ended with `proposal_expired`, `payment_deadline_expired`, `verification_unavailable_by_deadline`, or `graph_condition_not_observed_by_deadline` keep their public status, but Locks checks their payment until seven days and one hour after the deadline. If the provider then reports qualifying evidence from before the deadline, the task moves through `publishing_entitlement` to `completed`, exactly once. If the Graph condition was met by the deadline as well, `satisfied_by` names both, unless the payment has lost its current sample.

## Public API

Viewer:

- `POST /proof-bundles` with a Reader bearer and exact bound browser Origin directly admits mixed v2 with immutable session-derived Reader.
- `POST /proof-bundles` without Authorization starts folded auth; `POST /proof-bundles/auth-status` polls it. Current child/delegated grants require this fallback because direct Custom PoP supports direct grants only.
- `POST /verification-task-lookups` reads lifecycle by Creator + bundle ID.
- `POST /access-credentials` requires the matching Reader bearer for session-admitted tasks or the exact accepted folded-auth state bearer for fallback tasks. A failed Reader bearer never downgrades to folded lookup.

Creator:

- `POST /creator/verification-evidence` returns closed `mode: "mixed"` evidence with both `graph` and `payment` blocks.

Exact replay returns stored state without Paykit or Nexus calls. Changed mode, lock hash, graph policy, payment policy, or bundle binding conflicts.

Rust SDK exposes Reader-session and folded-fallback forms of `submit_mixed_proof_bundle` and credential issuance, plus `lookup_mixed_verification_task`, `parse_mixed_lifecycle_response`, and `parse_mixed_verification_evidence_response`. JS/WASM exposes the same negotiated Reader-session path plus `submitMixedProofBundle`, `pollMixedFoldedAuth`, and `lookupMixedVerificationTask`; `verificationEvidence` dispatches its closed parser by `mode`.

## Deletion

Mixed tasks are provider-v2 deletion obligations.

Graceful deletion freezes exact mixed, Graph, and payment evidence; completes provider drain/reconciliation before final credentials; then terminalizes unpublished work as `expired/content_lock_deleted` without rewriting roots. Completed payload is immutable. After purge, lookup returns not found.

Force deletion makes no Paykit or Nexus calls. It preserves completed work, blocks deferred publication, terminalizes unpublished work as `expired/content_lock_deleted`, preserves roots, and retains permanent replay fencing.

## Runtime dependencies

Paykit Server must support immutable BTC/USDT provider-v2 create/status/drain contract (approved commit `d2e1b55cbef5e705b0c11e6c7741598fce1158f9`). Nexus uses signed Locks HTTP client rules already documented for Graph Stage 1. Missing Nexus does not strand payment-satisfiable mixed tasks; it records Graph dependency unavailability. Missing Paykit prevents mixed admission.

## Verification

Migration `0033_mixed_graph_payment_v2.sql` is additive. Existing graph/payment/v1 snapshots and migrations `0001..0032` remain unchanged. Required release evidence includes fresh PostgreSQL 16 migration, populated `0032 -> 0033`, memory/PostgreSQL parity, worker/API/SDK tests, and protocol-real mixed Compose twice with restart/replay checks.
