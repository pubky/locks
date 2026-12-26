use std::str::FromStr;

use locks_core::ids::{BundleId, CreatorPubky, PubkyLockResource};
use locks_core::lock_policy::{PaymentAssetV2, PaymentPolicyV2};
use locks_core::verification::{SUBMITTED_PROOF_BUNDLE_V2_VERSION, SubmittedProofBundleV2};
use locks_service::application::models::{
    BitcoinOutpointV2, PAYMENT_RECHECK_PERIOD, PaymentInvoiceState, PaymentProviderStatus,
    PaymentRailEvidenceV2, PaymentRequestStateV2, PaymentRootState, PaymentSampleStatusV2,
    PaymentSampleV2, PaymentStateV2, PaymentTaskSnapshotV1, UsdtArbitrumEvidenceV2,
    VerificationTerminalReason,
};
use locks_service::application::payment_v2_reducer::{
    recheck_payment_snapshot, reduce_payment_answer, reduce_payment_snapshot,
};
use time::macros::datetime;

const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
const READER: &str = "pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky";
const BUNDLE: &str = "000G40R40M30E209185GR38E1W";
const RESOURCE: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy/pub/app.locks/0000000000000000000000000000000000000000000000000000.json";
const ACCEPTED: time::OffsetDateTime = datetime!(2026-11-05 12:00:00 UTC);
const DEADLINE: time::OffsetDateTime = datetime!(2026-11-05 12:05:00 UTC);

fn creator() -> CreatorPubky {
    CreatorPubky::from_str(CREATOR).unwrap()
}
fn reader() -> CreatorPubky {
    CreatorPubky::from_str(READER).unwrap()
}
fn bundle() -> BundleId {
    BundleId::from_str(BUNDLE).unwrap()
}
fn resource() -> PubkyLockResource {
    PubkyLockResource::from_str(RESOURCE).unwrap()
}

fn snapshot(threshold: u8) -> PaymentTaskSnapshotV1 {
    let submitted = SubmittedProofBundleV2 {
        version: SUBMITTED_PROOF_BUNDLE_V2_VERSION,
        bundle_id: bundle(),
        pubky_lock_resource: resource(),
        reader_pubky: Some(reader()),
    };
    PaymentTaskSnapshotV1::new(
        submitted,
        [0; 32],
        PaymentPolicyV2 {
            recipient_pubky: creator(),
            amount: "50000".to_owned(),
            asset: "BTC".to_owned(),
            minimum_confirmations: threshold,
        },
        ACCEPTED,
        300,
    )
    .unwrap()
}

fn sample(observed_at: time::OffsetDateTime, confirmations: u8) -> PaymentSampleV2 {
    PaymentSampleV2 {
        observed_at,
        status: if confirmations == 0 {
            PaymentSampleStatusV2::Detected
        } else {
            PaymentSampleStatusV2::Confirmed
        },
        outpoint: Some(BitcoinOutpointV2 {
            txid: "ab".repeat(32),
            vout: 1,
        }),
        confirmations,
        amount_matched: true,
    }
}

fn status(
    request_state: PaymentRequestStateV2,
    payment_state: PaymentStateV2,
    first: Option<PaymentSampleV2>,
) -> PaymentProviderStatus {
    PaymentProviderStatus {
        creator: creator(),
        bundle_id: bundle(),
        request_state,
        payment_state,
        invoice_created_at: ACCEPTED + time::Duration::seconds(1),
        proposal_expires_at: ACCEPTED + time::Duration::seconds(60),
        deadline: DEADLINE,
        asset: PaymentAssetV2::Btc,
        minimum_confirmations: 1,
        current_sample: first.clone(),
        first_threshold_satisfied: first,
        bitcoin: None,
        usdt_arbitrum: None,
    }
}

fn usdt_snapshot(evidence: Option<UsdtArbitrumEvidenceV2>) -> PaymentTaskSnapshotV1 {
    let mut state = snapshot(6);
    state.payment.asset = PaymentAssetV2::Usdt;
    state.payment.amount = "5000001".to_owned();
    state.payment.amount_units = 5_000_001;
    state.invoice = PaymentInvoiceState::Created {
        invoice_created_at: ACCEPTED + time::Duration::seconds(1),
        proposal_expires_at: ACCEPTED + time::Duration::seconds(60),
    };
    state.provider_status = Some(PaymentProviderStatus {
        creator: creator(),
        bundle_id: bundle(),
        request_state: PaymentRequestStateV2::Accepted,
        payment_state: PaymentStateV2::Confirmed,
        invoice_created_at: ACCEPTED + time::Duration::seconds(1),
        proposal_expires_at: ACCEPTED + time::Duration::seconds(60),
        deadline: DEADLINE,
        asset: PaymentAssetV2::Usdt,
        minimum_confirmations: 6,
        current_sample: None,
        first_threshold_satisfied: None,
        bitcoin: None,
        usdt_arbitrum: evidence,
    });
    state
}

#[test]
fn verified_usdt_inclusion_qualifies_without_bitcoin_confirmation_threshold() {
    let mut state = usdt_snapshot(Some(UsdtArbitrumEvidenceV2 {
        confirmations: 1,
        amount_matched: true,
        paid_on_time: true,
        finalized: false,
    }));
    let bitcoin_offer = sample(ACCEPTED + time::Duration::seconds(2), 6);
    let status = state.provider_status.as_mut().unwrap();
    status.current_sample = Some(bitcoin_offer.clone());
    status.first_threshold_satisfied = Some(bitcoin_offer);

    reduce_payment_snapshot(&mut state, ACCEPTED + time::Duration::seconds(30)).unwrap();
    assert_eq!(state.root, PaymentRootState::Satisfied);
}

#[test]
fn usdt_requires_confirmed_aggregate_payment_state_before_qualification() {
    for (payment_state, expected) in [
        (PaymentStateV2::Undetected, PaymentRootState::Pending),
        (PaymentStateV2::Detected, PaymentRootState::Pending),
        (
            PaymentStateV2::Expired,
            PaymentRootState::Expired(VerificationTerminalReason::PaymentDeadlineExpired),
        ),
    ] {
        let mut state = usdt_snapshot(Some(UsdtArbitrumEvidenceV2 {
            confirmations: 1,
            amount_matched: true,
            paid_on_time: true,
            finalized: false,
        }));
        state.provider_status.as_mut().unwrap().payment_state = payment_state;

        reduce_payment_snapshot(&mut state, ACCEPTED + time::Duration::seconds(30)).unwrap();
        assert_eq!(state.root, expected);
    }
}

#[test]
fn usdt_does_not_qualify_from_bitcoin_offer_or_incomplete_arbitrum_evidence() {
    let cases = [
        None,
        Some(UsdtArbitrumEvidenceV2 {
            confirmations: 0,
            amount_matched: true,
            paid_on_time: true,
            finalized: false,
        }),
        Some(UsdtArbitrumEvidenceV2 {
            confirmations: 1,
            amount_matched: false,
            paid_on_time: true,
            finalized: false,
        }),
        Some(UsdtArbitrumEvidenceV2 {
            confirmations: 1,
            amount_matched: true,
            paid_on_time: false,
            finalized: false,
        }),
    ];
    for evidence in cases {
        let mut state = usdt_snapshot(evidence);
        state.provider_status.as_mut().unwrap().bitcoin = Some(PaymentRailEvidenceV2 {
            confirmations: 6,
            amount_matched: true,
            paid_on_time: true,
        });

        reduce_payment_snapshot(&mut state, ACCEPTED + time::Duration::seconds(30)).unwrap();
        assert_eq!(state.root, PaymentRootState::Pending);
    }
}

#[test]
fn exact_deadline_threshold_evidence_is_sticky_across_current_reorg() {
    let mut state = snapshot(1);
    state
        .apply_create_response(
            ACCEPTED + time::Duration::seconds(1),
            ACCEPTED + time::Duration::seconds(60),
            DEADLINE,
        )
        .unwrap();
    let first = sample(DEADLINE, 1);
    state
        .apply_status(status(
            PaymentRequestStateV2::Accepted,
            PaymentStateV2::Confirmed,
            Some(first.clone()),
        ))
        .unwrap();
    reduce_payment_snapshot(&mut state, DEADLINE + time::Duration::seconds(30)).unwrap();
    assert_eq!(state.root, PaymentRootState::Satisfied);

    let mut regressed = state.clone();
    regressed.provider_status.as_mut().unwrap().current_sample = None;
    regressed.validate_progress_from(&state).unwrap();
    assert_eq!(
        regressed.provider_status.unwrap().first_threshold_satisfied,
        Some(first)
    );
}

#[test]
fn reducer_preserves_business_expiry_and_conflict_vocabulary() {
    for (request_state, payment_state, expected) in [
        (
            PaymentRequestStateV2::Rejected,
            PaymentStateV2::Undetected,
            PaymentRootState::Expired(VerificationTerminalReason::PaymentRequestRejected),
        ),
        (
            PaymentRequestStateV2::Canceled,
            PaymentStateV2::Undetected,
            PaymentRootState::Expired(VerificationTerminalReason::PaymentRequestCanceled),
        ),
        (
            PaymentRequestStateV2::ProposalExpired,
            PaymentStateV2::Undetected,
            PaymentRootState::Expired(VerificationTerminalReason::ProposalExpired),
        ),
        (
            PaymentRequestStateV2::Accepted,
            PaymentStateV2::Expired,
            PaymentRootState::Expired(VerificationTerminalReason::PaymentDeadlineExpired),
        ),
        (
            PaymentRequestStateV2::InvalidConflict,
            PaymentStateV2::Undetected,
            PaymentRootState::Failed(VerificationTerminalReason::VerificationConflict),
        ),
    ] {
        let mut state = snapshot(1);
        state.invoice = PaymentInvoiceState::Created {
            invoice_created_at: ACCEPTED + time::Duration::seconds(1),
            proposal_expires_at: ACCEPTED + time::Duration::seconds(60),
        };
        state.provider_status = Some(status(request_state, payment_state, None));
        reduce_payment_snapshot(&mut state, ACCEPTED + time::Duration::seconds(90)).unwrap();
        assert_eq!(state.root, expected);
    }
}

#[test]
fn unresolved_provider_work_fails_only_at_deadline() {
    let mut before = snapshot(1);
    reduce_payment_snapshot(&mut before, DEADLINE - time::Duration::microseconds(1)).unwrap();
    assert_eq!(before.root, PaymentRootState::Pending);

    reduce_payment_snapshot(&mut before, DEADLINE).unwrap();
    assert_eq!(
        before.root,
        PaymentRootState::Failed(VerificationTerminalReason::VerificationUnavailableByDeadline)
    );
}

#[test]
fn contradictory_first_evidence_fails_closed_and_cannot_mutate() {
    let mut state = snapshot(1);
    state.invoice = PaymentInvoiceState::Created {
        invoice_created_at: ACCEPTED + time::Duration::seconds(1),
        proposal_expires_at: ACCEPTED + time::Duration::seconds(60),
    };
    state.provider_status = Some(status(
        PaymentRequestStateV2::Proposed,
        PaymentStateV2::Confirmed,
        Some(sample(ACCEPTED + time::Duration::seconds(30), 1)),
    ));
    reduce_payment_snapshot(&mut state, ACCEPTED + time::Duration::seconds(31)).unwrap();
    assert_eq!(
        state.root,
        PaymentRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse)
    );

    let mut changed = state.clone();
    changed
        .provider_status
        .as_mut()
        .unwrap()
        .first_threshold_satisfied
        .as_mut()
        .unwrap()
        .outpoint
        .as_mut()
        .unwrap()
        .vout = 2;
    assert!(changed.validate_progress_from(&state).is_err());
}

#[test]
fn provider_evidence_before_invoice_is_rejected() {
    let mut state = snapshot(1);
    state
        .apply_create_response(
            ACCEPTED + time::Duration::seconds(1),
            ACCEPTED + time::Duration::seconds(60),
            DEADLINE,
        )
        .unwrap();
    let evidence = sample(ACCEPTED, 1);
    assert!(
        state
            .apply_status(status(
                PaymentRequestStateV2::Accepted,
                PaymentStateV2::Confirmed,
                Some(evidence),
            ))
            .is_err()
    );
}

#[test]
fn exact_admission_binding_survives_mutable_payment_progress() {
    let pristine = snapshot(1);
    let mut progressed = pristine.clone();
    progressed
        .apply_create_response(
            ACCEPTED + time::Duration::seconds(1),
            ACCEPTED + time::Duration::seconds(60),
            DEADLINE,
        )
        .unwrap();
    progressed.operational_failure_count = 1;
    progressed.operational_failure_total = 1;
    progressed.operational_first_failure_at = Some(ACCEPTED + time::Duration::seconds(2));
    progressed.operational_last_failure_at = Some(ACCEPTED + time::Duration::seconds(2));
    progressed.operational_last_category =
        Some(locks_service::application::models::PaymentOperationalErrorCategory::Transport);
    progressed.next_due_at = Some(ACCEPTED + time::Duration::seconds(3));
    progressed.validate().unwrap();

    assert!(progressed.has_same_admission_binding(&pristine));

    let mut changed = pristine;
    changed.payment.amount = "50001".to_owned();
    changed.payment.amount_units = 50_001;
    assert!(!progressed.has_same_admission_binding(&changed));
}

const UNAVAILABLE: PaymentRootState =
    PaymentRootState::Failed(VerificationTerminalReason::VerificationUnavailableByDeadline);

fn with_status(status: PaymentProviderStatus) -> PaymentTaskSnapshotV1 {
    let mut state = snapshot(1);
    state
        .apply_create_response(
            status.invoice_created_at,
            status.proposal_expires_at,
            status.deadline,
        )
        .unwrap();
    state.apply_status(status).unwrap();
    state
}

/// A payment that the provider has seen, but that does not have its confirmations yet.
fn detected(observed_at: time::OffsetDateTime, amount_matched: bool) -> PaymentProviderStatus {
    let mut status = status(
        PaymentRequestStateV2::Accepted,
        PaymentStateV2::Detected,
        None,
    );
    status.current_sample = Some(PaymentSampleV2 {
        amount_matched,
        ..sample(observed_at, 0)
    });
    status
}

fn ended(root: PaymentRootState) -> PaymentTaskSnapshotV1 {
    let mut state = with_status(status(
        PaymentRequestStateV2::Proposed,
        PaymentStateV2::Undetected,
        None,
    ));
    state.root = root;
    state
}

fn paid_at(observed_at: time::OffsetDateTime) -> PaymentProviderStatus {
    status(
        PaymentRequestStateV2::Accepted,
        PaymentStateV2::Confirmed,
        Some(sample(observed_at, 1)),
    )
}

#[test]
fn unanswered_proposal_stays_pending_until_the_deadline() {
    let mut state = ended(PaymentRootState::Pending);
    // The proposal has expired, but the provider has not said so.
    reduce_payment_answer(&mut state, DEADLINE - time::Duration::seconds(1)).unwrap();
    assert_eq!(state.root, PaymentRootState::Pending);
}

#[test]
fn undecided_answer_after_the_deadline_keeps_the_task_pending() {
    let undetected = |request_state| status(request_state, PaymentStateV2::Undetected, None);
    for answer in [
        undetected(PaymentRequestStateV2::Proposed),
        undetected(PaymentRequestStateV2::Accepted),
        detected(DEADLINE + time::Duration::seconds(1), true),
        detected(DEADLINE + time::Duration::seconds(1), false),
    ] {
        for now in [
            DEADLINE,
            DEADLINE + time::Duration::minutes(2),
            DEADLINE + PAYMENT_RECHECK_PERIOD - time::Duration::seconds(1),
        ] {
            let mut state = with_status(answer.clone());
            reduce_payment_answer(&mut state, now).unwrap();
            assert_eq!(state.root, PaymentRootState::Pending, "{answer:?} at {now}");
        }
        let mut state = with_status(answer);
        reduce_payment_answer(&mut state, DEADLINE + PAYMENT_RECHECK_PERIOD).unwrap();
        assert_eq!(state.root, UNAVAILABLE);
    }
}

#[test]
fn without_an_answer_only_a_fully_seen_payment_stays_pending_after_the_deadline() {
    let seen_at = DEADLINE - time::Duration::seconds(1);
    for (stored, expected) in [
        (detected(seen_at, true), PaymentRootState::Pending),
        (detected(seen_at, false), UNAVAILABLE),
        (
            status(
                PaymentRequestStateV2::Accepted,
                PaymentStateV2::Undetected,
                None,
            ),
            UNAVAILABLE,
        ),
        (
            status(
                PaymentRequestStateV2::Proposed,
                PaymentStateV2::Undetected,
                None,
            ),
            UNAVAILABLE,
        ),
    ] {
        let mut state = with_status(stored);
        reduce_payment_snapshot(&mut state, DEADLINE).unwrap();
        assert_eq!(state.root, expected);
    }
}

#[test]
fn usdt_transfer_seen_in_time_stays_pending_until_it_is_credited() {
    let transfer = UsdtArbitrumEvidenceV2 {
        confirmations: 0,
        amount_matched: true,
        paid_on_time: true,
        finalized: false,
    };
    for (paid_on_time, expected) in [(true, PaymentRootState::Pending), (false, UNAVAILABLE)] {
        let mut state = usdt_snapshot(Some(UsdtArbitrumEvidenceV2 {
            paid_on_time,
            ..transfer.clone()
        }));
        state.provider_status.as_mut().unwrap().payment_state = PaymentStateV2::Detected;
        reduce_payment_snapshot(&mut state, DEADLINE).unwrap();
        assert_eq!(state.root, expected);
    }
}

#[test]
fn provider_decision_after_the_deadline_ends_the_task() {
    for (request_state, payment_state, reason) in [
        (
            PaymentRequestStateV2::ProposalExpired,
            PaymentStateV2::Undetected,
            VerificationTerminalReason::ProposalExpired,
        ),
        (
            PaymentRequestStateV2::Accepted,
            PaymentStateV2::Expired,
            VerificationTerminalReason::PaymentDeadlineExpired,
        ),
    ] {
        let mut state = with_status(status(request_state, payment_state, None));
        reduce_payment_answer(&mut state, DEADLINE + time::Duration::minutes(2)).unwrap();
        assert_eq!(state.root, PaymentRootState::Expired(reason));
    }
}

#[test]
fn payment_made_by_the_deadline_counts_however_late_it_becomes_known() {
    for reason in [
        PaymentRootState::Expired(VerificationTerminalReason::ProposalExpired),
        PaymentRootState::Expired(VerificationTerminalReason::PaymentDeadlineExpired),
        UNAVAILABLE,
    ] {
        for paid in [DEADLINE - time::Duration::seconds(1), DEADLINE] {
            for known_after in [
                time::Duration::minutes(1),
                time::Duration::hours(1),
                time::Duration::days(2),
            ] {
                let current = ended(reason);
                let checked =
                    recheck_payment_snapshot(&current, paid_at(paid), DEADLINE + known_after)
                        .unwrap()
                        .expect("a payment in time completes the task");
                assert_eq!(checked.root, PaymentRootState::Satisfied);
                checked.validate_progress_from(&current).unwrap();
            }
        }
    }
}

#[test]
fn payment_made_after_the_deadline_never_counts() {
    let current = ended(PaymentRootState::Expired(
        VerificationTerminalReason::ProposalExpired,
    ));
    let now = DEADLINE + time::Duration::hours(1);
    let late = DEADLINE + time::Duration::seconds(1);

    assert!(recheck_payment_snapshot(&current, paid_at(late), now).is_err());
    for answer in [
        status(
            PaymentRequestStateV2::Accepted,
            PaymentStateV2::Expired,
            None,
        ),
        detected(late, true),
    ] {
        assert_eq!(
            recheck_payment_snapshot(&current, answer, now).unwrap(),
            None
        );
    }
}

#[test]
fn payment_is_found_although_the_invoice_response_was_lost() {
    let mut current = snapshot(1);
    current.root = UNAVAILABLE;
    let checked = recheck_payment_snapshot(
        &current,
        paid_at(DEADLINE),
        DEADLINE + time::Duration::minutes(1),
    )
    .unwrap()
    .unwrap();
    assert_eq!(checked.root, PaymentRootState::Satisfied);
    assert!(matches!(
        checked.invoice,
        PaymentInvoiceState::Created { .. }
    ));
}

#[test]
fn payment_that_disappeared_at_the_deadline_still_counts_when_it_is_back() {
    let paid = paid_at(DEADLINE);
    let evidence = paid.first_threshold_satisfied.clone();
    let now = DEADLINE + time::Duration::minutes(3);
    for (request_state, evidence, expected) in [
        (
            PaymentRequestStateV2::ProposalExpired,
            evidence.clone(),
            PaymentRootState::Expired(VerificationTerminalReason::ProposalExpired),
        ),
        (
            PaymentRequestStateV2::Accepted,
            evidence,
            PaymentRootState::Expired(VerificationTerminalReason::PaymentDeadlineExpired),
        ),
        (
            PaymentRequestStateV2::Proposed,
            None,
            PaymentRootState::Failed(VerificationTerminalReason::VerificationUnavailableByDeadline),
        ),
    ] {
        let mut state = with_status(status(request_state, PaymentStateV2::Expired, evidence));
        reduce_payment_answer(&mut state, now).unwrap();
        assert_eq!(state.root, expected);

        let checked = recheck_payment_snapshot(&state, paid.clone(), now)
            .unwrap()
            .expect("the payment is back");
        assert_eq!(checked.root, PaymentRootState::Satisfied);
        checked.validate_progress_from(&state).unwrap();
    }
}

#[test]
fn only_a_task_that_ran_out_of_time_can_still_be_paid() {
    for root in [
        PaymentRootState::Expired(VerificationTerminalReason::PaymentRequestRejected),
        PaymentRootState::Expired(VerificationTerminalReason::PaymentRequestCanceled),
        PaymentRootState::Expired(VerificationTerminalReason::ContentLockDeleted),
        PaymentRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse),
        PaymentRootState::Failed(VerificationTerminalReason::VerificationConflict),
    ] {
        let current = ended(root);
        let now = DEADLINE + time::Duration::minutes(1);
        assert_eq!(
            recheck_payment_snapshot(&current, paid_at(DEADLINE), now).unwrap(),
            None
        );
        let mut changed = current.clone();
        changed.apply_status(paid_at(DEADLINE)).unwrap();
        changed.root = PaymentRootState::Satisfied;
        assert!(changed.validate_progress_from(&current).is_err());
    }
}

#[test]
fn task_that_ran_out_of_time_can_only_change_to_satisfied() {
    let current = ended(PaymentRootState::Expired(
        VerificationTerminalReason::ProposalExpired,
    ));
    for root in [
        PaymentRootState::Pending,
        PaymentRootState::Expired(VerificationTerminalReason::PaymentDeadlineExpired),
        UNAVAILABLE,
    ] {
        let mut changed = current.clone();
        changed.root = root;
        assert!(changed.validate_progress_from(&current).is_err());
    }
}
