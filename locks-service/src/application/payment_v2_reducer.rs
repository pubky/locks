use crate::application::models::{
    PAYMENT_RECHECK_PERIOD, PaymentInvoiceState, PaymentProviderStatus, PaymentRequestStateV2,
    PaymentRootState, PaymentStateV2, PaymentTaskSnapshotV1, VerificationTerminalReason,
};
use time::OffsetDateTime;

/// Evaluates what is stored about a payment, without a new answer from the provider.
pub fn reduce_payment_snapshot(
    snapshot: &mut PaymentTaskSnapshotV1,
    now: OffsetDateTime,
) -> Result<(), String> {
    reduce(snapshot, now, false)
}

/// Evaluates a payment whose provider status was just received.
///
/// After the deadline the provider decides whether the payment was made in time. The task stays
/// pending until it has, but no longer than payments are checked after the deadline.
pub fn reduce_payment_answer(
    snapshot: &mut PaymentTaskSnapshotV1,
    now: OffsetDateTime,
) -> Result<(), String> {
    reduce(snapshot, now, true)
}

/// Returns the satisfied snapshot of a task that ran out of time if `status` shows that it was paid
/// by its deadline after all.
pub fn recheck_payment_snapshot(
    ended: &PaymentTaskSnapshotV1,
    status: PaymentProviderStatus,
    now: OffsetDateTime,
) -> Result<Option<PaymentTaskSnapshotV1>, String> {
    if !ended.root.is_out_of_time() {
        return Ok(None);
    }
    let mut snapshot = ended.clone();
    snapshot.root = PaymentRootState::Pending;
    if snapshot.invoice == PaymentInvoiceState::Pending {
        // The provider created the invoice, but its response never arrived.
        snapshot.apply_create_response(
            status.invoice_created_at,
            status.proposal_expires_at,
            status.deadline,
        )?;
    }
    snapshot.apply_status(status)?;
    reduce_payment_answer(&mut snapshot, now)?;
    Ok((snapshot.root == PaymentRootState::Satisfied).then_some(snapshot))
}

fn reduce(
    snapshot: &mut PaymentTaskSnapshotV1,
    now: OffsetDateTime,
    just_received: bool,
) -> Result<(), String> {
    snapshot.validate()?;
    if snapshot.root != PaymentRootState::Pending {
        return Ok(());
    }

    let Some(status) = snapshot.provider_status.as_ref() else {
        if now >= snapshot.deadline_at {
            snapshot.root = PaymentRootState::Failed(
                VerificationTerminalReason::VerificationUnavailableByDeadline,
            );
        }
        snapshot.validate()?;
        return Ok(());
    };

    let out_of_time = now >= snapshot.deadline_at
        && !(status.is_undecided(just_received)
            && now < snapshot.deadline_at + PAYMENT_RECHECK_PERIOD);
    let has_qualifying_evidence = status.has_qualifying_evidence();
    let accepted_state = matches!(
        status.request_state,
        PaymentRequestStateV2::Accepted
            | PaymentRequestStateV2::ProofSubmitted
            | PaymentRequestStateV2::ActiveRecurring
    );

    // A payment that has disappeared again leaves its evidence. It can still come back.
    let has_disappeared = status.request_state == PaymentRequestStateV2::ProposalExpired;
    snapshot.root = if has_qualifying_evidence && !has_disappeared {
        if accepted_state {
            PaymentRootState::Satisfied
        } else {
            PaymentRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse)
        }
    } else {
        match (status.request_state, status.payment_state) {
            (PaymentRequestStateV2::Rejected, _) => {
                PaymentRootState::Expired(VerificationTerminalReason::PaymentRequestRejected)
            }
            (PaymentRequestStateV2::Canceled, _) => {
                PaymentRootState::Expired(VerificationTerminalReason::PaymentRequestCanceled)
            }
            (PaymentRequestStateV2::ProposalExpired, _) => {
                PaymentRootState::Expired(VerificationTerminalReason::ProposalExpired)
            }
            (
                PaymentRequestStateV2::Accepted
                | PaymentRequestStateV2::ProofSubmitted
                | PaymentRequestStateV2::ActiveRecurring,
                PaymentStateV2::Expired,
            ) => PaymentRootState::Expired(VerificationTerminalReason::PaymentDeadlineExpired),
            (PaymentRequestStateV2::InvalidConflict, _) => {
                PaymentRootState::Failed(VerificationTerminalReason::VerificationConflict)
            }
            (PaymentRequestStateV2::RecoveryRequired, _)
            | (
                PaymentRequestStateV2::Proposed,
                PaymentStateV2::Undetected | PaymentStateV2::Expired,
            )
            | (
                PaymentRequestStateV2::Accepted
                | PaymentRequestStateV2::ProofSubmitted
                | PaymentRequestStateV2::ActiveRecurring,
                PaymentStateV2::Undetected | PaymentStateV2::Detected | PaymentStateV2::Confirmed,
            ) => {
                if out_of_time {
                    PaymentRootState::Failed(
                        VerificationTerminalReason::VerificationUnavailableByDeadline,
                    )
                } else {
                    PaymentRootState::Pending
                }
            }
            _ => PaymentRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse),
        }
    };

    snapshot.validate()
}
