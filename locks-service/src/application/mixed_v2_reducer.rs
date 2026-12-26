use locks_core::verification::SatisfiedByV2;
use time::OffsetDateTime;

use crate::application::graph0conf_reducer::reduce_graph_snapshot;
use crate::application::models::{
    GraphDeadlineResult, GraphRootState, MixedRootState, MixedTaskSnapshotV1,
    PAYMENT_RECHECK_PERIOD, PaymentInvoiceState, PaymentProviderStatus, PaymentRequestStateV2,
    PaymentRootState, PaymentStateV2, VerificationTerminalReason,
};

/// Evaluates what is stored about a purchase, without a new answer from the payment provider.
pub fn reduce_mixed_snapshot(
    snapshot: &mut MixedTaskSnapshotV1,
    now: OffsetDateTime,
) -> Result<(), String> {
    reduce(snapshot, now, false)
}

/// Evaluates a purchase whose provider status was just received.
///
/// After the deadline the provider decides whether the payment was made in time. The task stays
/// pending until it has, but no longer than payments are checked after the deadline. The graph
/// condition keeps its deadline.
pub fn reduce_mixed_answer(
    snapshot: &mut MixedTaskSnapshotV1,
    now: OffsetDateTime,
) -> Result<(), String> {
    reduce(snapshot, now, true)
}

/// Returns the satisfied snapshot of a task that ran out of time if `status` shows that it was paid
/// by its deadline after all.
pub fn recheck_mixed_snapshot(
    ended: &MixedTaskSnapshotV1,
    status: PaymentProviderStatus,
    now: OffsetDateTime,
) -> Result<Option<MixedTaskSnapshotV1>, String> {
    if !ended.root.is_out_of_time() {
        return Ok(None);
    }
    let mut snapshot = ended.clone();
    snapshot.root = MixedRootState::Pending;
    if snapshot.payment.invoice == PaymentInvoiceState::Pending {
        // The provider created the invoice, but its response never arrived.
        snapshot.apply_create_response(
            status.invoice_created_at,
            status.proposal_expires_at,
            status.deadline,
        )?;
    }
    snapshot.apply_payment_status(status)?;
    reduce_mixed_answer(&mut snapshot, now)?;
    Ok((snapshot.root == MixedRootState::Satisfied).then_some(snapshot))
}

fn reduce(
    snapshot: &mut MixedTaskSnapshotV1,
    now: OffsetDateTime,
    just_received: bool,
) -> Result<(), String> {
    snapshot.validate()?;
    if snapshot.root != MixedRootState::Pending {
        return Ok(());
    }

    let current = snapshot.clone();
    let Some(status) = snapshot.payment.provider_status.as_ref() else {
        if now >= snapshot.deadline_at {
            snapshot.root = MixedRootState::Failed(
                VerificationTerminalReason::VerificationUnavailableByDeadline,
            );
        }
        snapshot.validate_progress_from(&current)?;
        return Ok(());
    };

    let eligible = matches!(
        status.request_state,
        PaymentRequestStateV2::Accepted
            | PaymentRequestStateV2::ProofSubmitted
            | PaymentRequestStateV2::ActiveRecurring
    );
    let out_of_time = now >= snapshot.deadline_at
        && !(status.is_undecided(just_received)
            && now < snapshot.deadline_at + PAYMENT_RECHECK_PERIOD);
    let has_threshold = status.has_qualifying_evidence();
    let zero_conf_eligible = status.is_zero_conf_eligible();

    // A payment that has disappeared again leaves its evidence. It can still come back.
    let has_disappeared = status.request_state == PaymentRequestStateV2::ProposalExpired;
    if has_threshold && !eligible && !has_disappeared {
        snapshot.root = MixedRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse);
        snapshot.validate_progress_from(&current)?;
        return Ok(());
    }

    snapshot.root = match (status.request_state, status.payment_state) {
        (PaymentRequestStateV2::Rejected, _) => {
            MixedRootState::Expired(VerificationTerminalReason::PaymentRequestRejected)
        }
        (PaymentRequestStateV2::Canceled, _) => {
            MixedRootState::Expired(VerificationTerminalReason::PaymentRequestCanceled)
        }
        (PaymentRequestStateV2::ProposalExpired, _) => {
            MixedRootState::Expired(VerificationTerminalReason::ProposalExpired)
        }
        (PaymentRequestStateV2::InvalidConflict, _) => {
            MixedRootState::Failed(VerificationTerminalReason::VerificationConflict)
        }
        (
            PaymentRequestStateV2::Accepted
            | PaymentRequestStateV2::ProofSubmitted
            | PaymentRequestStateV2::ActiveRecurring,
            PaymentStateV2::Expired,
        ) => MixedRootState::Expired(VerificationTerminalReason::PaymentDeadlineExpired),
        _ => MixedRootState::Pending,
    };
    if snapshot.root != MixedRootState::Pending {
        snapshot.validate_progress_from(&current)?;
        return Ok(());
    }

    if !eligible {
        if out_of_time {
            snapshot.root = MixedRootState::Failed(
                VerificationTerminalReason::VerificationUnavailableByDeadline,
            );
        }
        snapshot.validate_progress_from(&current)?;
        return Ok(());
    }

    let mut payment = snapshot.payment_snapshot()?;
    payment.root = if has_threshold {
        PaymentRootState::Satisfied
    } else {
        PaymentRootState::Pending
    };
    snapshot.replace_payment_snapshot(payment);

    let mut graph = snapshot.graph_snapshot()?;
    reduce_graph_snapshot(&mut graph, now)?;
    snapshot.replace_graph_snapshot(graph);

    let graph_satisfied = snapshot.graph.root == GraphRootState::Satisfied;
    let graph_zero_conf_satisfied = graph_satisfied && zero_conf_eligible;
    if has_threshold || graph_zero_conf_satisfied {
        snapshot.root = MixedRootState::Satisfied;
        snapshot.satisfied_by = match (has_threshold, graph_zero_conf_satisfied) {
            (true, true) => vec![SatisfiedByV2::Payment, SatisfiedByV2::ZeroConfGraph],
            (true, false) => vec![SatisfiedByV2::Payment],
            (false, true) => vec![SatisfiedByV2::ZeroConfGraph],
            (false, false) => unreachable!(),
        };
    } else if out_of_time {
        snapshot.root = if snapshot.payment.operational_failure_count > 0 {
            MixedRootState::Failed(VerificationTerminalReason::VerificationUnavailableByDeadline)
        } else {
            match snapshot.graph.root {
                GraphRootState::FailedInvalidResponse => {
                    MixedRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse)
                }
                GraphRootState::Expired(GraphDeadlineResult::False) => MixedRootState::Expired(
                    VerificationTerminalReason::GraphConditionNotObservedByDeadline,
                ),
                GraphRootState::Expired(GraphDeadlineResult::DependencyUnavailable) => {
                    MixedRootState::Failed(
                        VerificationTerminalReason::VerificationUnavailableByDeadline,
                    )
                }
                GraphRootState::Pending | GraphRootState::Satisfied => MixedRootState::Failed(
                    VerificationTerminalReason::VerificationUnavailableByDeadline,
                ),
            }
        };
    }

    snapshot.validate_progress_from(&current)
}
