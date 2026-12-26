use locks_core::verification::{
    SatisfiedByV2, VERIFIED_PROOF_BUNDLE_V2_VERSION, VerifiedProofBundleV2,
};
use time::{Duration, OffsetDateTime};

use crate::application::errors::ApplicationError;
use crate::application::models::{
    EvaluatorTaskIdentityV1, FIRST_PAYMENT_RECHECK_DELAY, PAYMENT_RECHECK_PERIOD,
    VerificationTaskStatus,
};

/// Closed released evaluator modes. Mixed mode is introduced only by its own migration card.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EvaluatorMode {
    Graph,
    Payment,
    Mixed,
}

impl EvaluatorMode {
    pub const fn as_storage_value(self) -> &'static str {
        match self {
            Self::Graph => "graph",
            Self::Payment => "payment",
            Self::Mixed => "mixed",
        }
    }

    pub const fn satisfied_by(self) -> Option<SatisfiedByV2> {
        match self {
            Self::Graph => Some(SatisfiedByV2::Graph),
            Self::Payment => Some(SatisfiedByV2::Payment),
            Self::Mixed => None,
        }
    }
}

/// Shared deterministic arithmetic used by memory and PostgreSQL evaluator lanes.
pub struct EvaluatorTaskKernel;

impl EvaluatorTaskKernel {
    pub fn next_revision(current: u64) -> Result<u64, ApplicationError> {
        current
            .checked_add(1)
            .ok_or_else(|| invalid_state("evaluator revision overflow"))
    }

    pub fn claim_ttl(
        caller_now: OffsetDateTime,
        requested_expiry: OffsetDateTime,
    ) -> Result<Duration, ApplicationError> {
        let ttl = requested_expiry - caller_now;
        if ttl.is_positive() {
            Ok(ttl)
        } else {
            Err(invalid_state(
                "evaluator claim expiry must follow claim time",
            ))
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub fn claim_binding_is_live(
        task_revision: u64,
        expected_revision: u64,
        claimed_by: Option<&str>,
        worker_id: &str,
        claim_token: Option<&uuid::Uuid>,
        expected_claim_token: &uuid::Uuid,
        claim_expires_at: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> bool {
        task_revision == expected_revision
            && claimed_by == Some(worker_id)
            && claim_token == Some(expected_claim_token)
            && claim_expires_at.is_some_and(|expires_at| expires_at > now)
    }

    pub fn claim_is_available(
        task_status: VerificationTaskStatus,
        root_pending: bool,
        root_satisfied: bool,
        next_attempt_at: Option<OffsetDateTime>,
        claim_expires_at: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> bool {
        ((matches!(
            task_status,
            VerificationTaskStatus::Pending | VerificationTaskStatus::InProgress
        ) && root_pending)
            || (task_status == VerificationTaskStatus::PublishingEntitlement && root_satisfied))
            && next_attempt_at.is_none_or(|due_at| due_at <= now)
            && claim_expires_at.is_none_or(|expires_at| expires_at <= now)
    }

    /// Whether the next payment check of a task that ran out of time at `ended_at` is due.
    pub fn payment_recheck_is_due(
        ended_at: OffsetDateTime,
        deadline: OffsetDateTime,
        next_attempt_at: Option<OffsetDateTime>,
        claim_expires_at: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> bool {
        now < deadline + PAYMENT_RECHECK_PERIOD
            && next_attempt_at.unwrap_or(ended_at + FIRST_PAYMENT_RECHECK_DELAY) <= now
            && claim_expires_at.is_none_or(|expires_at| expires_at <= now)
    }

    /// Latest time for the next attempt of a payment task, or `None` if it has ended for good.
    ///
    /// An attempt that the worker wanted by the deadline stays due by the deadline, also when the
    /// deadline was reached in the meantime.
    pub fn payment_retry_limit(
        root_pending: bool,
        root_out_of_time: bool,
        deadline: OffsetDateTime,
        now: OffsetDateTime,
        requested_due: OffsetDateTime,
    ) -> Option<OffsetDateTime> {
        if root_pending && (now < deadline || requested_due <= deadline) {
            Some(deadline)
        } else {
            (root_pending || root_out_of_time).then_some(deadline + PAYMENT_RECHECK_PERIOD)
        }
    }

    pub fn retry_due(
        caller_now: OffsetDateTime,
        requested_due: OffsetDateTime,
        authoritative_now: OffsetDateTime,
        deadline: OffsetDateTime,
    ) -> Result<OffsetDateTime, ApplicationError> {
        let delay = requested_due - caller_now;
        if !delay.is_positive() {
            return Err(invalid_state("evaluator retry delay must be positive"));
        }
        Ok((authoritative_now + delay).min(deadline))
    }
}

pub fn build_evaluator_publication(
    identity: &EvaluatorTaskIdentityV1,
    mode: EvaluatorMode,
    verified_at: OffsetDateTime,
) -> Result<VerifiedProofBundleV2, ApplicationError> {
    let satisfied_by = mode
        .satisfied_by()
        .map(|value| vec![value])
        .ok_or_else(|| invalid_state("mixed publication requires exact satisfaction path"))?;
    build_evaluator_publication_with_path(identity, satisfied_by, verified_at)
}

pub fn build_evaluator_publication_with_path(
    identity: &EvaluatorTaskIdentityV1,
    satisfied_by: Vec<SatisfiedByV2>,
    verified_at: OffsetDateTime,
) -> Result<VerifiedProofBundleV2, ApplicationError> {
    let publication = VerifiedProofBundleV2 {
        version: VERIFIED_PROOF_BUNDLE_V2_VERSION,
        creator: identity.creator.clone(),
        reader: identity.reader.clone(),
        bundle_id: identity.bundle_id.clone(),
        pubky_lock_resource: identity.pubky_lock_resource.clone(),
        verified_at,
        satisfied_by,
    };
    publication
        .validate()
        .map_err(|error| invalid_state(format!("invalid evaluator publication: {error}")))?;
    Ok(publication)
}

fn invalid_state(message: impl Into<String>) -> ApplicationError {
    ApplicationError::InvalidVerificationTaskState {
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;

    const DEADLINE: OffsetDateTime = datetime!(2030-01-01 0:00 UTC);

    #[test]
    fn retry_limit_keeps_attempts_wanted_by_the_deadline_due_by_the_deadline() {
        let last_check = Some(DEADLINE + PAYMENT_RECHECK_PERIOD);
        let before = DEADLINE - Duration::SECOND;
        let after = DEADLINE + Duration::SECOND;
        let open = |now, requested_due| {
            EvaluatorTaskKernel::payment_retry_limit(true, false, DEADLINE, now, requested_due)
        };

        assert_eq!(open(before, before), Some(DEADLINE));
        assert_eq!(open(before, after), Some(DEADLINE));
        assert_eq!(open(DEADLINE, before), Some(DEADLINE));
        assert_eq!(open(after, DEADLINE), Some(DEADLINE));
        // A payment that waits for its confirmations is asked for again later.
        assert_eq!(open(after, after + Duration::MINUTE), last_check);
        assert_eq!(
            EvaluatorTaskKernel::payment_retry_limit(false, true, DEADLINE, after, after),
            last_check
        );
        assert_eq!(
            EvaluatorTaskKernel::payment_retry_limit(false, false, DEADLINE, after, after),
            None
        );
    }
}
