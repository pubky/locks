use time::OffsetDateTime;

use locks_core::ids::{BundleId, CreatorPubky, LockId, LockServerPubky, PubkyLockResource, TaskId};
use locks_core::lock_policy::Criterion;
use locks_core::verification::{Proof, SubmittedProofBundle, VerifiedProofBundle};

use crate::application::errors::ApplicationError;

/// Only supported persisted invoice-admission intent version.
pub const INVOICE_ADMISSION_INTENT_VERSION: u8 = 1;

/// Immutable public Paykit invoice inputs retained before first outbound attempt.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct InvoiceAdmissionIntentV1 {
    pub version: u8,
    pub creator: CreatorPubky,
    pub bundle_id: BundleId,
    pub lock_resource: PubkyLockResource,
    pub reader: CreatorPubky,
    /// Canonical whole-hour payment window committed before invoice creation.
    pub payment_in: u64,
}

impl<'de> serde::Deserialize<'de> for InvoiceAdmissionIntentV1 {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct StoredIntent {
            version: u8,
            creator: CreatorPubky,
            bundle_id: BundleId,
            lock_resource: PubkyLockResource,
            reader: CreatorPubky,
            payment_in: u64,
        }

        let stored = StoredIntent::deserialize(deserializer)?;
        if stored.version != INVOICE_ADMISSION_INTENT_VERSION {
            return Err(serde::de::Error::custom(format!(
                "unsupported invoice admission intent version: {}",
                stored.version
            )));
        }
        if stored.lock_resource.creator() != &stored.creator || stored.payment_in == 0 {
            return Err(serde::de::Error::custom(
                "invoice admission creator does not match lock resource",
            ));
        }
        Ok(Self {
            version: stored.version,
            creator: stored.creator,
            bundle_id: stored.bundle_id,
            lock_resource: stored.lock_resource,
            reader: stored.reader,
            payment_in: stored.payment_in,
        })
    }
}

/// Internal invoice admission phase. Public task lifecycle remains unchanged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvoiceAdmissionPhase {
    InvoicePending,
    Ready,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InvoiceAdmissionRetryReason {
    ReaderWalletSetupNeeded,
}

impl InvoiceAdmissionRetryReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReaderWalletSetupNeeded => "reader_wallet_setup_needed",
        }
    }

    pub fn from_storage_value(value: &str) -> Option<Self> {
        match value {
            "reader_wallet_setup_needed" => Some(Self::ReaderWalletSetupNeeded),
            _ => None,
        }
    }
}

/// Durable invoice-admission state stored with one verification task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvoiceAdmissionRecord {
    pub task: VerificationTaskRecord,
    pub phase: InvoiceAdmissionPhase,
    pub intent: InvoiceAdmissionIntentV1,
    pub admission_deadline_at: OffsetDateTime,
    pub next_attempt_at: Option<OffsetDateTime>,
    pub attempt_count: u32,
    pub retry_reason: Option<InvoiceAdmissionRetryReason>,
    /// Paykit-authoritative immutable invoice window. Both fields are absent while pending.
    pub invoice_created_at: Option<OffsetDateTime>,
    pub payment_deadline: Option<OffsetDateTime>,
}

/// Claimed invoice admission carrying exact lease-incarnation fencing token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedInvoiceAdmission {
    pub admission: InvoiceAdmissionRecord,
    pub claim_token: uuid::Uuid,
    /// Storage-authoritative deadline result sampled after claim serialization.
    pub deadline_expired: bool,
}

impl InvoiceAdmissionPhase {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvoicePending => "invoice_pending",
            Self::Ready => "ready",
            Self::Failed => "failed",
        }
    }

    pub fn from_storage_value(value: &str) -> Option<Self> {
        match value {
            "invoice_pending" => Some(Self::InvoicePending),
            "ready" => Some(Self::Ready),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// Verification task status used by the service layer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VerificationTaskStatus {
    /// Task exists but verification has not started.
    Pending,
    /// Verification is currently running.
    InProgress,
    /// Exact entitlement payload won the lifecycle race and awaits verified publication.
    PublishingEntitlement,
    /// Verification succeeded and entitlement storage can be read.
    Completed,
    /// Verification failed and no entitlement should be created.
    Failed,
    /// Task state aged out before completion.
    Expired,
}

/// Canonical reason a verification attempt ended without entitlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationTerminalReason {
    PaymentRequestRejected,
    PaymentRequestCanceled,
    ProposalExpired,
    PaymentDeadlineExpired,
    ContentLockDeleted,
    GraphConditionNotObservedByDeadline,
    VerificationUnavailableByDeadline,
    InvalidVerifierResponse,
    VerificationConflict,
}

impl VerificationTerminalReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PaymentRequestRejected => "payment_request_rejected",
            Self::PaymentRequestCanceled => "payment_request_canceled",
            Self::ProposalExpired => "proposal_expired",
            Self::PaymentDeadlineExpired => "payment_deadline_expired",
            Self::ContentLockDeleted => "content_lock_deleted",
            Self::GraphConditionNotObservedByDeadline => "graph_condition_not_observed_by_deadline",
            Self::VerificationUnavailableByDeadline => "verification_unavailable_by_deadline",
            Self::InvalidVerifierResponse => "invalid_verifier_response",
            Self::VerificationConflict => "verification_conflict",
        }
    }

    pub fn from_storage_value(value: &str) -> Option<Self> {
        match value {
            "payment_request_rejected" => Some(Self::PaymentRequestRejected),
            "payment_request_canceled" => Some(Self::PaymentRequestCanceled),
            "proposal_expired" => Some(Self::ProposalExpired),
            "payment_deadline_expired" => Some(Self::PaymentDeadlineExpired),
            "content_lock_deleted" => Some(Self::ContentLockDeleted),
            "graph_condition_not_observed_by_deadline" => {
                Some(Self::GraphConditionNotObservedByDeadline)
            }
            "verification_unavailable_by_deadline" => Some(Self::VerificationUnavailableByDeadline),
            "invalid_verifier_response" => Some(Self::InvalidVerifierResponse),
            "verification_conflict" => Some(Self::VerificationConflict),
            _ => None,
        }
    }

    /// Whether only the passing of time ended the attempt.
    ///
    /// A payment that was made by the deadline still counts then, even if it becomes known later.
    pub const fn is_time_limit(self) -> bool {
        matches!(
            self,
            Self::ProposalExpired
                | Self::PaymentDeadlineExpired
                | Self::GraphConditionNotObservedByDeadline
                | Self::VerificationUnavailableByDeadline
        )
    }
}

/// How long after its deadline an attempt is still checked for a payment that was made in time.
///
/// Paykit looks for such payments for seven days. The extra hour leaves room for one last check.
pub const PAYMENT_RECHECK_PERIOD: time::Duration = time::Duration::hours(7 * 24 + 1);

/// First and shortest wait between two checks after the deadline.
///
/// Paykit decides about unpaid purchases two minutes after the deadline. With this wait, Locks shows
/// that within three minutes.
pub const FIRST_PAYMENT_RECHECK_DELAY: time::Duration = time::Duration::seconds(45);

const LONGEST_PAYMENT_RECHECK_DELAY: time::Duration = time::Duration::hours(1);

/// Returns the wait before the next payment check, given when the attempt ran out of time.
pub fn payment_recheck_delay(since: OffsetDateTime, now: OffsetDateTime) -> time::Duration {
    let elapsed: time::Duration = now - since;
    let tenth: time::Duration = elapsed / 10_i32;
    tenth.clamp(FIRST_PAYMENT_RECHECK_DELAY, LONGEST_PAYMENT_RECHECK_DELAY)
}

/// Closed criterion-verifier decision used by completion orchestration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CriterionVerificationOutcome {
    Pending,
    Satisfied(locks_core::verification::CriterionVerificationResult),
    TerminalUnsatisfied(VerificationTerminalReason),
}

/// Persisted service-layer verification task state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerificationTaskRecord {
    /// Server-generated operational task identifier.
    pub task_id: TaskId,
    /// Creator whose content lock is being verified.
    pub creator: CreatorPubky,
    /// Viewer-submitted proof material associated with the task.
    pub submitted_proof_bundle: SubmittedProofBundle,
    /// Current task status.
    pub status: VerificationTaskStatus,
    /// Timestamp when the task was created.
    pub submitted_at: OffsetDateTime,
    /// Timestamp when verification work started.
    pub started_at: Option<OffsetDateTime>,
    /// Timestamp when the task reached a terminal state.
    pub completed_at: Option<OffsetDateTime>,
    /// Non-empty failure detail for failed tasks only.
    pub failure_message: Option<String>,
    /// Typed no-entitlement reason for expired verification attempts.
    pub terminal_reason: Option<VerificationTerminalReason>,
    /// Exact durable payload replayed while entitlement publication is pending.
    pub entitlement_to_publish: Option<VerifiedProofBundle>,
}

/// Worker claim carrying the lease incarnation token required for fenced writes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedVerificationTask {
    /// Task transitioned to or retained in `in_progress` state by the claim.
    pub task: VerificationTaskRecord,
    /// Fresh opaque token identifying this specific lease incarnation.
    pub claim_token: uuid::Uuid,
}

impl VerificationTaskRecord {
    /// Returns this stored record carrying only the lifecycle fields of `update`.
    ///
    /// Task identity (`task_id`, `creator`, `submitted_proof_bundle`, `submitted_at`) is written
    /// once at insert. Repository updates go through this merge, so no update can rewrite the
    /// stored bundle or its client reference, whatever record the caller passes.
    pub fn with_lifecycle_of(&self, update: &Self) -> Self {
        Self {
            task_id: self.task_id,
            creator: self.creator.clone(),
            submitted_proof_bundle: self.submitted_proof_bundle.clone(),
            submitted_at: self.submitted_at,
            status: update.status,
            started_at: update.started_at,
            completed_at: update.completed_at,
            failure_message: update.failure_message.clone(),
            terminal_reason: update.terminal_reason,
            entitlement_to_publish: update.entitlement_to_publish.clone(),
        }
    }

    /// Returns a new task record transitioned to the requested next status.
    ///
    /// The current record must satisfy lifecycle invariants before any transition
    /// is applied. Invalid transitions, malformed current state, and invalid
    /// failure-message usage are returned as application errors.
    pub fn transition_to(
        &self,
        next: VerificationTaskStatus,
        at: OffsetDateTime,
        failure_message: Option<String>,
    ) -> Result<Self, ApplicationError> {
        self.validate_state()?;
        self.validate_transition(next)?;

        let trimmed_failure_message = validate_failure_message(next, failure_message)?;
        let mut transitioned = self.clone();
        transitioned.status = next;

        match next {
            VerificationTaskStatus::Pending => {
                transitioned.started_at = None;
                transitioned.completed_at = None;
                transitioned.failure_message = None;
                transitioned.terminal_reason = None;
                transitioned.entitlement_to_publish = None;
            }
            VerificationTaskStatus::InProgress => {
                transitioned.started_at = Some(at);
            }
            VerificationTaskStatus::PublishingEntitlement => {
                return Err(ApplicationError::InvalidVerificationTaskState {
                    message: "publishing transitions require an entitlement payload".to_owned(),
                });
            }
            VerificationTaskStatus::Completed => {
                transitioned.completed_at = Some(at);
            }
            VerificationTaskStatus::Failed => {
                transitioned.completed_at = Some(at);
                transitioned.failure_message = trimmed_failure_message;
            }
            VerificationTaskStatus::Expired => {
                return Err(ApplicationError::InvalidVerificationTaskState {
                    message: "expired transitions require a terminal reason".to_owned(),
                });
            }
        }

        Ok(transitioned)
    }

    /// Persists exact entitlement payload before any external publication attempt.
    pub fn begin_entitlement_publication(
        &self,
        entitlement: VerifiedProofBundle,
    ) -> Result<Self, ApplicationError> {
        self.validate_state()?;
        self.validate_transition(VerificationTaskStatus::PublishingEntitlement)?;
        let mut transitioned = self.clone();
        transitioned.status = VerificationTaskStatus::PublishingEntitlement;
        transitioned.completed_at = None;
        transitioned.terminal_reason = None;
        transitioned.entitlement_to_publish = Some(entitlement);
        Ok(transitioned)
    }

    /// Whether the attempt ran out of time and may still turn out to be paid by its deadline.
    pub fn is_out_of_time(&self) -> bool {
        self.status == VerificationTaskStatus::Expired
            && self
                .terminal_reason
                .is_some_and(VerificationTerminalReason::is_time_limit)
    }

    /// Marks publication complete only after equivalent entitlement read-back.
    pub fn complete_entitlement_publication(
        &self,
        at: OffsetDateTime,
    ) -> Result<Self, ApplicationError> {
        self.transition_to(VerificationTaskStatus::Completed, at, None)
    }

    /// Terminalizes an active attempt without entitlement or failure.
    pub fn expire(
        &self,
        reason: VerificationTerminalReason,
        at: OffsetDateTime,
    ) -> Result<Self, ApplicationError> {
        self.validate_state()?;
        self.validate_transition(VerificationTaskStatus::Expired)?;
        if !matches!(
            self.status,
            VerificationTaskStatus::Pending | VerificationTaskStatus::InProgress
        ) {
            return Err(ApplicationError::InvalidVerificationTaskState {
                message: "only a pending or in-progress task can expire with a terminal reason"
                    .to_owned(),
            });
        }
        let mut transitioned = self.clone();
        transitioned.status = VerificationTaskStatus::Expired;
        transitioned.started_at.get_or_insert(at);
        transitioned.completed_at = Some(at);
        transitioned.failure_message = None;
        transitioned.terminal_reason = Some(reason);
        Ok(transitioned)
    }

    fn validate_transition(&self, next: VerificationTaskStatus) -> Result<(), ApplicationError> {
        use VerificationTaskStatus::{
            Completed, Expired, Failed, InProgress, Pending, PublishingEntitlement,
        };

        let allowed = matches!(
            (self.status, next),
            (Pending, InProgress)
                | (Pending, Expired)
                | (InProgress, Pending)
                | (InProgress, PublishingEntitlement)
                | (InProgress, Failed)
                | (InProgress, Expired)
                | (PublishingEntitlement, Completed)
        ) || (next == PublishingEntitlement && self.is_out_of_time());

        if allowed {
            Ok(())
        } else {
            Err(ApplicationError::InvalidVerificationTaskTransition {
                from: self.status,
                to: next,
            })
        }
    }

    fn validate_state(&self) -> Result<(), ApplicationError> {
        use VerificationTaskStatus::{
            Completed, Expired, Failed, InProgress, Pending, PublishingEntitlement,
        };

        let valid = match self.status {
            Pending => {
                self.started_at.is_none()
                    && self.completed_at.is_none()
                    && self.failure_message.is_none()
                    && self.terminal_reason.is_none()
                    && self.entitlement_to_publish.is_none()
            }
            InProgress => {
                self.started_at.is_some()
                    && self.completed_at.is_none()
                    && self.failure_message.is_none()
                    && self.terminal_reason.is_none()
                    && self.entitlement_to_publish.is_none()
            }
            PublishingEntitlement => {
                self.started_at.is_some()
                    && self.completed_at.is_none()
                    && self.failure_message.is_none()
                    && self.terminal_reason.is_none()
                    && self.entitlement_to_publish.is_some()
            }
            Completed => {
                self.started_at.is_some()
                    && self.completed_at.is_some()
                    && self.failure_message.is_none()
                    && self.terminal_reason.is_none()
                    && self.entitlement_to_publish.is_some()
            }
            Failed => {
                self.started_at.is_some()
                    && self.completed_at.is_some()
                    && self
                        .failure_message
                        .as_deref()
                        .is_some_and(|message| !message.trim().is_empty())
                    && self.terminal_reason.is_none()
                    && self.entitlement_to_publish.is_none()
            }
            Expired => {
                self.started_at.is_some()
                    && self.completed_at.is_some()
                    && self.failure_message.is_none()
                    && self.terminal_reason.is_some()
                    && self.entitlement_to_publish.is_none()
            }
        };

        if valid {
            Ok(())
        } else {
            Err(ApplicationError::InvalidVerificationTaskState {
                message: format!("record fields are inconsistent for {:?}", self.status),
            })
        }
    }
}

fn validate_failure_message(
    next: VerificationTaskStatus,
    failure_message: Option<String>,
) -> Result<Option<String>, ApplicationError> {
    match next {
        VerificationTaskStatus::Failed => {
            let message = failure_message
                .map(|message| message.trim().to_owned())
                .filter(|message| !message.is_empty())
                .ok_or(ApplicationError::InvalidVerificationTaskFailureMessage)?;
            Ok(Some(message))
        }
        _ if failure_message.is_none() => Ok(None),
        _ => Err(ApplicationError::InvalidVerificationTaskFailureMessage),
    }
}

/// Input passed to a criterion verifier adapter.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CriterionVerificationRequest {
    /// Viewer-generated durable bundle identifier for status lookups.
    pub bundle_id: BundleId,
    /// Creator whose content lock contains the criterion.
    pub creator: CreatorPubky,
    /// Content lock identifier the criterion belongs to.
    pub lock_id: LockId,
    /// Criterion selected from the content lock.
    pub criterion: Criterion,
    /// Viewer-submitted proof for the criterion.
    pub proof: Proof,
    /// Lock Server identity producing the result.
    pub verified_by: LockServerPubky,
    /// Timestamp to place on successful criterion evidence.
    pub verified_at: OffsetDateTime,
}

#[cfg(test)]
mod graph_terminal_reason_tests {
    use super::VerificationTerminalReason;

    #[test]
    fn graph_terminal_reasons_have_closed_storage_and_public_strings() {
        for (value, expected) in [
            (
                "graph_condition_not_observed_by_deadline",
                VerificationTerminalReason::GraphConditionNotObservedByDeadline,
            ),
            (
                "verification_unavailable_by_deadline",
                VerificationTerminalReason::VerificationUnavailableByDeadline,
            ),
            (
                "invalid_verifier_response",
                VerificationTerminalReason::InvalidVerifierResponse,
            ),
        ] {
            assert_eq!(
                VerificationTerminalReason::from_storage_value(value),
                Some(expected)
            );
            assert_eq!(expected.as_str(), value);
        }
    }
}

#[cfg(test)]
mod payment_recheck_tests {
    use time::{Duration, OffsetDateTime};

    use super::payment_recheck_delay;

    #[test]
    fn payment_checks_become_rarer_up_to_one_an_hour() {
        let since = OffsetDateTime::UNIX_EPOCH;
        for (elapsed, expected) in [
            (Duration::ZERO, Duration::seconds(45)),
            (Duration::minutes(5), Duration::seconds(45)),
            (Duration::minutes(10), Duration::minutes(1)),
            (Duration::hours(1), Duration::minutes(6)),
            (Duration::hours(10), Duration::hours(1)),
            (Duration::days(6), Duration::hours(1)),
        ] {
            assert_eq!(payment_recheck_delay(since, since + elapsed), expected);
        }
    }
}
