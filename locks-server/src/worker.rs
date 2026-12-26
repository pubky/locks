use locks_core::ids::{LockServerPubky, TaskId};
use locks_service::application::errors::ApplicationError;
use locks_service::application::models::payment_recheck_delay;
use locks_service::application::ports::{
    Clock, ContentLockRepository, CriterionVerifier, EntitlementRepository,
    VerificationTaskClaimer, VerificationTaskRepository,
};
use locks_service::application::use_cases::complete_verification_task::{
    CompleteVerificationTaskRequest, CompleteVerificationTaskUseCase,
};
use locks_service::infrastructure::verifiers::registry::StaticCriterionVerifierRegistry;
use tokio::sync::watch;

use crate::app_state::{AppState, WorkerKind, WorkerReadiness, WorkerReadinessEvidence};
use crate::worker::timing::{TimingOutcome, TimingStage, TimingWorker, record_timing};

mod invoice;
mod timing;
pub use invoice::{InvoiceAdmissionWorker, InvoiceRetryJitter, InvoiceWorkerTick, OsFullJitter};

const NON_PAYKIT_PENDING_VERIFICATION_RETRY_DELAY_SECONDS: i64 = 30;

/// Result of one worker polling attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerTick {
    Idle,
    Completed(TaskId),
    RetryScheduled(TaskId),
    Failed(TaskId),
}

/// In-process verification worker.
pub struct VerificationWorker<'a> {
    tasks: &'a dyn VerificationTaskRepository,
    claimer: &'a dyn VerificationTaskClaimer,
    content_locks: &'a dyn ContentLockRepository,
    entitlements: &'a dyn EntitlementRepository,
    dev_static_verifier: &'a dyn CriterionVerifier,
    paykit_payment_verifier: Option<&'a dyn CriterionVerifier>,
    allow_dev_static_verifier: bool,
    clock: &'a dyn Clock,
    verified_by: LockServerPubky,
    worker_id: String,
    poll_interval: std::time::Duration,
    paykit_payment_retry_interval_seconds: u64,
    claim_timeout_seconds: u64,
}

impl<'a> VerificationWorker<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        tasks: &'a dyn VerificationTaskRepository,
        claimer: &'a dyn VerificationTaskClaimer,
        content_locks: &'a dyn ContentLockRepository,
        entitlements: &'a dyn EntitlementRepository,
        dev_static_verifier: &'a dyn CriterionVerifier,
        paykit_payment_verifier: Option<&'a dyn CriterionVerifier>,
        allow_dev_static_verifier: bool,
        clock: &'a dyn Clock,
        verified_by: LockServerPubky,
        worker_id: String,
        poll_interval: std::time::Duration,
        paykit_payment_retry_interval_seconds: u64,
        claim_timeout_seconds: u64,
    ) -> Self {
        Self {
            tasks,
            claimer,
            content_locks,
            entitlements,
            dev_static_verifier,
            paykit_payment_verifier,
            allow_dev_static_verifier,
            clock,
            verified_by,
            worker_id,
            poll_interval,
            paykit_payment_retry_interval_seconds,
            claim_timeout_seconds,
        }
    }

    pub fn from_state(state: &'a AppState) -> Self {
        // Dev-static verification is a local/dev verifier only. Production-mode
        // workers intentionally build the registry without it; production
        // completion should happen through this worker path, not through the
        // dev-only HTTP completion route.
        Self::new(
            state.verification_tasks().as_ref(),
            state.verification_task_claimer().as_ref(),
            state.content_locks().as_ref(),
            state.entitlements().as_ref(),
            state.dev_static_verifier().as_ref(),
            state
                .paykit_payment_verifier()
                .map(|verifier| verifier.as_ref() as &dyn CriterionVerifier),
            state.config().runtime.environment.is_development(),
            state.clock().as_ref(),
            state.config().credentials.lock_server_public_key.clone(),
            state.config().worker.worker_id.clone(),
            std::time::Duration::from_millis(state.config().worker.poll_interval_ms),
            state
                .config()
                .worker
                .paykit_payment_retry_interval_seconds
                .get(),
            state.config().worker.claim_timeout_seconds,
        )
    }

    pub async fn run_once(&self) -> Result<WorkerTick, ApplicationError> {
        let task_started = std::time::Instant::now();
        let now = self.clock.now();
        let claim_expires_at = now + claim_timeout(self.claim_timeout_seconds);
        let claim_started = std::time::Instant::now();
        let claim = match self
            .claimer
            .claim_next_verification_task(&self.worker_id, now, claim_expires_at)
            .await
        {
            Ok(Some(claim)) => claim,
            Ok(None) => return Ok(WorkerTick::Idle),
            Err(error) => {
                record_timing(
                    TimingWorker::Verification,
                    TimingStage::Claim,
                    TimingOutcome::Error,
                    claim_started,
                );
                return Err(error);
            }
        };
        record_timing(
            TimingWorker::Verification,
            TimingStage::Claim,
            TimingOutcome::Claimed,
            claim_started,
        );

        let task_id = claim.task.task_id;
        let claim_token = claim.claim_token;
        let ran_out_of_time_at = claim
            .task
            .completed_at
            .filter(|_| claim.task.is_out_of_time());
        let is_paykit_payment = claim.task.submitted_proof_bundle.proofs.len() == 1
            && claim.task.submitted_proof_bundle.proofs[0].verifier_type
                == locks_core::lock_policy::VerifierType::PaykitPayment;
        let processing_stage = if claim.task.status
            == locks_service::application::models::VerificationTaskStatus::PublishingEntitlement
        {
            TimingStage::EntitlementPublication
        } else if is_paykit_payment {
            TimingStage::PaykitStatus
        } else {
            TimingStage::Verification
        };
        let processing_started = std::time::Instant::now();
        let mut verifiers = StaticCriterionVerifierRegistry::new();
        if self.allow_dev_static_verifier {
            verifiers = verifiers.with_dev_static(self.dev_static_verifier);
        }
        if let Some(paykit_payment_verifier) = self.paykit_payment_verifier {
            verifiers = verifiers.with_paykit_payment(paykit_payment_verifier);
        }
        let use_case = CompleteVerificationTaskUseCase::new(
            self.tasks,
            self.content_locks,
            self.entitlements,
            &verifiers,
            self.clock,
            self.verified_by.clone(),
        );

        match use_case
            .execute_claimed(
                CompleteVerificationTaskRequest { task_id },
                claim,
                &self.worker_id,
                self.claimer,
            )
            .await
        {
            Ok(completed) => {
                let outcome = match completed.status {
                    locks_service::application::models::VerificationTaskStatus::Expired => {
                        TimingOutcome::Expired
                    }
                    _ => TimingOutcome::Completed,
                };
                record_timing(
                    TimingWorker::Verification,
                    processing_stage,
                    outcome,
                    processing_started,
                );
                record_timing(
                    TimingWorker::Verification,
                    TimingStage::Task,
                    outcome,
                    task_started,
                );
                Ok(WorkerTick::Completed(task_id))
            }
            Err(
                error @ (ApplicationError::VerificationPending
                | ApplicationError::PaykitPaymentStatusConflict),
            ) => {
                if matches!(error, ApplicationError::PaykitPaymentStatusConflict) {
                    tracing::error!(
                        %task_id,
                        worker = TimingWorker::Verification.as_str(),
                        reason = "paykit_status_conflict",
                        "paykit payment status conflict; scheduling retry"
                    );
                }
                record_timing(
                    TimingWorker::Verification,
                    processing_stage,
                    TimingOutcome::RetryRequired,
                    processing_started,
                );
                let retry_scheduled_at = self.clock.now();
                let next_attempt_at = retry_scheduled_at
                    + match ran_out_of_time_at {
                        Some(ended_at) => payment_recheck_delay(ended_at, retry_scheduled_at),
                        None => retry_delay(
                            is_paykit_payment,
                            self.paykit_payment_retry_interval_seconds,
                        ),
                    };
                let retry_started = std::time::Instant::now();
                let updated = match self
                    .claimer
                    .schedule_verification_task_retry(
                        &task_id,
                        &self.worker_id,
                        &claim_token,
                        retry_scheduled_at,
                        next_attempt_at,
                    )
                    .await
                {
                    Ok(updated) => updated,
                    Err(error) => {
                        record_timing(
                            TimingWorker::Verification,
                            TimingStage::RetrySchedule,
                            TimingOutcome::Error,
                            retry_started,
                        );
                        record_timing(
                            TimingWorker::Verification,
                            TimingStage::Task,
                            TimingOutcome::Error,
                            task_started,
                        );
                        return Err(error);
                    }
                };
                if updated.is_none() {
                    record_timing(
                        TimingWorker::Verification,
                        TimingStage::RetrySchedule,
                        TimingOutcome::ClaimLost,
                        retry_started,
                    );
                    record_timing(
                        TimingWorker::Verification,
                        TimingStage::Task,
                        TimingOutcome::ClaimLost,
                        task_started,
                    );
                    return Ok(WorkerTick::Idle);
                }
                record_timing(
                    TimingWorker::Verification,
                    TimingStage::RetrySchedule,
                    TimingOutcome::RetryScheduled,
                    retry_started,
                );
                record_timing(
                    TimingWorker::Verification,
                    TimingStage::Task,
                    TimingOutcome::RetryScheduled,
                    task_started,
                );
                Ok(WorkerTick::RetryScheduled(task_id))
            }
            Err(ApplicationError::VerificationTaskClaimLost) => {
                record_timing(
                    TimingWorker::Verification,
                    processing_stage,
                    TimingOutcome::ClaimLost,
                    processing_started,
                );
                record_timing(
                    TimingWorker::Verification,
                    TimingStage::Task,
                    TimingOutcome::ClaimLost,
                    task_started,
                );
                Ok(WorkerTick::Idle)
            }
            Err(error) => {
                tracing::error!(
                    %task_id,
                    worker = TimingWorker::Verification.as_str(),
                    error_class = application_error_class(&error),
                    "verification task failed"
                );
                record_timing(
                    TimingWorker::Verification,
                    processing_stage,
                    TimingOutcome::Failed,
                    processing_started,
                );
                record_timing(
                    TimingWorker::Verification,
                    TimingStage::Task,
                    TimingOutcome::Failed,
                    task_started,
                );
                Ok(WorkerTick::Failed(task_id))
            }
        }
    }

    pub async fn run_until_shutdown(
        &self,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), ApplicationError> {
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }

            match self.run_once().await? {
                WorkerTick::Idle => {
                    tokio::select! {
                        _ = shutdown.changed() => {
                            if *shutdown.borrow() {
                                return Ok(());
                            }
                        }
                        _ = tokio::time::sleep(self.poll_interval) => {}
                    }
                }
                WorkerTick::Completed(_)
                | WorkerTick::RetryScheduled(_)
                | WorkerTick::Failed(_) => {}
            }
        }
    }

    pub async fn run_until_shutdown_with_readiness(
        &self,
        mut shutdown: watch::Receiver<bool>,
        readiness: &WorkerReadiness,
    ) -> Result<(), ApplicationError> {
        loop {
            if *shutdown.borrow() {
                readiness.record(WorkerKind::Verification, WorkerReadinessEvidence::Stopped);
                return Ok(());
            }

            match self.run_once().await {
                Ok(tick) => {
                    readiness.record(WorkerKind::Verification, WorkerReadinessEvidence::Ready);
                    if tick == WorkerTick::Idle {
                        tokio::select! {
                            changed = shutdown.changed() => {
                                if changed.is_err() || *shutdown.borrow() {
                                    readiness.record(
                                        WorkerKind::Verification,
                                        WorkerReadinessEvidence::Stopped,
                                    );
                                    return Ok(());
                                }
                            }
                            _ = tokio::time::sleep(self.poll_interval) => {}
                        }
                    }
                }
                Err(error) => {
                    readiness.record(
                        WorkerKind::Verification,
                        WorkerReadinessEvidence::UnexpectedExit,
                    );
                    return Err(error);
                }
            }
        }
    }
}

fn claim_timeout(seconds: u64) -> time::Duration {
    time::Duration::seconds(i64::try_from(seconds).unwrap_or(i64::MAX))
}

fn retry_delay(
    is_paykit_payment: bool,
    paykit_payment_retry_interval_seconds: u64,
) -> time::Duration {
    if is_paykit_payment {
        return time::Duration::seconds(
            i64::try_from(paykit_payment_retry_interval_seconds).unwrap_or(i64::MAX),
        );
    }
    time::Duration::seconds(NON_PAYKIT_PENDING_VERIFICATION_RETRY_DELAY_SECONDS)
}

fn application_error_class(error: &ApplicationError) -> &'static str {
    match error {
        ApplicationError::DuplicateRecord { .. } => "duplicate_record",
        ApplicationError::ContentLockPathConflict { .. } => "content_lock_path_conflict",
        ApplicationError::ContentLockDeletionInProgress => "content_lock_deletion_in_progress",
        ApplicationError::ContentLockPublicationInProgress => {
            "content_lock_publication_in_progress"
        }
        ApplicationError::InvalidContentLockDeletionState { .. } => {
            "invalid_content_lock_deletion_state"
        }
        ApplicationError::CorruptContentLockDeletionManifest { .. } => {
            "corrupt_content_lock_deletion_manifest"
        }
        ApplicationError::MissingRecord { .. } => "missing_record",
        ApplicationError::Storage { .. } => "storage",
        ApplicationError::Verifier { .. } => "verifier",
        ApplicationError::VerificationPending => "verification_pending",
        ApplicationError::PaykitPaymentStatusConflict => "paykit_payment_status_conflict",
        ApplicationError::PaykitPaymentStatusInvalidResponse => {
            "paykit_payment_status_invalid_response"
        }
        ApplicationError::VerificationDependencyUnavailable => {
            "verification_dependency_unavailable"
        }
        ApplicationError::InvalidPaykitPaymentSubmission => "invalid_paykit_payment_submission",
        ApplicationError::InvalidVerificationTaskTransition { .. } => {
            "invalid_verification_task_transition"
        }
        ApplicationError::InvalidVerificationTaskState { .. } => "invalid_verification_task_state",
        ApplicationError::InvalidVerificationTaskFailureMessage => {
            "invalid_verification_task_failure_message"
        }
        ApplicationError::VerificationTaskConflict => "verification_task_conflict",
        ApplicationError::VerificationTaskClaimLost => "verification_task_claim_lost",
        ApplicationError::RateLimited => "rate_limited",
        ApplicationError::UnsupportedCredentialTtl { .. } => "unsupported_credential_ttl",
        ApplicationError::CredentialGeneration { .. } => "credential_generation",
        ApplicationError::FinalCredentialSecret { .. } => "final_credential_secret",
        ApplicationError::FoldedAuthSecret { .. } => "folded_auth_secret",
        ApplicationError::InvalidFoldedAuthState { .. } => "invalid_folded_auth_state",
        ApplicationError::CreatorAuthorityUnavailable => "creator_authority_unavailable",
        ApplicationError::CreatorAuthorityDependencyUnavailable => {
            "creator_authority_dependency_unavailable"
        }
        ApplicationError::CreatorAuthoritySecret { .. } => "creator_authority_secret",
        ApplicationError::InvalidCreatorAuthorityAuthKind { .. } => {
            "invalid_creator_authority_auth_kind"
        }
        ApplicationError::CreatorConnectFlowUnavailable => "creator_connect_flow_unavailable",
        ApplicationError::CreatorConnectFlowExpired => "creator_connect_flow_expired",
        ApplicationError::FrontendSessionCodeUnavailable => "frontend_session_code_unavailable",
        ApplicationError::FrontendSessionCodeExpired => "frontend_session_code_expired",
        ApplicationError::FrontendSessionCodeAlreadyConsumed => {
            "frontend_session_code_already_consumed"
        }
        ApplicationError::FrontendSessionUnavailable => "frontend_session_unavailable",
        ApplicationError::FrontendSessionExpired => "frontend_session_expired",
        ApplicationError::FrontendSessionStateMismatch => "frontend_session_state_mismatch",
        ApplicationError::EmptyContentLockCriteria => "empty_content_lock_criteria",
        ApplicationError::DuplicateContentLockCriterion { .. } => {
            "duplicate_content_lock_criterion"
        }
        ApplicationError::DuplicateVerificationResultCriterion { .. } => {
            "duplicate_verification_result_criterion"
        }
        ApplicationError::UnknownVerificationResultCriterion { .. } => {
            "unknown_verification_result_criterion"
        }
        ApplicationError::EntitlementNotFound => "entitlement_not_found",
        ApplicationError::ContentLockUnavailable => "content_lock_unavailable",
        ApplicationError::ContentLockHashMismatch { .. } => "content_lock_hash_mismatch",
        ApplicationError::EntitlementNotSatisfied => "entitlement_not_satisfied",
        ApplicationError::ContentLockCanonicalization { .. } => "content_lock_canonicalization",
        ApplicationError::UnsupportedVerifierType { .. } => "unsupported_verifier_type",
        ApplicationError::GuardedResourceUnavailable => "guarded_resource_unavailable",
        ApplicationError::InvalidGuardedResource { .. } => "invalid_guarded_resource",
        ApplicationError::InvalidAccessCredential => "invalid_access_credential",
        ApplicationError::ExpiredAccessCredential => "expired_access_credential",
        ApplicationError::ReaderAuthChallengeUnavailable => "reader_auth_challenge_unavailable",
        ApplicationError::ReaderAuthChallengeExpired => "reader_auth_challenge_expired",
        ApplicationError::ReaderAuthChallengeAlreadyConsumed => {
            "reader_auth_challenge_already_consumed"
        }
        ApplicationError::ReaderSessionUnavailable => "reader_session_unavailable",
        ApplicationError::ReaderSessionExpired => "reader_session_expired",
        ApplicationError::ReaderSessionInvalidated => "reader_session_invalidated",
        ApplicationError::ReaderSessionRenewalConflict => "reader_session_renewal_conflict",
        ApplicationError::ReaderAuthPopVerificationFailed { .. } => {
            "reader_auth_pop_verification_failed"
        }
        ApplicationError::ReaderIdentityConflict => "reader_identity_conflict",
    }
}

#[cfg(test)]
mod invoice_tests;

#[cfg(test)]
mod tests {
    use std::str::FromStr;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use locks_core::ids::{
        BundleId, CreatorPubky, GuardedResourceHash, LockServerPubky, PubkyLockResource, TaskId,
    };
    use locks_core::lock_policy::{
        AccessPolicy, CONTENT_LOCK_VERSION, ContentLock, Criterion, GuardedResource, LockLogic,
        LockServerConfig, VerifierType,
    };
    use locks_core::verification::{
        CriterionVerificationResult, Proof, SUBMITTED_PROOF_BUNDLE_VERSION, SubmittedProofBundle,
    };
    use locks_service::application::errors::ApplicationError;
    use locks_service::application::models::{
        CriterionVerificationOutcome, CriterionVerificationRequest, VerificationTaskRecord,
        VerificationTaskStatus, VerificationTerminalReason,
    };
    use locks_service::application::ports::{
        Clock, ContentLockRepository, CriterionVerifier, EntitlementRepository,
        VerificationTaskClaimer, VerificationTaskRepository,
    };
    use locks_service::infrastructure::memory::{
        content_locks::InMemoryContentLockRepository, entitlements::InMemoryEntitlementRepository,
        verification_task_claims::InMemoryVerificationTaskClaimer,
        verification_tasks::InMemoryVerificationTaskRepository,
    };
    use locks_service::infrastructure::verifiers::dev_static::DevStaticVerifier;
    use time::macros::datetime;
    use tokio::sync::watch;

    use crate::app_state::AppState;
    use crate::config::{
        ContentLocksConfig, DatabaseConfig, LockServerCredentialsConfig, LockServerRuntimeConfig,
        LoggingConfig, PubkyConfig, RateLimitsConfig, RuntimeConfig, RuntimeEnvironment,
        SecretsConfig, WorkerConfig,
    };
    use crate::worker::timing::{TimingOutcome, TimingStage, TimingWorker};
    use crate::worker::{VerificationWorker, WorkerTick, application_error_class, retry_delay};

    const TASK_ID: &str = "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10";
    const BUNDLE_ID: &str = "000G40R40M30E209185GR38E1W";

    #[test]
    fn application_error_class_is_closed_and_does_not_expose_error_details() {
        let secret = "postgres://operator:secret@example.test/locks";

        assert_eq!(
            application_error_class(&ApplicationError::Storage {
                message: secret.to_owned(),
            }),
            "storage"
        );
        assert_eq!(
            application_error_class(&ApplicationError::Verifier {
                message: secret.to_owned(),
            }),
            "verifier"
        );
        assert_eq!(
            application_error_class(&ApplicationError::InvalidVerificationTaskState {
                message: secret.to_owned(),
            }),
            "invalid_verification_task_state"
        );
        assert!(
            !application_error_class(&ApplicationError::Storage {
                message: secret.to_owned(),
            })
            .contains(secret)
        );
    }

    #[tokio::test]
    async fn worker_completes_pending_task() {
        let fixture = WorkerFixture::new(content_lock(true)).await;
        fixture.seed_task().await;
        let worker = fixture.worker();

        assert_eq!(
            worker.run_once().await.unwrap(),
            WorkerTick::Completed(task_id())
        );

        let stored = fixture
            .tasks
            .get_verification_task(&task_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, VerificationTaskStatus::Completed);
        assert!(
            fixture
                .entitlements
                .get_verified_proof_bundle(&creator(), &bundle_id())
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn worker_marks_failed_verification_as_failed() {
        let fixture = WorkerFixture::new(content_lock(false)).await;
        fixture.seed_task().await;
        let worker = fixture.worker();

        let tick = worker.run_once().await.unwrap();

        assert_eq!(tick, WorkerTick::Failed(task_id()));
        let stored = fixture
            .tasks
            .get_verification_task(&task_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, VerificationTaskStatus::Failed);
        assert_eq!(
            stored.failure_message,
            Some("entitlement not satisfied".to_owned())
        );
    }

    #[tokio::test]
    async fn worker_schedules_pending_verification_without_hot_looping_then_completes() {
        let fixture = WorkerFixture::new(content_lock(true)).await;
        fixture.seed_task().await;
        let verifier = RetryOnceVerifier::default();
        let worker = fixture.worker_with_verifier(&verifier);

        assert_eq!(
            worker.run_once().await.unwrap(),
            WorkerTick::RetryScheduled(task_id())
        );
        let stored = fixture
            .tasks
            .get_verification_task(&task_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, VerificationTaskStatus::Pending);
        assert_eq!(stored.failure_message, None);
        assert_eq!(worker.run_once().await.unwrap(), WorkerTick::Idle);
        assert!(
            fixture
                .claimer
                .claim_next_verification_task(
                    "other-worker",
                    submitted_at() + time::Duration::seconds(29),
                    submitted_at() + time::Duration::seconds(89),
                )
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .claimer
                .claim_next_verification_task(
                    "other-worker",
                    submitted_at() + time::Duration::seconds(30),
                    submitted_at() + time::Duration::seconds(90),
                )
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn worker_schedules_paykit_pending_retry_at_configured_interval() {
        let fixture = WorkerFixture::new(paykit_content_lock()).await;
        fixture.seed_task().await;
        let verifier = RetryOnceVerifier::default();
        let worker = fixture.worker_with_paykit_verifier(&verifier, 3);

        assert_eq!(
            worker.run_once().await.unwrap(),
            WorkerTick::RetryScheduled(task_id())
        );
        assert!(
            fixture
                .claimer
                .claim_next_verification_task(
                    "other-worker",
                    submitted_at() + time::Duration::seconds(2),
                    submitted_at() + time::Duration::seconds(62),
                )
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .claimer
                .claim_next_verification_task(
                    "other-worker",
                    submitted_at() + time::Duration::seconds(3),
                    submitted_at() + time::Duration::seconds(63),
                )
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn worker_schedules_operator_visible_paykit_conflict_without_terminalizing() {
        let fixture = WorkerFixture::new(paykit_content_lock()).await;
        fixture.seed_task().await;
        let verifier = ConflictVerifier;
        let worker = fixture.worker_with_paykit_verifier(&verifier, 3);

        assert_eq!(
            worker.run_once().await.unwrap(),
            WorkerTick::RetryScheduled(task_id())
        );
        let stored = fixture
            .tasks
            .get_verification_task(&task_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, VerificationTaskStatus::Pending);
        assert_eq!(stored.completed_at, None);
        assert_eq!(stored.failure_message, None);
        assert!(
            fixture
                .entitlements
                .get_verified_proof_bundle(&creator(), &bundle_id())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            fixture
                .claimer
                .claim_next_verification_task(
                    "other-worker",
                    submitted_at() + time::Duration::seconds(3),
                    submitted_at() + time::Duration::seconds(63),
                )
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn worker_completes_an_expired_task_once_its_payment_becomes_known() {
        for reason in [
            VerificationTerminalReason::ProposalExpired,
            VerificationTerminalReason::PaymentDeadlineExpired,
        ] {
            let fixture = WorkerFixture::new(paykit_content_lock()).await;
            fixture.seed_task().await;
            let verifier = PaymentVerifier(Mutex::new(PaymentResult::Ended(reason)));
            let worker = fixture.worker_with_paykit_verifier(&verifier, 3);
            let run_after = async |wait: time::Duration| {
                *fixture.clock.0.lock().unwrap() = submitted_at() + wait;
                worker.run_once().await.unwrap()
            };
            let stored = async || {
                fixture
                    .tasks
                    .get_verification_task(&task_id())
                    .await
                    .unwrap()
                    .unwrap()
            };
            let has_access = async || {
                fixture
                    .entitlements
                    .get_verified_proof_bundle(&creator(), &bundle_id())
                    .await
                    .unwrap()
                    .is_some()
            };

            run_after(time::Duration::ZERO).await;
            let expired = stored().await;
            assert_eq!(expired.status, VerificationTaskStatus::Expired);
            assert_eq!(
                run_after(time::Duration::seconds(44)).await,
                WorkerTick::Idle
            );

            // Neither the same answer nor a useless one changes what the buyer sees.
            for (seconds, result) in [
                (45, PaymentResult::Ended(reason)),
                (90, PaymentResult::Unknown),
            ] {
                *verifier.0.lock().unwrap() = result;
                assert_eq!(
                    run_after(time::Duration::seconds(seconds)).await,
                    WorkerTick::RetryScheduled(task_id())
                );
                assert_eq!(stored().await, expired);
                assert!(!has_access().await);
            }

            *verifier.0.lock().unwrap() = PaymentResult::Paid;
            let known_after = time::Duration::days(2);
            assert_eq!(
                run_after(known_after).await,
                WorkerTick::Completed(task_id())
            );
            let completed = stored().await;
            assert_eq!(completed.status, VerificationTaskStatus::Completed);
            assert_eq!(completed.terminal_reason, None);
            assert!(has_access().await);
            assert_eq!(
                run_after(known_after + time::Duration::hours(2)).await,
                WorkerTick::Idle
            );
        }
    }

    #[tokio::test]
    async fn worker_leaves_declined_and_old_tasks_as_they_ended() {
        for (reason, paid_after) in [
            (
                VerificationTerminalReason::PaymentRequestRejected,
                time::Duration::hours(1),
            ),
            (
                VerificationTerminalReason::PaymentRequestCanceled,
                time::Duration::hours(1),
            ),
            (
                VerificationTerminalReason::ProposalExpired,
                time::Duration::days(8),
            ),
        ] {
            let fixture = WorkerFixture::new(paykit_content_lock()).await;
            fixture.seed_task().await;
            let verifier = PaymentVerifier(Mutex::new(PaymentResult::Ended(reason)));
            let worker = fixture.worker_with_paykit_verifier(&verifier, 3);
            worker.run_once().await.unwrap();

            *verifier.0.lock().unwrap() = PaymentResult::Paid;
            *fixture.clock.0.lock().unwrap() = submitted_at() + paid_after;
            assert_eq!(worker.run_once().await.unwrap(), WorkerTick::Idle);
            let stored = fixture
                .tasks
                .get_verification_task(&task_id())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(stored.status, VerificationTaskStatus::Expired);
            assert_eq!(stored.terminal_reason, Some(reason));
        }
    }

    #[tokio::test]
    async fn worker_fails_closed_on_invalid_paykit_status_response() {
        let fixture = WorkerFixture::new(content_lock(true)).await;
        fixture.seed_task().await;
        let verifier = InvalidPaykitStatusVerifier;
        let worker = fixture.worker_with_verifier(&verifier);

        assert_eq!(
            worker.run_once().await.unwrap(),
            WorkerTick::Failed(task_id())
        );
        let stored = fixture
            .tasks
            .get_verification_task(&task_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, VerificationTaskStatus::Failed);
        assert_eq!(
            stored.failure_message,
            Some("verification failed".to_owned())
        );
        assert!(
            fixture
                .entitlements
                .get_verified_proof_bundle(&creator(), &bundle_id())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn worker_without_dev_static_registration_fails_dev_static_tasks() {
        let fixture = WorkerFixture::new(content_lock(true)).await;
        fixture.seed_task().await;
        let worker = fixture.worker_without_dev_static_registration();

        let tick = worker.run_once().await.unwrap();

        assert_eq!(tick, WorkerTick::Failed(task_id()));
        let stored = fixture
            .tasks
            .get_verification_task(&task_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(stored.status, VerificationTaskStatus::Failed);
        assert_eq!(
            stored.failure_message,
            Some("verification failed".to_owned())
        );
        assert!(
            fixture
                .entitlements
                .get_verified_proof_bundle(&creator(), &bundle_id())
                .await
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn worker_from_state_registers_dev_static_only_in_dev_mode() {
        let dev_state =
            AppState::new_empty_in_memory(runtime_config(RuntimeEnvironment::Development));
        let production_state =
            AppState::new_empty_in_memory(runtime_config(RuntimeEnvironment::Production));

        assert!(VerificationWorker::from_state(&dev_state).allow_dev_static_verifier);
        assert!(!VerificationWorker::from_state(&production_state).allow_dev_static_verifier);
    }

    #[tokio::test]
    async fn worker_stops_on_shutdown() {
        let fixture = WorkerFixture::empty();
        let worker = fixture.worker();
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        shutdown_tx.send(true).unwrap();

        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            worker.run_until_shutdown(shutdown_rx),
        )
        .await
        .expect("worker should stop promptly on shutdown")
        .unwrap();
    }

    #[test]
    fn pending_verification_retry_is_independent_of_queue_polling() {
        assert_eq!(retry_delay(false, 3), time::Duration::seconds(30));
        assert_eq!(retry_delay(true, 3), time::Duration::seconds(3));
    }

    #[test]
    fn worker_timing_labels_are_stable_and_low_cardinality() {
        assert_eq!(TimingWorker::Verification.as_str(), "verification");
        assert_eq!(TimingWorker::InvoiceAdmission.as_str(), "invoice_admission");
        assert_eq!(TimingStage::Claim.as_str(), "claim");
        assert_eq!(TimingStage::Verification.as_str(), "verification");
        assert_eq!(TimingStage::PaykitStatus.as_str(), "paykit_status");
        assert_eq!(
            TimingStage::EntitlementPublication.as_str(),
            "entitlement_publication"
        );
        assert_eq!(TimingStage::PaykitInvoice.as_str(), "paykit_invoice");
        assert_eq!(
            TimingStage::AdmissionPersistence.as_str(),
            "admission_persistence"
        );
        assert_eq!(TimingStage::RetrySchedule.as_str(), "retry_schedule");
        assert_eq!(TimingStage::Task.as_str(), "task");
        assert_eq!(TimingOutcome::Claimed.as_str(), "claimed");
        assert_eq!(TimingOutcome::Completed.as_str(), "completed");
        assert_eq!(TimingOutcome::Expired.as_str(), "expired");
        assert_eq!(TimingOutcome::RetryRequired.as_str(), "retry_required");
        assert_eq!(TimingOutcome::RetryScheduled.as_str(), "retry_scheduled");
        assert_eq!(TimingOutcome::Failed.as_str(), "failed");
        assert_eq!(TimingOutcome::ClaimLost.as_str(), "claim_lost");
        assert_eq!(TimingOutcome::Error.as_str(), "error");
    }

    #[tokio::test]
    async fn worker_tick_debug_does_not_expose_submitted_proof_payload() {
        let fixture = WorkerFixture::new(content_lock_with_payload(json_secret_payload())).await;
        fixture.seed_task_with_payload(json_secret_payload()).await;
        let worker = fixture.worker();

        let tick = worker.run_once().await.unwrap();
        let debug = format!("{tick:?}");

        assert!(!debug.contains("super-secret-proof-token"));
    }

    struct WorkerFixture {
        task: VerificationTaskRecord,
        tasks: Arc<InMemoryVerificationTaskRepository>,
        claimer: InMemoryVerificationTaskClaimer,
        content_locks: InMemoryContentLockRepository,
        entitlements: InMemoryEntitlementRepository,
        verifier: DevStaticVerifier,
        clock: FixedClock,
    }

    impl WorkerFixture {
        fn empty() -> Self {
            let tasks = Arc::new(InMemoryVerificationTaskRepository::new());
            Self {
                task: task_for(&content_lock(true), json_secret_payload()),
                claimer: InMemoryVerificationTaskClaimer::with_task_repository(
                    vec![],
                    tasks.clone(),
                ),
                tasks,
                content_locks: InMemoryContentLockRepository::new(),
                entitlements: InMemoryEntitlementRepository::new(),
                verifier: DevStaticVerifier,
                clock: FixedClock(Mutex::new(submitted_at())),
            }
        }

        async fn new(content_lock: ContentLock) -> Self {
            let task = task_for(&content_lock, json_secret_payload());
            let tasks = Arc::new(InMemoryVerificationTaskRepository::new());
            let fixture = Self {
                task: task.clone(),
                claimer: InMemoryVerificationTaskClaimer::with_task_repository(
                    vec![task],
                    tasks.clone(),
                ),
                tasks,
                content_locks: InMemoryContentLockRepository::new(),
                entitlements: InMemoryEntitlementRepository::new(),
                verifier: DevStaticVerifier,
                clock: FixedClock(Mutex::new(submitted_at())),
            };
            fixture.seed_content_lock(content_lock).await;
            fixture
        }

        fn worker(&self) -> VerificationWorker<'_> {
            self.worker_with_verifier(&self.verifier)
        }

        fn worker_with_verifier<'a>(
            &'a self,
            verifier: &'a dyn CriterionVerifier,
        ) -> VerificationWorker<'a> {
            VerificationWorker::new(
                self.tasks.as_ref(),
                &self.claimer,
                &self.content_locks,
                &self.entitlements,
                verifier,
                None,
                true,
                &self.clock,
                LockServerPubky::from_str(
                    "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo",
                )
                .unwrap(),
                "test-worker".to_owned(),
                std::time::Duration::from_millis(10),
                3,
                60,
            )
        }

        fn worker_with_paykit_verifier<'a>(
            &'a self,
            verifier: &'a dyn CriterionVerifier,
            retry_interval_seconds: u64,
        ) -> VerificationWorker<'a> {
            VerificationWorker::new(
                self.tasks.as_ref(),
                &self.claimer,
                &self.content_locks,
                &self.entitlements,
                &self.verifier,
                Some(verifier),
                true,
                &self.clock,
                LockServerPubky::from_str(
                    "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo",
                )
                .unwrap(),
                "test-worker".to_owned(),
                std::time::Duration::from_millis(10),
                retry_interval_seconds,
                60,
            )
        }

        fn worker_without_dev_static_registration(&self) -> VerificationWorker<'_> {
            VerificationWorker::new(
                self.tasks.as_ref(),
                &self.claimer,
                &self.content_locks,
                &self.entitlements,
                &self.verifier,
                None,
                false,
                &self.clock,
                LockServerPubky::from_str(
                    "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo",
                )
                .unwrap(),
                "test-worker".to_owned(),
                std::time::Duration::from_millis(10),
                3,
                60,
            )
        }

        async fn seed_task(&self) {
            self.tasks
                .insert_verification_task(self.task.clone())
                .await
                .unwrap();
        }

        async fn seed_task_with_payload(&self, payload: serde_json::Value) {
            let mut task = self.task.clone();
            task.submitted_proof_bundle.proofs[0].payload = payload;
            self.tasks.insert_verification_task(task).await.unwrap();
        }

        async fn seed_content_lock(&self, content_lock: ContentLock) {
            let path = content_lock.content_lock_path().unwrap();
            let creator = creator();
            self.content_locks
                .upsert_content_lock(creator, path, content_lock)
                .await
                .unwrap();
        }
    }

    struct FixedClock(Mutex<time::OffsetDateTime>);

    impl Clock for FixedClock {
        fn now(&self) -> time::OffsetDateTime {
            *self.0.lock().unwrap()
        }
    }

    /// Reports the state of a payment that a test can change.
    struct PaymentVerifier(Mutex<PaymentResult>);

    #[derive(Clone, Copy)]
    enum PaymentResult {
        Ended(VerificationTerminalReason),
        Unknown,
        Paid,
    }

    #[async_trait]
    impl CriterionVerifier for PaymentVerifier {
        async fn verify(
            &self,
            request: CriterionVerificationRequest,
        ) -> Result<CriterionVerificationOutcome, ApplicationError> {
            match *self.0.lock().unwrap() {
                PaymentResult::Ended(reason) => {
                    Ok(CriterionVerificationOutcome::TerminalUnsatisfied(reason))
                }
                PaymentResult::Unknown => Err(ApplicationError::PaykitPaymentStatusInvalidResponse),
                PaymentResult::Paid => Ok(CriterionVerificationOutcome::Satisfied(
                    CriterionVerificationResult {
                        criterion_id: request.criterion.criterion_id,
                        satisfied: true,
                        verified_at: request.verified_at,
                        verified_by: request.verified_by,
                        verifier_type: request.criterion.verifier_type,
                    },
                )),
            }
        }
    }

    #[derive(Default)]
    struct RetryOnceVerifier {
        returned_pending: AtomicBool,
    }

    #[async_trait]
    impl CriterionVerifier for RetryOnceVerifier {
        async fn verify(
            &self,
            request: CriterionVerificationRequest,
        ) -> Result<CriterionVerificationOutcome, ApplicationError> {
            if !self.returned_pending.swap(true, Ordering::SeqCst) {
                return Ok(CriterionVerificationOutcome::Pending);
            }
            DevStaticVerifier.verify(request).await
        }
    }

    struct ConflictVerifier;

    #[async_trait]
    impl CriterionVerifier for ConflictVerifier {
        async fn verify(
            &self,
            _request: CriterionVerificationRequest,
        ) -> Result<CriterionVerificationOutcome, ApplicationError> {
            Err(ApplicationError::PaykitPaymentStatusConflict)
        }
    }

    struct InvalidPaykitStatusVerifier;

    #[async_trait]
    impl CriterionVerifier for InvalidPaykitStatusVerifier {
        async fn verify(
            &self,
            _request: CriterionVerificationRequest,
        ) -> Result<CriterionVerificationOutcome, ApplicationError> {
            Err(ApplicationError::PaykitPaymentStatusInvalidResponse)
        }
    }

    fn task_for(content_lock: &ContentLock, payload: serde_json::Value) -> VerificationTaskRecord {
        VerificationTaskRecord {
            task_id: task_id(),
            creator: creator(),
            submitted_proof_bundle: submitted_proof_bundle_for(content_lock, payload),
            status: VerificationTaskStatus::Pending,
            submitted_at: submitted_at(),
            started_at: None,
            completed_at: None,
            failure_message: None,
            terminal_reason: None,
            entitlement_to_publish: None,
        }
    }

    fn submitted_proof_bundle_for(
        content_lock: &ContentLock,
        payload: serde_json::Value,
    ) -> SubmittedProofBundle {
        SubmittedProofBundle {
            version: SUBMITTED_PROOF_BUNDLE_VERSION,
            bundle_id: bundle_id(),
            pubky_lock_resource: PubkyLockResource::new(
                creator(),
                content_lock.content_lock_path().unwrap(),
            ),
            reader_public_key: None,
            client_reference: None,
            proofs: vec![Proof {
                criterion_id: "criterion-1".to_owned(),
                verifier_type: content_lock.criteria[0].verifier_type,
                payload,
            }],
        }
    }

    fn content_lock(satisfied: bool) -> ContentLock {
        content_lock_with_payload(serde_json::json!({ "satisfied": satisfied }))
    }

    fn paykit_content_lock() -> ContentLock {
        let mut content_lock = content_lock(true);
        content_lock.criteria[0].verifier_type = VerifierType::PaykitPayment;
        content_lock.criteria[0].params = serde_json::json!({
            "recipient_pubky": creator().to_string(),
            "amount": "50000",
            "asset": "BTC"
        });
        content_lock
    }

    fn content_lock_with_payload(params: serde_json::Value) -> ContentLock {
        ContentLock {
            version: CONTENT_LOCK_VERSION,
            creator: creator(),
            primary_resource: Some(GuardedResource {
                path: "/priv/app.locks/content/hello.txt".to_owned(),
                hash: GuardedResourceHash::from_bytes([7; 32]),
                content_type: "text/plain".to_owned(),
                size: 13,
            }),
            secondary_resources: Default::default(),
            criteria: vec![Criterion {
                criterion_id: "criterion-1".to_owned(),
                verifier_type: VerifierType::DevStatic,
                params,
            }],
            lock_logic: LockLogic::All {
                criteria: vec!["criterion-1".to_owned()],
            },
            access_policy: AccessPolicy {
                requested_credential_ttl_seconds: 900,
            },
            lock_server: LockServerConfig {
                override_: Some(
                    LockServerPubky::from_str(
                        "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo",
                    )
                    .unwrap(),
                ),
            },
            created_at: submitted_at(),
        }
    }

    fn runtime_config(environment: RuntimeEnvironment) -> LockServerRuntimeConfig {
        LockServerRuntimeConfig {
            bind_addr: "127.0.0.1:0".parse().unwrap(),
            credentials: LockServerCredentialsConfig {
                lock_server_secret_key: "/tmp/lock-server-test-secret.sess".into(),
                lock_server_public_key: LockServerPubky::from_str(
                    "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo",
                )
                .unwrap(),
                max_ttl_seconds: 3600,
            },
            worker: WorkerConfig {
                enabled: true,
                poll_interval_ms: 10,
                paykit_payment_retry_interval_seconds: std::num::NonZeroU64::new(3).unwrap(),
                claim_timeout_seconds: 60,
                worker_id: "test-worker".to_owned(),
            },
            database: DatabaseConfig {
                url: "postgres://locks:locks@localhost/locks_test".to_owned(),
                max_connections: 1,
                run_migrations_on_startup: false,
            },
            runtime: RuntimeConfig { environment },
            creator_authority_acquisition:
                crate::config::CreatorAuthorityAcquisitionConfig::default(),
            reader_auth: crate::config::ReaderAuthConfig::default(),
            secrets: SecretsConfig::default(),
            logging: LoggingConfig::default(),
            pubky: PubkyConfig::default(),
            pkdns: crate::config::PkdnsConfig::default(),
            rate_limits: RateLimitsConfig::default(),
            content_locks: ContentLocksConfig::default(),
            deletion: crate::config::DeletionConfig::default(),
            deletion_worker: crate::config::DeletionWorkerConfig::default(),
            paykit: None,
            nexus: None,
        }
    }

    fn json_secret_payload() -> serde_json::Value {
        serde_json::json!({ "token": "super-secret-proof-token" })
    }

    fn task_id() -> TaskId {
        TaskId::from_str(TASK_ID).unwrap()
    }

    fn bundle_id() -> BundleId {
        BundleId::from_str(BUNDLE_ID).unwrap()
    }

    fn creator() -> CreatorPubky {
        CreatorPubky::from_str("pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy").unwrap()
    }

    fn submitted_at() -> time::OffsetDateTime {
        datetime!(2026-05-29 12:00:00 UTC)
    }
}
