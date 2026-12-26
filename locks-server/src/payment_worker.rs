use std::sync::Arc;
use std::time::Duration;

use locks_core::ids::TaskId;
use locks_service::application::errors::ApplicationError;
use locks_service::application::models::{
    PaymentInvoiceState, PaymentOperationalErrorCategory, PaymentProviderCreateRequest,
    PaymentRootState, PaymentTaskRecord, PaymentTaskSnapshot, PaymentTaskSnapshotV1,
    VerificationTaskStatus, VerificationTerminalReason, payment_recheck_delay,
};
use locks_service::application::payment_v2_reducer::{
    recheck_payment_snapshot, reduce_payment_answer, reduce_payment_snapshot,
};
use locks_service::application::ports::{
    Clock, EntitlementRepository, PaymentProviderClient, PaymentProviderError,
    PaymentProviderErrorKind, PaymentTaskClaimer,
};

const BACKOFF_SECONDS: [u64; 6] = [1, 2, 4, 8, 16, 30];
const STATUS_REPOLL_SECONDS: i64 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PaymentWorkerTick {
    Idle,
    RetryScheduled(TaskId),
    Terminal(TaskId),
    PublicationDeferred(TaskId),
    ClaimLost,
}

pub struct PaymentVerificationWorker {
    claimer: Arc<dyn PaymentTaskClaimer>,
    entitlements: Arc<dyn EntitlementRepository>,
    provider: Arc<dyn PaymentProviderClient>,
    clock: Arc<dyn Clock>,
    worker_id: String,
    claim_timeout: time::Duration,
}

impl PaymentVerificationWorker {
    pub fn new(
        claimer: Arc<dyn PaymentTaskClaimer>,
        entitlements: Arc<dyn EntitlementRepository>,
        provider: Arc<dyn PaymentProviderClient>,
        clock: Arc<dyn Clock>,
        worker_id: String,
        claim_timeout: time::Duration,
    ) -> Self {
        Self {
            claimer,
            entitlements,
            provider,
            clock,
            worker_id,
            claim_timeout,
        }
    }

    pub async fn run_once(&self) -> Result<PaymentWorkerTick, ApplicationError> {
        self.run_once_with_shutdown(None).await
    }

    async fn run_once_with_shutdown(
        &self,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<PaymentWorkerTick, ApplicationError> {
        if shutdown.is_some_and(|shutdown| *shutdown.borrow()) {
            return Ok(PaymentWorkerTick::Idle);
        }
        let claim_now = self.clock.now();
        let Some(claim) = self
            .claimer
            .claim_next_payment_task(&self.worker_id, claim_now, claim_now + self.claim_timeout)
            .await?
        else {
            return Ok(PaymentWorkerTick::Idle);
        };
        let task_id = claim.task.task_id;
        let claim_token = claim.claim_token;
        let expected_revision = claim.task.evaluator_revision;
        if shutdown.is_some_and(|shutdown| *shutdown.borrow()) {
            self.claimer
                .release_claimed_payment_task(&task_id, &self.worker_id, &claim_token)
                .await?;
            return Ok(PaymentWorkerTick::ClaimLost);
        }
        if claim.task.status == VerificationTaskStatus::PublishingEntitlement {
            return self
                .publish(claim.task, claim_token, expected_revision, shutdown)
                .await;
        }
        if matches!(
            claim.task.status,
            VerificationTaskStatus::Expired | VerificationTaskStatus::Failed
        ) {
            return self.recheck(claim.task, claim_token, shutdown).await;
        }
        if claim.task.snapshot.as_v1().root != PaymentRootState::Pending {
            return self
                .persist(
                    task_id,
                    claim_token,
                    expected_revision,
                    claim.task.snapshot,
                    self.clock.now(),
                    shutdown,
                )
                .await;
        }
        let mut snapshot = claim.task.snapshot;
        let asked_at = self.clock.now();
        if snapshot.as_v1().invoice == PaymentInvoiceState::Pending {
            if asked_at >= snapshot.as_v1().deadline_at {
                reduce_payment_snapshot(snapshot_v1_mut(&mut snapshot), asked_at)
                    .map_err(invalid_snapshot)?;
                return self
                    .persist(
                        task_id,
                        claim_token,
                        expected_revision,
                        snapshot,
                        asked_at,
                        shutdown,
                    )
                    .await;
            }
            let current = snapshot.as_v1();
            let request = PaymentProviderCreateRequest {
                bundle_id: current.bundle_id.clone(),
                lock_resource: current.pubky_lock_resource.clone(),
                reader: current.reader.clone(),
                payment: current.payment.clone(),
                deadline: current.deadline_at,
            };
            match self.provider.create_invoice(&request).await {
                Ok(created) => {
                    let now = self.clock.now();
                    if snapshot_v1_mut(&mut snapshot)
                        .apply_create_response(
                            created.invoice_created_at,
                            created.proposal_expires_at,
                            created.deadline,
                        )
                        .is_err()
                    {
                        snapshot_v1_mut(&mut snapshot).root = PaymentRootState::Failed(
                            VerificationTerminalReason::InvalidVerifierResponse,
                        );
                        return self
                            .persist(
                                task_id,
                                claim_token,
                                expected_revision,
                                snapshot,
                                now,
                                shutdown,
                            )
                            .await;
                    }
                    if now >= request.deadline {
                        reduce_payment_snapshot(snapshot_v1_mut(&mut snapshot), now)
                            .map_err(invalid_snapshot)?;
                        return self
                            .persist(
                                task_id,
                                claim_token,
                                expected_revision,
                                snapshot,
                                now,
                                shutdown,
                            )
                            .await;
                    }
                    return self
                        .schedule(
                            task_id,
                            claim_token,
                            expected_revision,
                            snapshot,
                            now,
                            (now + time::Duration::milliseconds(1)).min(request.deadline),
                        )
                        .await;
                }
                Err(error) => {
                    return self
                        .handle_provider_error(
                            task_id,
                            claim_token,
                            expected_revision,
                            snapshot,
                            error,
                            self.clock.now(),
                            shutdown,
                        )
                        .await;
                }
            }
        }

        let identity = snapshot.as_v1();
        match self
            .provider
            .invoice_status(&identity.creator, &identity.bundle_id)
            .await
        {
            Ok(status) => {
                let now = self.clock.now();
                if snapshot_v1_mut(&mut snapshot).apply_status(status).is_err() {
                    snapshot_v1_mut(&mut snapshot).root = PaymentRootState::Failed(
                        VerificationTerminalReason::InvalidVerifierResponse,
                    );
                    return self
                        .persist(
                            task_id,
                            claim_token,
                            expected_revision,
                            snapshot,
                            now,
                            shutdown,
                        )
                        .await;
                }
                reduce_payment_answer(snapshot_v1_mut(&mut snapshot), now)
                    .map_err(invalid_snapshot)?;
                if snapshot.as_v1().root == PaymentRootState::Pending {
                    let due = next_status_request(snapshot.as_v1().deadline_at, asked_at, now);
                    self.schedule(task_id, claim_token, expected_revision, snapshot, now, due)
                        .await
                } else {
                    self.persist(
                        task_id,
                        claim_token,
                        expected_revision,
                        snapshot,
                        now,
                        shutdown,
                    )
                    .await
                }
            }
            Err(error) => {
                self.handle_provider_error(
                    task_id,
                    claim_token,
                    expected_revision,
                    snapshot,
                    error,
                    self.clock.now(),
                    shutdown,
                )
                .await
            }
        }
    }

    /// Asks once more whether a task that ran out of time was paid by its deadline.
    ///
    /// Any other answer leaves the task as it ended and only plans the next check.
    async fn recheck(
        &self,
        task: PaymentTaskRecord,
        claim_token: uuid::Uuid,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<PaymentWorkerTick, ApplicationError> {
        let ended = task.snapshot.as_v1();
        let answer = self
            .provider
            .invoice_status(&ended.creator, &ended.bundle_id)
            .await;
        let now = self.clock.now();
        let paid = match answer {
            Ok(status) => recheck_payment_snapshot(ended, status, now).unwrap_or_else(|error| {
                tracing::warn!(task_id = %task.task_id, %error, "payment check was not usable");
                None
            }),
            Err(error) => {
                tracing::debug!(task_id = %task.task_id, kind = ?error.kind, "payment check failed");
                None
            }
        };
        if let Some(paid) = paid {
            return self
                .persist(
                    task.task_id,
                    claim_token,
                    task.evaluator_revision,
                    PaymentTaskSnapshot::V1(paid),
                    now,
                    shutdown,
                )
                .await;
        }
        let ended_at = task.completed_at.unwrap_or(ended.deadline_at);
        self.schedule(
            task.task_id,
            claim_token,
            task.evaluator_revision,
            task.snapshot,
            now,
            now + payment_recheck_delay(ended_at, now),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_provider_error(
        &self,
        task_id: TaskId,
        claim_token: uuid::Uuid,
        expected_revision: u64,
        mut snapshot: PaymentTaskSnapshot,
        error: PaymentProviderError,
        observed_at: time::OffsetDateTime,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<PaymentWorkerTick, ApplicationError> {
        match error.kind {
            PaymentProviderErrorKind::InvalidResponse => {
                snapshot_v1_mut(&mut snapshot).root =
                    PaymentRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse);
                self.persist(
                    task_id,
                    claim_token,
                    expected_revision,
                    snapshot,
                    observed_at,
                    shutdown,
                )
                .await
            }
            PaymentProviderErrorKind::Conflict => {
                snapshot_v1_mut(&mut snapshot).root =
                    PaymentRootState::Failed(VerificationTerminalReason::VerificationConflict);
                self.persist(
                    task_id,
                    claim_token,
                    expected_revision,
                    snapshot,
                    observed_at,
                    shutdown,
                )
                .await
            }
            PaymentProviderErrorKind::NotFound | PaymentProviderErrorKind::Retryable => {
                let state = snapshot_v1_mut(&mut snapshot);
                let failure_at = observed_at.min(state.deadline_at);
                state.operational_failure_count = state.operational_failure_count.saturating_add(1);
                state.operational_failure_total = state.operational_failure_total.saturating_add(1);
                state.operational_first_failure_at.get_or_insert(failure_at);
                state.operational_last_failure_at = Some(failure_at);
                state.operational_last_category = Some(PaymentOperationalErrorCategory::Transport);
                if observed_at >= state.deadline_at {
                    state.next_due_at = None;
                    reduce_payment_snapshot(state, observed_at).map_err(invalid_snapshot)?;
                    if state.root == PaymentRootState::Pending {
                        let due =
                            observed_at + payment_recheck_delay(state.deadline_at, observed_at);
                        return self
                            .schedule(
                                task_id,
                                claim_token,
                                expected_revision,
                                snapshot,
                                observed_at,
                                due,
                            )
                            .await;
                    }
                    return self
                        .persist(
                            task_id,
                            claim_token,
                            expected_revision,
                            snapshot,
                            observed_at,
                            shutdown,
                        )
                        .await;
                }
                let index = usize::try_from(state.operational_failure_count.saturating_sub(1))
                    .unwrap_or(usize::MAX)
                    .min(BACKOFF_SECONDS.len() - 1);
                let seconds = error
                    .retry_after_seconds
                    .unwrap_or(BACKOFF_SECONDS[index])
                    .clamp(1, 60);
                let due = (observed_at
                    + time::Duration::seconds(i64::try_from(seconds).unwrap_or(60)))
                .min(state.deadline_at);
                state.next_due_at = Some(due);
                self.schedule(
                    task_id,
                    claim_token,
                    expected_revision,
                    snapshot,
                    observed_at,
                    due,
                )
                .await
            }
        }
    }

    async fn persist(
        &self,
        task_id: TaskId,
        claim_token: uuid::Uuid,
        expected_revision: u64,
        snapshot: PaymentTaskSnapshot,
        now: time::OffsetDateTime,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<PaymentWorkerTick, ApplicationError> {
        let persisted = self
            .claimer
            .persist_claimed_payment_snapshot(
                &task_id,
                &self.worker_id,
                &claim_token,
                now,
                expected_revision,
                snapshot,
            )
            .await?;
        let Some(persisted) = persisted else {
            return Ok(PaymentWorkerTick::ClaimLost);
        };
        if persisted.status == VerificationTaskStatus::PublishingEntitlement {
            self.publish(persisted, claim_token, expected_revision + 1, shutdown)
                .await
        } else {
            Ok(PaymentWorkerTick::Terminal(task_id))
        }
    }

    async fn schedule(
        &self,
        task_id: TaskId,
        claim_token: uuid::Uuid,
        expected_revision: u64,
        snapshot: PaymentTaskSnapshot,
        now: time::OffsetDateTime,
        due: time::OffsetDateTime,
    ) -> Result<PaymentWorkerTick, ApplicationError> {
        let persisted = self
            .claimer
            .schedule_payment_task_retry(
                &task_id,
                &self.worker_id,
                &claim_token,
                now,
                expected_revision,
                snapshot,
                due,
            )
            .await?;
        Ok(if persisted.is_some() {
            PaymentWorkerTick::RetryScheduled(task_id)
        } else {
            PaymentWorkerTick::ClaimLost
        })
    }

    async fn publish(
        &self,
        task: PaymentTaskRecord,
        claim_token: uuid::Uuid,
        expected_revision: u64,
        shutdown: Option<&tokio::sync::watch::Receiver<bool>>,
    ) -> Result<PaymentWorkerTick, ApplicationError> {
        let task_id = task.task_id;
        let payload = task.entitlement_to_publish.ok_or_else(|| {
            storage("publishing payment task is missing durable entitlement payload")
        })?;
        let publication_token = task
            .entitlement_publication_token
            .ok_or_else(|| storage("publishing payment task is missing external-effect fence"))?;
        let Some(mut action) = self
            .claimer
            .acquire_payment_publication_action(
                &task_id,
                &self.worker_id,
                &claim_token,
                expected_revision,
                publication_token,
            )
            .await?
        else {
            return Ok(PaymentWorkerTick::ClaimLost);
        };
        if shutdown.is_some_and(|shutdown| *shutdown.borrow()) {
            action.release().await?;
            self.claimer
                .release_claimed_payment_task(&task_id, &self.worker_id, &claim_token)
                .await?;
            return Ok(PaymentWorkerTick::ClaimLost);
        }
        let outcome = async {
            let existing = match self
                .entitlements
                .get_verified_proof_bundle_v2(&payload.creator, &payload.bundle_id)
                .await
            {
                Ok(existing) => existing,
                Err(_) => return Ok(PaymentWorkerTick::PublicationDeferred(task_id)),
            };
            match existing {
                Some(existing) if existing == payload => {}
                Some(_) => {
                    return Err(storage(
                        "published v2 entitlement conflicts with durable payment payload",
                    ));
                }
                None => {
                    if self
                        .entitlements
                        .insert_verified_proof_bundle_v2(payload.clone())
                        .await
                        .is_err()
                    {
                        return Ok(PaymentWorkerTick::PublicationDeferred(task_id));
                    }
                    if self
                        .entitlements
                        .get_verified_proof_bundle_v2(&payload.creator, &payload.bundle_id)
                        .await
                        .ok()
                        .flatten()
                        .as_ref()
                        != Some(&payload)
                    {
                        return Ok(PaymentWorkerTick::PublicationDeferred(task_id));
                    }
                }
            }
            Ok(if action.complete().await?.is_some() {
                PaymentWorkerTick::Terminal(task_id)
            } else {
                PaymentWorkerTick::ClaimLost
            })
        }
        .await;
        let released = action.release().await;
        match (outcome, released) {
            (Err(error), _) => Err(error),
            (Ok(_), Err(error)) => Err(error),
            (Ok(tick), Ok(())) => Ok(tick),
        }
    }

    pub async fn run_until_shutdown(
        &self,
        mut shutdown: tokio::sync::watch::Receiver<bool>,
        poll_interval: Duration,
    ) -> Result<(), ApplicationError> {
        loop {
            if *shutdown.borrow() {
                return Ok(());
            }
            let tick = self.run_once_with_shutdown(Some(&shutdown)).await?;
            if matches!(
                tick,
                PaymentWorkerTick::Idle | PaymentWorkerTick::PublicationDeferred(_)
            ) {
                tokio::select! {
                    changed = shutdown.changed() => if changed.is_err() || *shutdown.borrow() { return Ok(()); },
                    _ = tokio::time::sleep(poll_interval) => {}
                }
            }
        }
    }
}

/// When to ask again for the status of a payment that is still pending.
///
/// An answer that was requested before the deadline doesn't tell how the payment stood at the
/// deadline, so another request follows at once.
pub(crate) fn next_status_request(
    deadline: time::OffsetDateTime,
    asked_at: time::OffsetDateTime,
    now: time::OffsetDateTime,
) -> time::OffsetDateTime {
    if now < deadline {
        (now + time::Duration::seconds(STATUS_REPOLL_SECONDS)).min(deadline)
    } else if asked_at < deadline {
        now + time::Duration::milliseconds(1)
    } else {
        now + payment_recheck_delay(deadline, now)
    }
}

fn snapshot_v1_mut(snapshot: &mut PaymentTaskSnapshot) -> &mut PaymentTaskSnapshotV1 {
    match snapshot {
        PaymentTaskSnapshot::V1(snapshot) => snapshot,
    }
}
fn invalid_snapshot(message: String) -> ApplicationError {
    storage(format!("invalid payment worker snapshot: {message}"))
}
fn storage(message: impl Into<String>) -> ApplicationError {
    ApplicationError::Storage {
        message: message.into(),
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;
    use locks_core::ids::{BundleId, CreatorPubky, LockHash, LockId, PubkyLockResource, TaskId};
    use locks_core::lock_policy::PaymentPolicyV2;
    use locks_core::verification::{
        SUBMITTED_PROOF_BUNDLE_V2_VERSION, SubmittedProofBundleV2, VerifiedProofBundle,
        VerifiedProofBundleV2,
    };
    use locks_service::application::models::{
        BitcoinOutpointV2, FIRST_PAYMENT_RECHECK_DELAY, PAYMENT_RECHECK_PERIOD, PaymentAssetV2,
        PaymentInvoiceState, PaymentProviderStatus, PaymentRequestStateV2, PaymentSampleStatusV2,
        PaymentSampleV2, PaymentStateV2, UsdtArbitrumEvidenceV2, VerificationTaskStatus,
    };
    use locks_service::application::ports::{
        AdmitPaymentTask, PaymentProviderCreateResponse, PaymentTaskRepository,
    };
    use locks_service::infrastructure::memory::{
        entitlements::InMemoryEntitlementRepository, payment_tasks::InMemoryPaymentTaskRepository,
        verification_task_deletion_fence::InMemoryVerificationTaskDeletionFence,
    };
    use time::macros::datetime;

    use super::*;

    const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
    const READER: &str = "pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky";
    const BUNDLE: &str = "000G40R40M30E209185GR38E1W";
    const ACCEPTED: time::OffsetDateTime = datetime!(2026-11-05 12:00:00 UTC);
    const DEADLINE: time::OffsetDateTime = datetime!(2026-11-05 12:05:00 UTC);

    #[derive(Debug)]
    struct MutableClock(Mutex<time::OffsetDateTime>);

    impl MutableClock {
        fn set(&self, now: time::OffsetDateTime) {
            *self.0.lock().unwrap() = now;
        }
    }

    impl Clock for MutableClock {
        fn now(&self) -> time::OffsetDateTime {
            *self.0.lock().unwrap()
        }
    }

    struct CreateProvider {
        response: Result<PaymentProviderCreateResponse, PaymentProviderError>,
        clock: Arc<MutableClock>,
        complete_at: Option<time::OffsetDateTime>,
        create_calls: AtomicUsize,
    }

    #[async_trait]
    impl PaymentProviderClient for CreateProvider {
        async fn create_invoice(
            &self,
            request: &PaymentProviderCreateRequest,
        ) -> Result<PaymentProviderCreateResponse, PaymentProviderError> {
            assert!(self.clock.now() < request.deadline);
            self.create_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(complete_at) = self.complete_at {
                self.clock.set(complete_at);
            }
            self.response
        }

        async fn invoice_status(
            &self,
            _creator: &CreatorPubky,
            _bundle_id: &BundleId,
        ) -> Result<locks_service::application::models::PaymentProviderStatus, PaymentProviderError>
        {
            panic!("invoice status is not expected in create-response tests")
        }
    }

    fn valid_create_response() -> PaymentProviderCreateResponse {
        create_response(DEADLINE)
    }

    /// The response for a purchase that has five minutes until `deadline`.
    fn create_response(deadline: time::OffsetDateTime) -> PaymentProviderCreateResponse {
        PaymentProviderCreateResponse {
            invoice_created_at: deadline - time::Duration::seconds(299),
            proposal_expires_at: deadline - time::Duration::seconds(240),
            deadline,
        }
    }

    fn repository_with_clock(clock: Arc<MutableClock>) -> Arc<InMemoryPaymentTaskRepository> {
        let fence = Arc::new(InMemoryVerificationTaskDeletionFence::with_clock(clock));
        Arc::new(InMemoryPaymentTaskRepository::with_deletion_fence(fence))
    }

    async fn admit(repository: &InMemoryPaymentTaskRepository) -> PaymentTaskRecord {
        admit_purchase(repository, 1, BUNDLE, "BTC", 1).await
    }

    async fn admit_purchase(
        repository: &InMemoryPaymentTaskRepository,
        number: u8,
        bundle_id: &str,
        asset: &str,
        minimum_confirmations: u8,
    ) -> PaymentTaskRecord {
        let creator = CreatorPubky::from_str(CREATOR).unwrap();
        let lock_hash = [7; 32];
        let resource = PubkyLockResource::from_str(&format!(
            "{CREATOR}/pub/app.locks/{}.json",
            LockId::from_hash(LockHash::from_bytes(lock_hash))
        ))
        .unwrap();
        repository
            .admit_payment_task(AdmitPaymentTask {
                task_id: TaskId::from_str(&format!("123e4567-e89b-42d3-a456-42661417400{number}"))
                    .unwrap(),
                submitted_proof_bundle: SubmittedProofBundleV2 {
                    version: SUBMITTED_PROOF_BUNDLE_V2_VERSION,
                    bundle_id: BundleId::from_str(bundle_id).unwrap(),
                    pubky_lock_resource: resource,
                    reader_pubky: Some(CreatorPubky::from_str(READER).unwrap()),
                },
                lock_hash,
                payment: PaymentPolicyV2 {
                    recipient_pubky: creator,
                    amount: "50000".to_owned(),
                    asset: asset.to_owned(),
                    minimum_confirmations,
                },
                verification_window_seconds: 300,
            })
            .await
            .unwrap()
    }

    fn worker(
        repository: Arc<InMemoryPaymentTaskRepository>,
        provider: Arc<CreateProvider>,
        clock: Arc<MutableClock>,
    ) -> PaymentVerificationWorker {
        PaymentVerificationWorker::new(
            repository,
            Arc::new(InMemoryEntitlementRepository::new()),
            provider,
            clock,
            "payment-worker".to_owned(),
            time::Duration::minutes(10),
        )
    }

    #[tokio::test]
    async fn create_response_at_or_after_deadline_is_persisted_before_terminalization() {
        for complete_at in [DEADLINE, DEADLINE + time::Duration::milliseconds(1)] {
            let clock = Arc::new(MutableClock(Mutex::new(ACCEPTED)));
            let repository = repository_with_clock(clock.clone());
            let admitted = admit(&repository).await;
            let provider = Arc::new(CreateProvider {
                response: Ok(valid_create_response()),
                clock: clock.clone(),
                complete_at: Some(complete_at),
                create_calls: AtomicUsize::new(0),
            });

            assert_eq!(
                worker(repository.clone(), provider.clone(), clock)
                    .run_once()
                    .await
                    .unwrap(),
                PaymentWorkerTick::Terminal(admitted.task_id)
            );
            assert_eq!(provider.create_calls.load(Ordering::SeqCst), 1);

            let persisted = repository
                .get_payment_task_by_handle(
                    &CreatorPubky::from_str(CREATOR).unwrap(),
                    &BundleId::from_str(BUNDLE).unwrap(),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(persisted.status, VerificationTaskStatus::Failed);
            assert!(matches!(
                persisted.snapshot.as_v1().invoice,
                PaymentInvoiceState::Created { .. }
            ));
            assert_eq!(
                persisted.snapshot.as_v1().root,
                PaymentRootState::Failed(
                    VerificationTerminalReason::VerificationUnavailableByDeadline
                )
            );
        }
    }

    #[tokio::test]
    async fn retryable_create_error_completing_after_deadline_terminalizes_durably() {
        let complete_at = DEADLINE + time::Duration::milliseconds(1);
        let clock = Arc::new(MutableClock(Mutex::new(ACCEPTED)));
        let repository = repository_with_clock(clock.clone());
        let admitted = admit(&repository).await;
        let provider = Arc::new(CreateProvider {
            response: Err(PaymentProviderError {
                kind: PaymentProviderErrorKind::Retryable,
                retry_after_seconds: None,
            }),
            clock: clock.clone(),
            complete_at: Some(complete_at),
            create_calls: AtomicUsize::new(0),
        });

        assert_eq!(
            worker(repository.clone(), provider, clock)
                .run_once()
                .await
                .unwrap(),
            PaymentWorkerTick::Terminal(admitted.task_id)
        );
        let persisted = repository
            .get_payment_task_by_handle(
                &CreatorPubky::from_str(CREATOR).unwrap(),
                &BundleId::from_str(BUNDLE).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.status, VerificationTaskStatus::Failed);
        assert_eq!(
            persisted.snapshot.as_v1().root,
            PaymentRootState::Failed(VerificationTerminalReason::VerificationUnavailableByDeadline)
        );
        assert_eq!(
            persisted.snapshot.as_v1().operational_last_failure_at,
            Some(DEADLINE)
        );
    }

    #[tokio::test]
    async fn create_response_binding_mismatch_terminalizes_without_application_error() {
        let clock = Arc::new(MutableClock(Mutex::new(ACCEPTED)));
        let repository = repository_with_clock(clock.clone());
        let admitted = admit(&repository).await;
        let mut response = valid_create_response();
        response.deadline += time::Duration::seconds(1);
        let provider = Arc::new(CreateProvider {
            response: Ok(response),
            clock: clock.clone(),
            complete_at: None,
            create_calls: AtomicUsize::new(0),
        });

        assert_eq!(
            worker(repository.clone(), provider, clock)
                .run_once()
                .await
                .unwrap(),
            PaymentWorkerTick::Terminal(admitted.task_id)
        );
        let persisted = repository
            .get_payment_task_by_handle(
                &CreatorPubky::from_str(CREATOR).unwrap(),
                &BundleId::from_str(BUNDLE).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.status, VerificationTaskStatus::Failed);
        assert_eq!(
            persisted.snapshot.as_v1().root,
            PaymentRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse)
        );
    }

    #[tokio::test]
    async fn retry_after_zero_schedules_a_positive_retry_delay() {
        let clock = Arc::new(MutableClock(Mutex::new(ACCEPTED)));
        let repository = repository_with_clock(clock.clone());
        let admitted = admit(&repository).await;
        let provider = Arc::new(CreateProvider {
            response: Err(PaymentProviderError {
                kind: PaymentProviderErrorKind::Retryable,
                retry_after_seconds: Some(0),
            }),
            clock: clock.clone(),
            complete_at: None,
            create_calls: AtomicUsize::new(0),
        });

        assert_eq!(
            worker(repository.clone(), provider, clock)
                .run_once()
                .await
                .unwrap(),
            PaymentWorkerTick::RetryScheduled(admitted.task_id)
        );
        let persisted = repository
            .get_payment_task_by_handle(
                &CreatorPubky::from_str(CREATOR).unwrap(),
                &BundleId::from_str(BUNDLE).unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(persisted.status, VerificationTaskStatus::Pending);
        assert_eq!(
            persisted.snapshot.as_v1().next_due_at,
            Some(ACCEPTED + time::Duration::seconds(1))
        );
    }

    type Answer = Result<PaymentProviderStatus, PaymentProviderError>;
    type AnswerAt = Box<dyn Fn(&BundleId, time::OffsetDateTime) -> Answer + Send + Sync>;

    /// Answers status requests depending on the time at which they arrive.
    struct StatusProvider {
        clock: Arc<MutableClock>,
        answer_at: AnswerAt,
        answer_takes: Mutex<time::Duration>,
        asked: Mutex<Vec<(BundleId, time::OffsetDateTime)>>,
    }

    impl StatusProvider {
        fn requests_for(&self, bundle_id: &str) -> Vec<time::OffsetDateTime> {
            self.asked
                .lock()
                .unwrap()
                .iter()
                .filter(|(bundle, _)| bundle.to_string() == bundle_id)
                .map(|(_, asked_at)| *asked_at)
                .collect()
        }
    }

    #[async_trait]
    impl PaymentProviderClient for StatusProvider {
        async fn create_invoice(
            &self,
            request: &PaymentProviderCreateRequest,
        ) -> Result<PaymentProviderCreateResponse, PaymentProviderError> {
            assert!(self.clock.now() < request.deadline);
            Ok(create_response(request.deadline))
        }

        async fn invoice_status(&self, _creator: &CreatorPubky, bundle_id: &BundleId) -> Answer {
            let asked_at = self.clock.now();
            self.asked
                .lock()
                .unwrap()
                .push((bundle_id.clone(), asked_at));
            let answer = (self.answer_at)(bundle_id, asked_at);
            self.clock
                .set(asked_at + *self.answer_takes.lock().unwrap());
            answer
        }
    }

    fn answer(
        bundle_id: &BundleId,
        request_state: PaymentRequestStateV2,
        payment_state: PaymentStateV2,
    ) -> PaymentProviderStatus {
        PaymentProviderStatus {
            creator: CreatorPubky::from_str(CREATOR).unwrap(),
            bundle_id: bundle_id.clone(),
            request_state,
            payment_state,
            invoice_created_at: valid_create_response().invoice_created_at,
            proposal_expires_at: valid_create_response().proposal_expires_at,
            deadline: DEADLINE,
            asset: PaymentAssetV2::Btc,
            minimum_confirmations: 1,
            current_sample: None,
            first_threshold_satisfied: None,
            bitcoin: None,
            usdt_arbitrum: None,
        }
    }

    fn proposed(bundle_id: &BundleId) -> PaymentProviderStatus {
        answer(
            bundle_id,
            PaymentRequestStateV2::Proposed,
            PaymentStateV2::Undetected,
        )
    }

    fn proposal_expired(bundle_id: &BundleId) -> PaymentProviderStatus {
        answer(
            bundle_id,
            PaymentRequestStateV2::ProposalExpired,
            PaymentStateV2::Undetected,
        )
    }

    /// A payment with the given confirmations that was first seen at `paid_at`.
    fn payment(
        bundle_id: &BundleId,
        paid_at: time::OffsetDateTime,
        confirmations: u8,
        minimum_confirmations: u8,
    ) -> PaymentProviderStatus {
        let sample = PaymentSampleV2 {
            observed_at: paid_at,
            status: if confirmations == 0 {
                PaymentSampleStatusV2::Detected
            } else {
                PaymentSampleStatusV2::Confirmed
            },
            outpoint: Some(BitcoinOutpointV2 {
                txid: "ab".repeat(32),
                vout: 0,
            }),
            confirmations,
            amount_matched: true,
        };
        PaymentProviderStatus {
            minimum_confirmations,
            current_sample: Some(sample.clone()),
            first_threshold_satisfied: (confirmations >= minimum_confirmations).then_some(sample),
            ..answer(
                bundle_id,
                PaymentRequestStateV2::Accepted,
                if confirmations == 0 {
                    PaymentStateV2::Detected
                } else {
                    PaymentStateV2::Confirmed
                },
            )
        }
    }

    /// The provider's answers to a purchase whose payment is still unknown at the deadline.
    fn unpaid(bundle_id: &BundleId, now: time::OffsetDateTime) -> PaymentProviderStatus {
        if now < DEADLINE + time::Duration::minutes(2) {
            proposed(bundle_id)
        } else {
            proposal_expired(bundle_id)
        }
    }

    #[derive(Default)]
    struct CountingEntitlements {
        inner: InMemoryEntitlementRepository,
        writes: AtomicUsize,
    }

    #[async_trait]
    impl EntitlementRepository for CountingEntitlements {
        async fn insert_verified_proof_bundle(
            &self,
            payload: VerifiedProofBundle,
        ) -> Result<(), ApplicationError> {
            self.inner.insert_verified_proof_bundle(payload).await
        }

        async fn get_verified_proof_bundle(
            &self,
            creator: &CreatorPubky,
            bundle_id: &BundleId,
        ) -> Result<Option<VerifiedProofBundle>, ApplicationError> {
            self.inner
                .get_verified_proof_bundle(creator, bundle_id)
                .await
        }

        async fn delete_verified_proof_bundle(
            &self,
            creator: &CreatorPubky,
            bundle_id: &BundleId,
        ) -> Result<(), ApplicationError> {
            self.inner
                .delete_verified_proof_bundle(creator, bundle_id)
                .await
        }

        async fn insert_verified_proof_bundle_v2(
            &self,
            payload: VerifiedProofBundleV2,
        ) -> Result<(), ApplicationError> {
            self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner.insert_verified_proof_bundle_v2(payload).await
        }

        async fn get_verified_proof_bundle_v2(
            &self,
            creator: &CreatorPubky,
            bundle_id: &BundleId,
        ) -> Result<Option<VerifiedProofBundleV2>, ApplicationError> {
            self.inner
                .get_verified_proof_bundle_v2(creator, bundle_id)
                .await
        }
    }

    struct Purchases {
        clock: Arc<MutableClock>,
        repository: Arc<InMemoryPaymentTaskRepository>,
        entitlements: Arc<CountingEntitlements>,
        provider: Arc<StatusProvider>,
        worker: PaymentVerificationWorker,
    }

    impl Purchases {
        fn new(answer_at: AnswerAt) -> Self {
            let clock = Arc::new(MutableClock(Mutex::new(ACCEPTED)));
            let repository = repository_with_clock(clock.clone());
            let entitlements = Arc::new(CountingEntitlements::default());
            let provider = Arc::new(StatusProvider {
                clock: clock.clone(),
                answer_at,
                answer_takes: Mutex::new(time::Duration::ZERO),
                asked: Mutex::new(Vec::new()),
            });
            let worker = PaymentVerificationWorker::new(
                repository.clone(),
                entitlements.clone(),
                provider.clone(),
                clock.clone(),
                "payment-worker".to_owned(),
                time::Duration::minutes(10),
            );
            Self {
                clock,
                repository,
                entitlements,
                provider,
                worker,
            }
        }

        /// Lets the worker run every `step` until `end`.
        async fn run_until(&self, end: time::OffsetDateTime, step: time::Duration) {
            loop {
                while self.worker.run_once().await.unwrap() != PaymentWorkerTick::Idle {}
                let next = self.clock.now() + step;
                if next > end {
                    self.clock.set(end);
                    while self.worker.run_once().await.unwrap() != PaymentWorkerTick::Idle {}
                    return;
                }
                self.clock.set(next);
            }
        }

        async fn task(&self, bundle_id: &str) -> PaymentTaskRecord {
            self.repository
                .get_payment_task_by_handle(
                    &CreatorPubky::from_str(CREATOR).unwrap(),
                    &BundleId::from_str(bundle_id).unwrap(),
                )
                .await
                .unwrap()
                .unwrap()
        }

        async fn has_access(&self, bundle_id: &str) -> bool {
            self.entitlements
                .get_verified_proof_bundle_v2(
                    &CreatorPubky::from_str(CREATOR).unwrap(),
                    &BundleId::from_str(bundle_id).unwrap(),
                )
                .await
                .unwrap()
                .is_some()
        }
    }

    const SECOND: time::Duration = time::Duration::SECOND;
    const MINUTE: time::Duration = time::Duration::MINUTE;

    #[tokio::test]
    async fn unpaid_purchase_ends_within_three_minutes_of_the_deadline() {
        let purchases = Purchases::new(Box::new(|bundle, now| Ok(unpaid(bundle, now))));
        admit(&purchases.repository).await;

        purchases.run_until(DEADLINE + MINUTE, SECOND).await;
        assert_eq!(
            purchases.task(BUNDLE).await.status,
            VerificationTaskStatus::Pending
        );

        purchases.run_until(DEADLINE + MINUTE * 3, SECOND).await;
        let task = purchases.task(BUNDLE).await;
        assert_eq!(task.status, VerificationTaskStatus::Expired);
        assert_eq!(
            task.snapshot.as_v1().root,
            PaymentRootState::Expired(VerificationTerminalReason::ProposalExpired)
        );
        assert!(!purchases.has_access(BUNDLE).await);
    }

    #[tokio::test]
    async fn answer_requested_before_the_deadline_is_followed_by_another_request_at_once() {
        let purchases = Purchases::new(Box::new(|bundle, now| {
            Ok(if now < DEADLINE {
                proposed(bundle)
            } else {
                payment(bundle, DEADLINE, 1, 1)
            })
        }));
        let admitted = admit(&purchases.repository).await;
        let asked_at = DEADLINE - SECOND;
        purchases.run_until(ACCEPTED, SECOND).await;
        purchases.clock.set(asked_at);
        *purchases.provider.answer_takes.lock().unwrap() = SECOND * 2;

        assert_eq!(
            purchases.worker.run_once().await.unwrap(),
            PaymentWorkerTick::RetryScheduled(admitted.task_id)
        );
        assert_eq!(purchases.clock.now(), DEADLINE + SECOND);
        assert_eq!(
            purchases.task(BUNDLE).await.status,
            VerificationTaskStatus::Pending
        );

        let next_request = DEADLINE + SECOND + time::Duration::MILLISECOND;
        purchases.clock.set(next_request);
        assert_eq!(
            purchases.worker.run_once().await.unwrap(),
            PaymentWorkerTick::Terminal(admitted.task_id)
        );
        assert_eq!(
            purchases.provider.requests_for(BUNDLE),
            [asked_at, next_request]
        );
        assert!(purchases.has_access(BUNDLE).await);
    }

    #[tokio::test]
    async fn payment_made_by_the_deadline_gives_access_when_it_becomes_known_later() {
        for paid_at in [DEADLINE - SECOND, DEADLINE] {
            for (known_after, step) in [
                (MINUTE, SECOND),
                (MINUTE * 60, SECOND * 10),
                (MINUTE * 60 * 48, MINUTE),
            ] {
                let purchases = Purchases::new(Box::new(move |bundle, now| {
                    Ok(if now < DEADLINE + known_after {
                        unpaid(bundle, now)
                    } else {
                        payment(bundle, paid_at, 1, 1)
                    })
                }));
                admit(&purchases.repository).await;

                purchases
                    .run_until(DEADLINE + known_after - SECOND, step)
                    .await;
                let expected = if known_after > MINUTE * 2 {
                    VerificationTaskStatus::Expired
                } else {
                    VerificationTaskStatus::Pending
                };
                assert_eq!(purchases.task(BUNDLE).await.status, expected);
                assert!(!purchases.has_access(BUNDLE).await);

                let latest = DEADLINE + known_after + MINUTE * 62;
                purchases.run_until(latest, step).await;
                let task = purchases.task(BUNDLE).await;
                assert_eq!(task.status, VerificationTaskStatus::Completed);
                assert!(purchases.has_access(BUNDLE).await);

                // The same answer has no second effect, and nobody asks for it again.
                let requests = purchases.provider.requests_for(BUNDLE).len();
                purchases.run_until(latest + MINUTE * 180, MINUTE).await;
                assert_eq!(purchases.provider.requests_for(BUNDLE).len(), requests);
                assert_eq!(purchases.task(BUNDLE).await, task);
            }
        }
    }

    #[tokio::test]
    async fn usdt_payment_counts_when_it_becomes_known_later_if_it_was_made_in_time() {
        let known_at = DEADLINE + MINUTE * 60;
        for (paid_on_time, expected) in [
            (true, VerificationTaskStatus::Completed),
            (false, VerificationTaskStatus::Expired),
        ] {
            let purchases = Purchases::new(Box::new(move |bundle, now| {
                let status = if now < known_at {
                    unpaid(bundle, now)
                } else {
                    PaymentProviderStatus {
                        usdt_arbitrum: Some(UsdtArbitrumEvidenceV2 {
                            confirmations: 1,
                            amount_matched: true,
                            paid_on_time,
                            finalized: false,
                        }),
                        ..answer(
                            bundle,
                            PaymentRequestStateV2::Accepted,
                            PaymentStateV2::Confirmed,
                        )
                    }
                };
                Ok(PaymentProviderStatus {
                    asset: PaymentAssetV2::Usdt,
                    ..status
                })
            }));
            admit_purchase(&purchases.repository, 1, BUNDLE, "USDT", 1).await;

            purchases.run_until(known_at - SECOND, SECOND * 10).await;
            assert_eq!(
                purchases.task(BUNDLE).await.status,
                VerificationTaskStatus::Expired
            );
            assert!(!purchases.has_access(BUNDLE).await);

            purchases
                .run_until(known_at + MINUTE * 62, SECOND * 10)
                .await;
            assert_eq!(purchases.task(BUNDLE).await.status, expected);
            assert_eq!(purchases.has_access(BUNDLE).await, paid_on_time);
        }
    }

    #[tokio::test]
    async fn payment_seen_in_time_waits_for_its_confirmations() {
        for minimum_confirmations in [0, 1, 3] {
            let purchases = Purchases::new(Box::new(move |bundle, now| {
                let seen_at = DEADLINE - SECOND;
                let mined = u8::try_from((now - DEADLINE).whole_hours().clamp(0, 6)).unwrap();
                Ok(if now < seen_at {
                    PaymentProviderStatus {
                        minimum_confirmations,
                        ..proposed(bundle)
                    }
                } else {
                    payment(bundle, seen_at, mined, minimum_confirmations)
                })
            }));
            admit_purchase(
                &purchases.repository,
                1,
                BUNDLE,
                "BTC",
                minimum_confirmations,
            )
            .await;

            let confirmed_at = DEADLINE + MINUTE * 60 * i32::from(minimum_confirmations);
            if minimum_confirmations > 0 {
                purchases
                    .run_until(confirmed_at - SECOND, SECOND * 10)
                    .await;
                assert_eq!(
                    purchases.task(BUNDLE).await.status,
                    VerificationTaskStatus::Pending
                );
            }
            purchases
                .run_until(confirmed_at + MINUTE * 60, SECOND * 10)
                .await;
            assert_eq!(
                purchases.task(BUNDLE).await.status,
                VerificationTaskStatus::Completed
            );
            assert!(purchases.has_access(BUNDLE).await);
        }
    }

    #[tokio::test]
    async fn payment_counts_although_the_provider_was_unreachable_at_the_deadline() {
        let purchases = Purchases::new(Box::new(|bundle, now| {
            if now < DEADLINE - MINUTE {
                Ok(proposed(bundle))
            } else if now < DEADLINE + MINUTE * 30 {
                Err(PaymentProviderError {
                    kind: PaymentProviderErrorKind::Retryable,
                    retry_after_seconds: None,
                })
            } else {
                Ok(payment(bundle, DEADLINE - SECOND, 1, 1))
            }
        }));
        admit(&purchases.repository).await;

        purchases.run_until(DEADLINE + MINUTE, SECOND).await;
        let task = purchases.task(BUNDLE).await;
        assert_eq!(task.status, VerificationTaskStatus::Failed);
        assert_eq!(
            task.snapshot.as_v1().root,
            PaymentRootState::Failed(VerificationTerminalReason::VerificationUnavailableByDeadline)
        );

        purchases.run_until(DEADLINE + MINUTE * 35, SECOND).await;
        assert_eq!(
            purchases.task(BUNDLE).await.status,
            VerificationTaskStatus::Completed
        );
        assert!(purchases.has_access(BUNDLE).await);
    }

    #[tokio::test]
    async fn late_payment_never_gives_access_and_checks_stop_after_seven_days() {
        let purchases = Purchases::new(Box::new(|bundle, now| {
            // The full amount arrives and is confirmed, but only after the deadline.
            let paid_late = PaymentProviderStatus {
                first_threshold_satisfied: None,
                ..payment(bundle, DEADLINE + SECOND, 1, 1)
            };
            Ok(if now <= DEADLINE {
                proposed(bundle)
            } else if now < DEADLINE + MINUTE * 2 {
                paid_late
            } else {
                PaymentProviderStatus {
                    payment_state: PaymentStateV2::Expired,
                    ..paid_late
                }
            })
        }));
        admit(&purchases.repository).await;

        purchases.run_until(DEADLINE + MINUTE * 5, SECOND).await;
        let ended = purchases.task(BUNDLE).await;
        assert_eq!(ended.status, VerificationTaskStatus::Expired);

        let end = DEADLINE + PAYMENT_RECHECK_PERIOD;
        purchases.run_until(end + MINUTE * 600, MINUTE).await;
        let task = purchases.task(BUNDLE).await;
        assert_eq!(task.status, VerificationTaskStatus::Expired);
        assert_eq!(task.completed_at, ended.completed_at);
        assert_eq!(task.snapshot, ended.snapshot);
        assert!(!purchases.has_access(BUNDLE).await);

        let requests = purchases.provider.requests_for(BUNDLE);
        let last = *requests.last().unwrap();
        assert!(last >= DEADLINE + time::Duration::days(7) && last < end);
        for pair in requests.windows(2).filter(|pair| pair[0] >= DEADLINE) {
            let wait = pair[1] - pair[0];
            assert!(wait >= FIRST_PAYMENT_RECHECK_DELAY && wait <= MINUTE * 61);
        }
    }

    #[tokio::test]
    async fn restarted_worker_completes_with_the_entitlement_that_was_already_written() {
        let purchases = Purchases::new(Box::new(|bundle, now| {
            Ok(if now < DEADLINE + MINUTE * 30 {
                unpaid(bundle, now)
            } else {
                payment(bundle, DEADLINE, 1, 1)
            })
        }));
        let task_id = admit(&purchases.repository).await.task_id;
        purchases.run_until(DEADLINE + MINUTE * 29, SECOND).await;
        assert_eq!(
            purchases.task(BUNDLE).await.status,
            VerificationTaskStatus::Expired
        );

        // A worker writes the entitlement and stops before it can record that.
        let now = DEADLINE + MINUTE * 35;
        purchases.clock.set(now);
        let claim = purchases
            .repository
            .claim_next_payment_task("stopped-worker", now, now + MINUTE * 10)
            .await
            .unwrap()
            .unwrap();
        let ended = claim.task.snapshot.as_v1();
        let paid = recheck_payment_snapshot(ended, payment(&ended.bundle_id, DEADLINE, 1, 1), now)
            .unwrap()
            .unwrap();
        let written = purchases
            .repository
            .persist_claimed_payment_snapshot(
                &task_id,
                "stopped-worker",
                &claim.claim_token,
                now,
                claim.task.evaluator_revision,
                PaymentTaskSnapshot::V1(paid),
            )
            .await
            .unwrap()
            .unwrap()
            .entitlement_to_publish
            .unwrap();
        purchases
            .entitlements
            .insert_verified_proof_bundle_v2(written.clone())
            .await
            .unwrap();
        assert_eq!(
            purchases.worker.run_once().await.unwrap(),
            PaymentWorkerTick::Idle
        );

        purchases.clock.set(now + MINUTE * 10);
        assert_eq!(
            purchases.worker.run_once().await.unwrap(),
            PaymentWorkerTick::Terminal(task_id)
        );
        assert_eq!(
            purchases.task(BUNDLE).await.status,
            VerificationTaskStatus::Completed
        );
        assert_eq!(
            purchases
                .entitlements
                .get_verified_proof_bundle_v2(&written.creator, &written.bundle_id)
                .await
                .unwrap(),
            Some(written)
        );
        assert_eq!(
            purchases.worker.run_once().await.unwrap(),
            PaymentWorkerTick::Idle
        );
        assert_eq!(purchases.entitlements.writes.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn declined_purchase_is_not_checked_again() {
        for request_state in [
            PaymentRequestStateV2::Rejected,
            PaymentRequestStateV2::Canceled,
        ] {
            let purchases = Purchases::new(Box::new(move |bundle, now| {
                Ok(if now < DEADLINE {
                    answer(bundle, request_state, PaymentStateV2::Undetected)
                } else {
                    payment(bundle, DEADLINE, 1, 1)
                })
            }));
            admit(&purchases.repository).await;

            purchases.run_until(DEADLINE + MINUTE * 120, MINUTE).await;
            assert_eq!(
                purchases.task(BUNDLE).await.status,
                VerificationTaskStatus::Expired
            );
            assert_eq!(purchases.provider.requests_for(BUNDLE).len(), 1);
            assert!(!purchases.has_access(BUNDLE).await);
        }
    }

    #[tokio::test]
    async fn earlier_purchase_can_complete_while_a_new_one_is_open() {
        const NEXT_BUNDLE: &str = "000G40R40M30E209185GR38E2W";
        let purchases = Purchases::new(Box::new(|bundle, now| {
            if bundle.to_string() == NEXT_BUNDLE {
                let invoice = create_response(DEADLINE + MINUTE * 10);
                return Ok(PaymentProviderStatus {
                    invoice_created_at: invoice.invoice_created_at,
                    proposal_expires_at: invoice.proposal_expires_at,
                    deadline: invoice.deadline,
                    ..proposed(bundle)
                });
            }
            Ok(if now < DEADLINE + MINUTE * 7 {
                unpaid(bundle, now)
            } else {
                payment(bundle, DEADLINE, 1, 1)
            })
        }));
        admit(&purchases.repository).await;
        purchases.run_until(DEADLINE + MINUTE * 5, SECOND).await;
        assert_eq!(
            purchases.task(BUNDLE).await.status,
            VerificationTaskStatus::Expired
        );

        admit_purchase(&purchases.repository, 2, NEXT_BUNDLE, "BTC", 1).await;
        purchases.run_until(DEADLINE + MINUTE * 9, SECOND).await;
        assert_eq!(
            purchases.task(BUNDLE).await.status,
            VerificationTaskStatus::Completed
        );
        assert!(purchases.has_access(BUNDLE).await);
        assert_eq!(
            purchases.task(NEXT_BUNDLE).await.status,
            VerificationTaskStatus::Pending
        );
        assert!(!purchases.has_access(NEXT_BUNDLE).await);
    }
}
