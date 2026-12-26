use std::sync::Arc;

use async_trait::async_trait;
use locks_core::ids::{CreatorPubky, LockId, TaskId};
use tokio::sync::RwLock;

use crate::application::errors::ApplicationError;
use crate::application::models::{
    ClaimedVerificationTask, InvoiceAdmissionPhase, VerificationTaskRecord, VerificationTaskStatus,
};
use crate::application::ports::{
    EvaluatorTaskKernel, VerificationTaskClaimer, VerificationTaskRepository,
};
use crate::infrastructure::memory::verification_task_deletion_fence::InMemoryVerificationTaskDeletionFence;

/// In-memory verification task claimer used to model worker lease semantics.
pub struct InMemoryVerificationTaskClaimer {
    records: RwLock<Vec<ClaimableVerificationTask>>,
    task_repository: Option<Arc<dyn VerificationTaskRepository>>,
    verification_task_fence: Arc<InMemoryVerificationTaskDeletionFence>,
}

impl Default for InMemoryVerificationTaskClaimer {
    fn default() -> Self {
        Self::new(vec![])
    }
}

#[derive(Debug, Clone)]
struct ClaimableVerificationTask {
    task: VerificationTaskRecord,
    invoice_admission_phase: InvoiceAdmissionPhase,
    payment_deadline: Option<time::OffsetDateTime>,
    claimed_by: Option<String>,
    claim_token: Option<uuid::Uuid>,
    claim_expires_at: Option<time::OffsetDateTime>,
    next_attempt_at: Option<time::OffsetDateTime>,
}

impl InMemoryVerificationTaskClaimer {
    /// Creates a claimer seeded with unclaimed task records.
    pub fn new(records: Vec<VerificationTaskRecord>) -> Self {
        Self::with_verification_task_fence(
            records,
            Arc::new(InMemoryVerificationTaskDeletionFence::new()),
        )
    }

    pub fn with_verification_task_fence(
        records: Vec<VerificationTaskRecord>,
        verification_task_fence: Arc<InMemoryVerificationTaskDeletionFence>,
    ) -> Self {
        Self {
            records: RwLock::new(
                records
                    .into_iter()
                    .map(|task| ClaimableVerificationTask {
                        task,
                        invoice_admission_phase: InvoiceAdmissionPhase::Ready,
                        payment_deadline: None,
                        claimed_by: None,
                        claim_token: None,
                        claim_expires_at: None,
                        next_attempt_at: None,
                    })
                    .collect(),
            ),
            task_repository: None,
            verification_task_fence,
        }
    }

    /// Creates a claimer sharing deletion ownership with related repositories.
    pub fn with_deletion_fence(
        records: Vec<VerificationTaskRecord>,
        deletion_fence: Arc<InMemoryVerificationTaskDeletionFence>,
    ) -> Self {
        let _ = deletion_fence;
        Self::new(records)
    }

    /// Creates a claimer whose lifecycle transitions are mirrored to the task repository.
    pub fn with_task_repository(
        records: Vec<VerificationTaskRecord>,
        task_repository: Arc<dyn VerificationTaskRepository>,
    ) -> Self {
        let mut claimer = Self::new(records);
        claimer.task_repository = Some(task_repository);
        claimer
    }

    pub fn with_task_repository_and_deletion_fence(
        records: Vec<VerificationTaskRecord>,
        task_repository: Arc<dyn VerificationTaskRepository>,
        verification_task_fence: Arc<InMemoryVerificationTaskDeletionFence>,
    ) -> Self {
        let mut claimer = Self::with_verification_task_fence(records, verification_task_fence);
        claimer.task_repository = Some(task_repository);
        claimer
    }

    /// Creates a claimer seeded with tasks still waiting for invoice admission.
    pub fn with_invoice_pending_tasks(records: Vec<VerificationTaskRecord>) -> Self {
        Self {
            records: RwLock::new(
                records
                    .into_iter()
                    .map(|task| ClaimableVerificationTask {
                        task,
                        invoice_admission_phase: InvoiceAdmissionPhase::InvoicePending,
                        payment_deadline: None,
                        claimed_by: None,
                        claim_token: None,
                        claim_expires_at: None,
                        next_attempt_at: None,
                    })
                    .collect(),
            ),
            task_repository: None,
            verification_task_fence: Arc::new(InMemoryVerificationTaskDeletionFence::new()),
        }
    }

    /// Creates a claimer seeded with already-claimed task records.
    pub fn with_claimed_tasks(
        records: Vec<(VerificationTaskRecord, String, time::OffsetDateTime)>,
    ) -> Self {
        Self {
            records: RwLock::new(
                records
                    .into_iter()
                    .map(
                        |(task, claimed_by, claim_expires_at)| ClaimableVerificationTask {
                            task,
                            invoice_admission_phase: InvoiceAdmissionPhase::Ready,
                            payment_deadline: None,
                            claimed_by: Some(claimed_by),
                            claim_token: Some(uuid::Uuid::new_v4()),
                            claim_expires_at: Some(claim_expires_at),
                            next_attempt_at: None,
                        },
                    )
                    .collect(),
            ),
            task_repository: None,
            verification_task_fence: Arc::new(InMemoryVerificationTaskDeletionFence::new()),
        }
    }

    /// Registers a task created after this in-memory claimer was constructed.
    pub async fn register_task(
        &self,
        task: VerificationTaskRecord,
        invoice_admission_phase: InvoiceAdmissionPhase,
    ) {
        let mut records = self.records.write().await;
        if records
            .iter()
            .any(|record| record.task.task_id == task.task_id)
        {
            return;
        }
        records.push(ClaimableVerificationTask {
            task,
            invoice_admission_phase,
            payment_deadline: None,
            claimed_by: None,
            claim_token: None,
            claim_expires_at: None,
            next_attempt_at: None,
        });
    }

    /// Releases an admitted invoice task into the verification worker queue.
    pub async fn mark_invoice_admission_ready(
        &self,
        task_id: &TaskId,
        payment_deadline: time::OffsetDateTime,
    ) {
        if let Some(record) = self
            .records
            .write()
            .await
            .iter_mut()
            .find(|record| record.task.task_id == *task_id)
        {
            record.invoice_admission_phase = InvoiceAdmissionPhase::Ready;
            record.payment_deadline = Some(payment_deadline);
        }
    }

    /// Removes task state deleted from the paired in-memory repository.
    pub async fn remove_task(&self, task_id: &TaskId) {
        self.records
            .write()
            .await
            .retain(|record| record.task.task_id != *task_id);
    }
}

#[async_trait]
impl VerificationTaskClaimer for InMemoryVerificationTaskClaimer {
    async fn claim_next_verification_task(
        &self,
        worker_id: &str,
        now: time::OffsetDateTime,
        claim_expires_at: time::OffsetDateTime,
    ) -> Result<Option<ClaimedVerificationTask>, ApplicationError> {
        let fence = self.verification_task_fence.records.read().await;
        let deleted_locks = self.verification_task_fence.deletion_cutoffs.read().await;
        let mut records = self.records.write().await;
        let not_in_deletion = |record: &ClaimableVerificationTask| {
            fence
                .get(&record.task.task_id)
                .is_none_or(|record| record.deletion_job_id.is_none())
        };
        let Some(index) = records
            .iter()
            .position(|record| record.is_claimable_at(now) && not_in_deletion(record))
            .or_else(|| {
                records.iter().position(|record| {
                    record.payment_recheck_is_due_at(now)
                        && not_in_deletion(record)
                        && !deleted_locks.contains(&record.lock_key())
                })
            })
        else {
            return Ok(None);
        };

        let mut claimed = records[index].clone();
        claimed.claimed_by = Some(worker_id.to_owned());
        let claim_token = uuid::Uuid::new_v4();
        claimed.claim_token = Some(claim_token);
        claimed.claim_expires_at = Some(claim_expires_at);
        claimed.next_attempt_at = None;
        if claimed.task.status == VerificationTaskStatus::Pending {
            claimed.task =
                claimed
                    .task
                    .transition_to(VerificationTaskStatus::InProgress, now, None)?;
        }
        if let Some(task_repository) = &self.task_repository {
            task_repository
                .update_verification_task(claimed.task.clone())
                .await?;
        }
        records[index] = claimed.clone();

        Ok(Some(ClaimedVerificationTask {
            task: claimed.task,
            claim_token,
        }))
    }

    async fn schedule_verification_task_retry(
        &self,
        task_id: &TaskId,
        worker_id: &str,
        claim_token: &uuid::Uuid,
        now: time::OffsetDateTime,
        next_attempt_at: time::OffsetDateTime,
    ) -> Result<Option<VerificationTaskRecord>, ApplicationError> {
        let fence = self.verification_task_fence.records.read().await;
        let mut records = self.records.write().await;
        let Some(record) = records.iter_mut().find(|record| {
            record.task.task_id == *task_id
                && (record.task.status == VerificationTaskStatus::InProgress
                    || record.task.is_out_of_time())
                && record.claimed_by.as_deref() == Some(worker_id)
                && record.claim_token.as_ref() == Some(claim_token)
                && record
                    .claim_expires_at
                    .is_some_and(|claim_expires_at| claim_expires_at > now)
                && fence
                    .get(&record.task.task_id)
                    .is_none_or(|record| record.deletion_job_id.is_none())
        }) else {
            return Ok(None);
        };

        if !record.task.is_out_of_time() {
            let pending = record
                .task
                .transition_to(VerificationTaskStatus::Pending, now, None)?;
            if let Some(task_repository) = &self.task_repository {
                task_repository
                    .update_verification_task(pending.clone())
                    .await?;
            }
            record.task = pending;
        }
        record.claimed_by = None;
        record.claim_token = None;
        record.claim_expires_at = None;
        record.next_attempt_at = Some(next_attempt_at);
        Ok(Some(record.task.clone()))
    }

    async fn persist_claimed_verification_task_transition(
        &self,
        task: VerificationTaskRecord,
        worker_id: &str,
        claim_token: &uuid::Uuid,
        now: time::OffsetDateTime,
    ) -> Result<Option<VerificationTaskRecord>, ApplicationError> {
        if !matches!(
            task.status,
            VerificationTaskStatus::PublishingEntitlement
                | VerificationTaskStatus::Completed
                | VerificationTaskStatus::Failed
                | VerificationTaskStatus::Expired
        ) {
            return Err(ApplicationError::InvalidVerificationTaskState {
                message: "claimed task transition must publish or terminalize".to_owned(),
            });
        }
        let expected_status = match task.status {
            VerificationTaskStatus::PublishingEntitlement => VerificationTaskStatus::InProgress,
            VerificationTaskStatus::Completed => VerificationTaskStatus::PublishingEntitlement,
            VerificationTaskStatus::Failed | VerificationTaskStatus::Expired => {
                VerificationTaskStatus::InProgress
            }
            VerificationTaskStatus::Pending | VerificationTaskStatus::InProgress => unreachable!(),
        };
        let mut fence = self.verification_task_fence.records.write().await;
        let deleted_locks = self.verification_task_fence.deletion_cutoffs.read().await;
        let mut records = self.records.write().await;
        let Some(record) = records.iter_mut().find(|record| {
            record.task.task_id == task.task_id
                && (record.task.status == expected_status
                    || (task.status == VerificationTaskStatus::PublishingEntitlement
                        && record.task.is_out_of_time()
                        && !deleted_locks.contains(&record.lock_key())))
                && record.claimed_by.as_deref() == Some(worker_id)
                && record.claim_token.as_ref() == Some(claim_token)
                && record
                    .claim_expires_at
                    .is_some_and(|claim_expires_at| claim_expires_at > now)
                && fence
                    .get(&record.task.task_id)
                    .is_none_or(|record| record.deletion_job_id.is_none())
        }) else {
            return Ok(None);
        };
        let task = record.task.with_lifecycle_of(&task);
        if let Some(task_repository) = &self.task_repository {
            task_repository
                .update_verification_task(task.clone())
                .await?;
        }
        record.task = task;
        if let Some(fence_record) = fence.get_mut(&record.task.task_id) {
            fence_record.entitlement_publication_claim_token = (record.task.status
                == VerificationTaskStatus::PublishingEntitlement)
                .then_some(*claim_token);
        }
        if record.task.status != VerificationTaskStatus::PublishingEntitlement {
            record.claimed_by = None;
            record.claim_token = None;
            record.claim_expires_at = None;
            record.next_attempt_at = None;
        }
        Ok(Some(record.task.clone()))
    }
}

impl ClaimableVerificationTask {
    fn is_claimable_at(&self, now: time::OffsetDateTime) -> bool {
        if self.invoice_admission_phase != InvoiceAdmissionPhase::Ready {
            return false;
        }
        match self.task.status {
            VerificationTaskStatus::Pending => self
                .next_attempt_at
                .is_none_or(|next_attempt_at| next_attempt_at <= now),
            VerificationTaskStatus::InProgress => self
                .claim_expires_at
                .is_some_and(|claim_expires_at| claim_expires_at <= now),
            VerificationTaskStatus::PublishingEntitlement => self
                .claim_expires_at
                .is_some_and(|claim_expires_at| claim_expires_at <= now),
            VerificationTaskStatus::Completed
            | VerificationTaskStatus::Failed
            | VerificationTaskStatus::Expired => false,
        }
    }

    fn lock_key(&self) -> (CreatorPubky, LockId) {
        let lock_id = self
            .task
            .submitted_proof_bundle
            .pubky_lock_resource
            .lock_id();
        (self.task.creator.clone(), lock_id.clone())
    }

    /// For a task that was added without an invoice, the time at which it ended is its deadline.
    fn payment_recheck_is_due_at(&self, now: time::OffsetDateTime) -> bool {
        self.task.is_out_of_time()
            && self.task.completed_at.is_some_and(|ended_at| {
                EvaluatorTaskKernel::payment_recheck_is_due(
                    ended_at,
                    self.payment_deadline.unwrap_or(ended_at),
                    self.next_attempt_at,
                    self.claim_expires_at,
                    now,
                )
            })
    }
}

#[cfg(test)]
mod tests {
    use std::{str::FromStr, sync::Arc};

    use serde_json::json;
    use time::macros::datetime;

    use locks_core::ids::{BundleId, CreatorPubky, PubkyLockResource, TaskId};
    use locks_core::lock_policy::VerifierType;
    use locks_core::verification::{
        EntitlementLifetime, Proof, SUBMITTED_PROOF_BUNDLE_VERSION, SubmittedProofBundle,
        VERIFIED_PROOF_BUNDLE_VERSION, VerificationResult, VerifiedProofBundle,
    };

    use super::{InMemoryVerificationTaskClaimer, InMemoryVerificationTaskDeletionFence};
    use crate::application::models::{
        PAYMENT_RECHECK_PERIOD, VerificationTaskRecord, VerificationTaskStatus,
        VerificationTerminalReason,
    };
    use crate::application::ports::{VerificationTaskClaimer, VerificationTaskRepository};
    use crate::infrastructure::memory::verification_tasks::InMemoryVerificationTaskRepository;

    const LOCK_ID: &str = "000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG";
    const NOW: time::OffsetDateTime = datetime!(2026-05-29 12:10:00 UTC);
    const CLAIM_EXPIRES_AT: time::OffsetDateTime = datetime!(2026-05-29 12:15:00 UTC);

    #[tokio::test]
    async fn no_pending_or_expired_in_progress_task_returns_none() {
        let claimer = InMemoryVerificationTaskClaimer::new(vec![]);

        assert_eq!(
            claimer
                .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn pending_task_can_be_claimed_and_transitions_to_in_progress() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let claimer = InMemoryVerificationTaskClaimer::new(vec![pending.clone()]);

        let claimed = claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .expect("pending task is claimed");

        assert_eq!(claimed.task.task_id, pending.task_id);
        assert_eq!(claimed.task.status, VerificationTaskStatus::InProgress);
        assert_eq!(claimed.task.started_at, Some(NOW));
        assert_eq!(claimed.task.completed_at, None);
        assert_eq!(claimed.task.failure_message, None);
        assert_eq!(
            claimer
                .claim_next_verification_task("worker-b", NOW, CLAIM_EXPIRES_AT)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn expired_task_of_a_force_deleted_lock_is_not_checked_again() {
        let ended_at = NOW - time::Duration::minutes(5);
        let expired = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        )
        .transition_to(VerificationTaskStatus::InProgress, ended_at, None)
        .unwrap()
        .expire(VerificationTerminalReason::ProposalExpired, ended_at)
        .unwrap();
        let fence = Arc::new(InMemoryVerificationTaskDeletionFence::new());
        let claimer = InMemoryVerificationTaskClaimer::with_verification_task_fence(
            vec![expired.clone()],
            fence.clone(),
        );
        let claim = claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .expect("the Lock still exists");
        assert_eq!(claim.task, expired);

        let lock_id = expired
            .submitted_proof_bundle
            .pubky_lock_resource
            .lock_id()
            .clone();
        fence
            .deletion_cutoffs
            .write()
            .await
            .insert((expired.creator.clone(), lock_id));

        let publishing = expired
            .begin_entitlement_publication(entitlement_for(&expired))
            .unwrap();
        assert_eq!(
            claimer
                .persist_claimed_verification_task_transition(
                    publishing,
                    "worker-a",
                    &claim.claim_token,
                    NOW,
                )
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            claimer
                .claim_next_verification_task(
                    "worker-b",
                    CLAIM_EXPIRES_AT,
                    CLAIM_EXPIRES_AT + time::Duration::minutes(5),
                )
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn expired_task_is_checked_again_until_seven_days_after_its_payment_deadline() {
        let payment_deadline = NOW + time::Duration::days(60);
        let claimer = InMemoryVerificationTaskClaimer::with_invoice_pending_tasks(vec![task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        )]);
        let task_id = TaskId::from_str("018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10").unwrap();
        claimer
            .mark_invoice_admission_ready(&task_id, payment_deadline)
            .await;
        let claim = claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .unwrap();
        let expired = claim
            .task
            .expire(VerificationTerminalReason::ProposalExpired, NOW)
            .unwrap();
        claimer
            .persist_claimed_verification_task_transition(
                expired.clone(),
                "worker-a",
                &claim.claim_token,
                NOW,
            )
            .await
            .unwrap()
            .unwrap();

        let end = payment_deadline + PAYMENT_RECHECK_PERIOD;
        for (now, expected) in [
            (end, None),
            (end - time::Duration::seconds(1), Some(expired)),
        ] {
            let claimed = claimer
                .claim_next_verification_task("worker-a", now, now + time::Duration::minutes(5))
                .await
                .unwrap()
                .map(|claim| claim.task);
            assert_eq!(claimed, expected);
        }
    }

    #[tokio::test]
    async fn invoice_pending_task_is_not_eligible_for_verification_claim() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let claimer = InMemoryVerificationTaskClaimer::with_invoice_pending_tasks(vec![pending]);

        assert_eq!(
            claimer
                .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn claim_transition_is_mirrored_to_configured_task_repository() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let repository = Arc::new(InMemoryVerificationTaskRepository::new());
        repository
            .insert_verification_task(pending.clone())
            .await
            .unwrap();
        let claimer = InMemoryVerificationTaskClaimer::with_task_repository(
            vec![pending.clone()],
            repository.clone(),
        );

        claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            repository
                .get_verification_task(&pending.task_id)
                .await
                .unwrap()
                .unwrap()
                .status,
            VerificationTaskStatus::InProgress
        );
    }

    #[tokio::test]
    async fn failed_repository_mirror_leaves_task_claimable() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let repository = Arc::new(InMemoryVerificationTaskRepository::new());
        let claimer = InMemoryVerificationTaskClaimer::with_task_repository(
            vec![pending.clone()],
            repository.clone(),
        );

        assert!(
            claimer
                .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
                .await
                .is_err()
        );
        repository.insert_verification_task(pending).await.unwrap();

        assert!(
            claimer
                .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn stale_claim_token_cannot_reschedule_after_same_worker_id_reclaims() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let task_id = pending.task_id;
        let claimer = InMemoryVerificationTaskClaimer::new(vec![pending]);
        let first = claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .unwrap();
        let reclaimed_at = CLAIM_EXPIRES_AT + time::Duration::milliseconds(1);
        let second = claimer
            .claim_next_verification_task(
                "worker-a",
                reclaimed_at,
                reclaimed_at + time::Duration::minutes(5),
            )
            .await
            .unwrap()
            .unwrap();

        assert_ne!(first.claim_token, second.claim_token);
        assert_eq!(
            claimer
                .schedule_verification_task_retry(
                    &task_id,
                    "worker-a",
                    &first.claim_token,
                    reclaimed_at,
                    reclaimed_at + time::Duration::seconds(10),
                )
                .await
                .unwrap(),
            None
        );
        assert!(
            claimer
                .schedule_verification_task_retry(
                    &task_id,
                    "worker-a",
                    &second.claim_token,
                    reclaimed_at,
                    reclaimed_at + time::Duration::seconds(10),
                )
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn stale_claim_token_cannot_persist_terminal_state_after_same_worker_id_reclaims() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let claimer = InMemoryVerificationTaskClaimer::new(vec![pending]);
        let first = claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .unwrap();
        let reclaimed_at = CLAIM_EXPIRES_AT + time::Duration::milliseconds(1);
        let second = claimer
            .claim_next_verification_task(
                "worker-a",
                reclaimed_at,
                reclaimed_at + time::Duration::minutes(5),
            )
            .await
            .unwrap()
            .unwrap();
        let publishing = second
            .task
            .clone()
            .begin_entitlement_publication(entitlement_for(&second.task))
            .unwrap();
        let completed = publishing
            .complete_entitlement_publication(reclaimed_at + time::Duration::seconds(1))
            .unwrap();
        let failed = second
            .task
            .clone()
            .transition_to(
                VerificationTaskStatus::Failed,
                reclaimed_at + time::Duration::seconds(1),
                Some("stale failure".to_owned()),
            )
            .unwrap();
        let expired = second
            .task
            .clone()
            .expire(
                VerificationTerminalReason::PaymentRequestRejected,
                reclaimed_at + time::Duration::seconds(1),
            )
            .unwrap();

        for stale_transition in [publishing.clone(), completed.clone(), failed, expired] {
            assert_eq!(
                claimer
                    .persist_claimed_verification_task_transition(
                        stale_transition,
                        "worker-a",
                        &first.claim_token,
                        reclaimed_at,
                    )
                    .await
                    .unwrap(),
                None
            );
        }
        assert_eq!(
            claimer
                .persist_claimed_verification_task_transition(
                    publishing,
                    "worker-a",
                    &second.claim_token,
                    reclaimed_at,
                )
                .await
                .unwrap()
                .map(|task| task.status),
            Some(VerificationTaskStatus::PublishingEntitlement)
        );
        assert_eq!(
            claimer
                .persist_claimed_verification_task_transition(
                    completed.clone(),
                    "worker-a",
                    &second.claim_token,
                    reclaimed_at,
                )
                .await
                .unwrap(),
            Some(completed)
        );
    }

    #[tokio::test]
    async fn retry_schedule_is_owner_fenced_and_not_claimable_before_due_time() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let task_id = pending.task_id;
        let claimer = InMemoryVerificationTaskClaimer::new(vec![pending]);
        let claim = claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .unwrap();
        let next_attempt_at = NOW + time::Duration::seconds(10);

        assert_eq!(
            claimer
                .schedule_verification_task_retry(
                    &task_id,
                    "worker-b",
                    &claim.claim_token,
                    NOW,
                    next_attempt_at,
                )
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            claimer
                .schedule_verification_task_retry(
                    &task_id,
                    "worker-a",
                    &claim.claim_token,
                    CLAIM_EXPIRES_AT + time::Duration::nanoseconds(1),
                    next_attempt_at,
                )
                .await
                .unwrap(),
            None
        );
        let scheduled = claimer
            .schedule_verification_task_retry(
                &task_id,
                "worker-a",
                &claim.claim_token,
                NOW,
                next_attempt_at,
            )
            .await
            .unwrap()
            .expect("owning worker schedules retry");
        assert_eq!(scheduled.status, VerificationTaskStatus::Pending);
        assert_eq!(scheduled.started_at, None);
        assert_eq!(scheduled.completed_at, None);
        assert_eq!(scheduled.failure_message, None);

        assert_eq!(
            claimer
                .claim_next_verification_task(
                    "worker-b",
                    NOW + time::Duration::seconds(9),
                    CLAIM_EXPIRES_AT,
                )
                .await
                .unwrap(),
            None
        );
        assert!(
            claimer
                .claim_next_verification_task(
                    "worker-b",
                    next_attempt_at,
                    CLAIM_EXPIRES_AT + time::Duration::seconds(10),
                )
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn claim_expiry_instant_rejects_owner_retry_and_allows_reclaim() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let task_id = pending.task_id;
        let claimer = InMemoryVerificationTaskClaimer::new(vec![pending]);
        let first = claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            claimer
                .schedule_verification_task_retry(
                    &task_id,
                    "worker-a",
                    &first.claim_token,
                    CLAIM_EXPIRES_AT,
                    CLAIM_EXPIRES_AT + time::Duration::seconds(10),
                )
                .await
                .unwrap(),
            None
        );
        assert!(
            claimer
                .claim_next_verification_task(
                    "worker-b",
                    CLAIM_EXPIRES_AT,
                    CLAIM_EXPIRES_AT + time::Duration::minutes(5),
                )
                .await
                .unwrap()
                .is_some()
        );
    }

    #[tokio::test]
    async fn claim_expiry_instant_rejects_owner_terminal_write() {
        let pending = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let claimer = InMemoryVerificationTaskClaimer::new(vec![pending]);
        let claim = claimer
            .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .unwrap();
        let expired = claim
            .task
            .clone()
            .expire(
                VerificationTerminalReason::PaymentRequestRejected,
                CLAIM_EXPIRES_AT,
            )
            .unwrap();

        assert_eq!(
            claimer
                .persist_claimed_verification_task_transition(
                    expired,
                    "worker-a",
                    &claim.claim_token,
                    CLAIM_EXPIRES_AT,
                )
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn terminal_tasks_are_not_claimed() {
        let completed_source = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        );
        let completed = completed_source
            .transition_to(VerificationTaskStatus::InProgress, NOW, None)
            .unwrap()
            .begin_entitlement_publication(entitlement_for(&completed_source))
            .unwrap()
            .complete_entitlement_publication(datetime!(2026-05-29 12:11:00 UTC))
            .unwrap();
        let failed = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d11",
            VerificationTaskStatus::Pending,
        )
        .transition_to(VerificationTaskStatus::InProgress, NOW, None)
        .unwrap()
        .transition_to(
            VerificationTaskStatus::Failed,
            datetime!(2026-05-29 12:11:00 UTC),
            Some("failure".to_owned()),
        )
        .unwrap();
        let expired = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d12",
            VerificationTaskStatus::Pending,
        )
        .transition_to(VerificationTaskStatus::InProgress, NOW, None)
        .unwrap()
        .expire(
            VerificationTerminalReason::PaymentDeadlineExpired,
            datetime!(2026-05-29 12:11:00 UTC),
        )
        .unwrap();
        let claimer = InMemoryVerificationTaskClaimer::new(vec![completed, failed, expired]);

        assert_eq!(
            claimer
                .claim_next_verification_task("worker-a", NOW, CLAIM_EXPIRES_AT)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn expired_in_progress_task_can_be_reclaimed() {
        let in_progress = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        )
        .transition_to(
            VerificationTaskStatus::InProgress,
            datetime!(2026-05-29 12:00:00 UTC),
            None,
        )
        .unwrap();
        let claimer = InMemoryVerificationTaskClaimer::with_claimed_tasks(vec![(
            in_progress.clone(),
            "worker-a".to_owned(),
            datetime!(2026-05-29 12:05:00 UTC),
        )]);

        let reclaimed = claimer
            .claim_next_verification_task("worker-b", NOW, CLAIM_EXPIRES_AT)
            .await
            .unwrap()
            .expect("expired in-progress claim is reclaimed");

        assert_eq!(reclaimed.task.task_id, in_progress.task_id);
        assert_eq!(reclaimed.task.status, VerificationTaskStatus::InProgress);
        assert_eq!(reclaimed.task.started_at, in_progress.started_at);
    }

    #[tokio::test]
    async fn non_expired_in_progress_task_is_not_claimed() {
        let in_progress = task(
            "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10",
            VerificationTaskStatus::Pending,
        )
        .transition_to(
            VerificationTaskStatus::InProgress,
            datetime!(2026-05-29 12:00:00 UTC),
            None,
        )
        .unwrap();
        let claimer = InMemoryVerificationTaskClaimer::with_claimed_tasks(vec![(
            in_progress,
            "worker-a".to_owned(),
            datetime!(2026-05-29 12:11:00 UTC),
        )]);

        assert_eq!(
            claimer
                .claim_next_verification_task("worker-b", NOW, CLAIM_EXPIRES_AT)
                .await
                .unwrap(),
            None
        );
    }

    fn task(task_id: &str, status: VerificationTaskStatus) -> VerificationTaskRecord {
        VerificationTaskRecord {
            task_id: TaskId::from_str(task_id).unwrap(),
            creator: CreatorPubky::from_str("pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy").unwrap(),
            submitted_proof_bundle: SubmittedProofBundle {
                version: SUBMITTED_PROOF_BUNDLE_VERSION,
                bundle_id: BundleId::from_str("000G40R40M30E209185GR38E1W").unwrap(),
                pubky_lock_resource: PubkyLockResource::from_str(&format!(
                    "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy/pub/app.locks/{LOCK_ID}.json"
                ))
                .unwrap(),
                reader_public_key: None,
                client_reference: None,
                proofs: vec![Proof {
                    criterion_id: "criterion-1".to_owned(),
                    verifier_type: VerifierType::DevStatic,
                    payload: json!({ "satisfied": true }),
                }],
            },
            status,
            submitted_at: datetime!(2026-05-29 12:00:00 UTC),
            started_at: None,
            completed_at: None,
            failure_message: None,
            terminal_reason: None,
            entitlement_to_publish: None,
        }
    }

    fn entitlement_for(task: &VerificationTaskRecord) -> VerifiedProofBundle {
        VerifiedProofBundle {
            version: VERIFIED_PROOF_BUNDLE_VERSION,
            bundle_id: task.submitted_proof_bundle.bundle_id.clone(),
            pubky_lock_resource: task.submitted_proof_bundle.pubky_lock_resource.clone(),
            verification_result: VerificationResult { criteria: vec![] },
            entitlement_lifetime: EntitlementLifetime::Unbounded,
        }
    }
}
