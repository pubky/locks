use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock as SyncRwLock, Weak};

use async_trait::async_trait;
use tokio::sync::RwLock;

use locks_core::ids::{BundleId, CreatorPubky, TaskId};
use locks_core::lock_policy::VerifierType;

use crate::application::errors::ApplicationError;
use crate::application::models::{
    ClaimedInvoiceAdmission, INVOICE_ADMISSION_INTENT_VERSION, InvoiceAdmissionIntentV1,
    InvoiceAdmissionPhase, InvoiceAdmissionRecord, InvoiceAdmissionRetryReason,
    VerificationTaskRecord, VerificationTaskStatus,
};
use crate::application::ports::{InvoiceAdmissionRepository, VerificationTaskRepository};
use crate::infrastructure::memory::verification_task_claims::InMemoryVerificationTaskClaimer;
use crate::infrastructure::memory::verification_task_deletion_fence::{
    InMemoryVerificationTaskDeletionFence, InMemoryVerificationTaskFenceRecord,
};

/// In-memory verification task repository.
#[derive(Debug)]
pub struct InMemoryVerificationTaskRepository {
    records: RwLock<HashMap<TaskId, VerificationTaskRecord>>,
    invoice_admissions: RwLock<HashMap<TaskId, MemoryInvoiceAdmission>>,
    deletion_fence: Arc<InMemoryVerificationTaskDeletionFence>,
    verification_task_claimer: SyncRwLock<Option<Weak<InMemoryVerificationTaskClaimer>>>,
}

impl Default for InMemoryVerificationTaskRepository {
    fn default() -> Self {
        Self::with_deletion_fence(Arc::new(InMemoryVerificationTaskDeletionFence::new()))
    }
}

#[derive(Debug, Clone)]
struct MemoryInvoiceAdmission {
    record: InvoiceAdmissionRecord,
    claimed_by: Option<String>,
    claim_token: Option<uuid::Uuid>,
    claim_expires_at: Option<time::OffsetDateTime>,
}

impl InMemoryVerificationTaskRepository {
    /// Creates an empty repository.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a repository sharing lock-admission serialization with deletion and credentials.
    pub fn with_deletion_fence(deletion_fence: Arc<InMemoryVerificationTaskDeletionFence>) -> Self {
        Self {
            records: RwLock::new(HashMap::new()),
            invoice_admissions: RwLock::new(HashMap::new()),
            deletion_fence,
            verification_task_claimer: SyncRwLock::new(None),
        }
    }

    /// Connects tasks created here to the paired in-memory verification claimer.
    pub fn attach_verification_task_claimer(&self, claimer: Weak<InMemoryVerificationTaskClaimer>) {
        *self.verification_task_claimer.write().unwrap() = Some(claimer);
    }

    fn verification_task_claimer(&self) -> Option<std::sync::Arc<InMemoryVerificationTaskClaimer>> {
        self.verification_task_claimer
            .read()
            .unwrap()
            .as_ref()
            .and_then(Weak::upgrade)
    }
}

#[async_trait]
impl VerificationTaskRepository for InMemoryVerificationTaskRepository {
    async fn insert_verification_task(
        &self,
        task: VerificationTaskRecord,
    ) -> Result<(), ApplicationError> {
        let lock_id = task
            .submitted_proof_bundle
            .pubky_lock_resource
            .lock_id()
            .clone();
        let _handle_admission_guard = self
            .deletion_fence
            .acquire_handle_admission(&task.creator, &task.submitted_proof_bundle.bundle_id)
            .await;
        let _admission_guard = self
            .deletion_fence
            .acquire_lock_admission(&task.creator, &lock_id)
            .await;
        if self
            .deletion_fence
            .folded_auth_reservations
            .read()
            .await
            .contains(&(
                task.creator.clone(),
                task.submitted_proof_bundle.bundle_id.clone(),
            ))
        {
            return Err(ApplicationError::VerificationTaskConflict);
        }
        if self
            .deletion_fence
            .deletion_cutoffs
            .read()
            .await
            .contains(&(task.creator.clone(), lock_id.clone()))
        {
            return Err(ApplicationError::ContentLockDeletionInProgress);
        }
        let mut fence_records = self.deletion_fence.records.write().await;
        let mut current_statuses = self.deletion_fence.current_statuses.write().await;
        let mut records = self.records.write().await;
        if fence_records.contains_key(&task.task_id) && !records.contains_key(&task.task_id) {
            return Err(ApplicationError::DuplicateRecord {
                record: "verification_task",
            });
        }
        if fence_records.iter().any(|(task_id, record)| {
            record.creator == task.creator
                && record.bundle_id == task.submitted_proof_bundle.bundle_id
                && !records.contains_key(task_id)
        }) {
            return Err(ApplicationError::VerificationTaskConflict);
        }
        if let Some(existing) = records.values().find(|existing| {
            existing.creator == task.creator
                && existing.submitted_proof_bundle.bundle_id
                    == task.submitted_proof_bundle.bundle_id
        }) {
            return if existing.submitted_proof_bundle == task.submitted_proof_bundle {
                Err(ApplicationError::DuplicateRecord {
                    record: "verification_task",
                })
            } else {
                Err(ApplicationError::VerificationTaskConflict)
            };
        }
        if records.contains_key(&task.task_id) {
            return Err(ApplicationError::DuplicateRecord {
                record: "verification_task",
            });
        }
        fence_records.insert(
            task.task_id,
            InMemoryVerificationTaskFenceRecord {
                creator: task.creator.clone(),
                lock_id,
                bundle_id: task.submitted_proof_bundle.bundle_id.clone(),
                paykit_admission_required: task
                    .submitted_proof_bundle
                    .proofs
                    .iter()
                    .any(|proof| proof.verifier_type == VerifierType::PaykitPayment),
                invoice_admission_ready: true,
                status: task.status,
                entitlement_publication_claim_token: None,
                deletion_job_id: None,
            },
        );
        current_statuses.insert(task.task_id, task.status);
        records.insert(task.task_id, task.clone());
        drop(records);
        drop(current_statuses);
        drop(fence_records);
        drop(_admission_guard);
        if let Some(claimer) = self.verification_task_claimer() {
            claimer
                .register_task(task, InvoiceAdmissionPhase::Ready)
                .await;
        }
        Ok(())
    }

    async fn update_verification_task(
        &self,
        task: VerificationTaskRecord,
    ) -> Result<(), ApplicationError> {
        let mut current_statuses = self.deletion_fence.current_statuses.write().await;
        let mut records = self.records.write().await;
        let Some(stored) = records.get(&task.task_id) else {
            return Err(ApplicationError::MissingRecord {
                record: "verification_task",
            });
        };
        let updated = stored.with_lifecycle_of(&task);
        current_statuses.insert(updated.task_id, updated.status);
        records.insert(updated.task_id, updated);
        Ok(())
    }

    async fn update_verification_tasks_atomically(
        &self,
        tasks: Vec<VerificationTaskRecord>,
    ) -> Result<(), ApplicationError> {
        let mut fence_records = self.deletion_fence.records.write().await;
        let mut records = self.records.write().await;
        if tasks
            .iter()
            .any(|task| !records.contains_key(&task.task_id))
        {
            return Err(ApplicationError::MissingRecord {
                record: "verification_task",
            });
        }
        for task in tasks {
            let updated = records
                .get(&task.task_id)
                .expect("presence checked under the same write lock")
                .with_lifecycle_of(&task);
            if let Some(fence_record) = fence_records.get_mut(&updated.task_id) {
                fence_record.status = updated.status;
            }
            records.insert(updated.task_id, updated);
        }
        Ok(())
    }

    async fn get_verification_task(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<VerificationTaskRecord>, ApplicationError> {
        Ok(self.records.read().await.get(task_id).cloned())
    }

    async fn get_verification_task_by_handle(
        &self,
        creator: &CreatorPubky,
        bundle_id: &BundleId,
    ) -> Result<Option<VerificationTaskRecord>, ApplicationError> {
        Ok(self
            .records
            .read()
            .await
            .values()
            .find(|task| {
                &task.creator == creator && &task.submitted_proof_bundle.bundle_id == bundle_id
            })
            .cloned())
    }

    async fn purge_verification_tasks(&self, task_ids: &[TaskId]) -> Result<(), ApplicationError> {
        let task_ids = task_ids.iter().copied().collect::<HashSet<_>>();
        self.records
            .write()
            .await
            .retain(|task_id, _| !task_ids.contains(task_id));
        self.invoice_admissions
            .write()
            .await
            .retain(|task_id, _| !task_ids.contains(task_id));
        if let Some(claimer) = self.verification_task_claimer() {
            for task_id in &task_ids {
                claimer.remove_task(task_id).await;
            }
        }
        Ok(())
    }

    async fn delete_verification_task(&self, task_id: &TaskId) -> Result<(), ApplicationError> {
        let task = self.records.read().await.get(task_id).cloned();
        if task.is_none() {
            return Ok(());
        }
        let _admission_guard = if let Some(task) = task.as_ref() {
            Some(
                self.deletion_fence
                    .acquire_lock_admission(
                        &task.creator,
                        task.submitted_proof_bundle.pubky_lock_resource.lock_id(),
                    )
                    .await,
            )
        } else {
            None
        };
        let mut fence_records = self.deletion_fence.records.write().await;
        let mut current_statuses = self.deletion_fence.current_statuses.write().await;
        let mut records = self.records.write().await;
        let mut admissions = self.invoice_admissions.write().await;
        fence_records.remove(task_id);
        current_statuses.remove(task_id);
        records.remove(task_id);
        admissions.remove(task_id);
        drop(admissions);
        drop(records);
        drop(current_statuses);
        drop(fence_records);
        drop(_admission_guard);
        if let Some(claimer) = self.verification_task_claimer() {
            claimer.remove_task(task_id).await;
        }
        Ok(())
    }
}

#[async_trait]
impl InvoiceAdmissionRepository for InMemoryVerificationTaskRepository {
    async fn insert_invoice_pending_task(
        &self,
        task: VerificationTaskRecord,
        intent: InvoiceAdmissionIntentV1,
    ) -> Result<InvoiceAdmissionRecord, ApplicationError> {
        validate_invoice_admission_inputs(&task, &intent)?;
        let lock_id = task
            .submitted_proof_bundle
            .pubky_lock_resource
            .lock_id()
            .clone();
        let _admission_guard = self
            .deletion_fence
            .acquire_lock_admission(&task.creator, &lock_id)
            .await;
        if self
            .deletion_fence
            .deletion_cutoffs
            .read()
            .await
            .contains(&(task.creator.clone(), lock_id.clone()))
        {
            return Err(ApplicationError::ContentLockDeletionInProgress);
        }
        let mut fence_records = self.deletion_fence.records.write().await;
        let mut current_statuses = self.deletion_fence.current_statuses.write().await;
        let mut records = self.records.write().await;
        let mut admissions = self.invoice_admissions.write().await;
        if fence_records.contains_key(&task.task_id) && !records.contains_key(&task.task_id) {
            return Err(ApplicationError::DuplicateRecord {
                record: "verification_task",
            });
        }
        if fence_records.iter().any(|(task_id, record)| {
            record.creator == task.creator
                && record.bundle_id == task.submitted_proof_bundle.bundle_id
                && !records.contains_key(task_id)
        }) {
            return Err(ApplicationError::VerificationTaskConflict);
        }
        if let Some(existing) = records.values().find(|existing| {
            existing.creator == task.creator
                && existing.submitted_proof_bundle.bundle_id
                    == task.submitted_proof_bundle.bundle_id
        }) {
            return match admissions.get(&existing.task_id).map(|state| &state.record) {
                Some(admission)
                    if existing.submitted_proof_bundle == task.submitted_proof_bundle
                        && admission.intent == intent =>
                {
                    Ok(admission.clone())
                }
                _ => Err(ApplicationError::VerificationTaskConflict),
            };
        }
        if records.contains_key(&task.task_id) {
            return Err(ApplicationError::DuplicateRecord {
                record: "verification_task",
            });
        }

        let admission = InvoiceAdmissionRecord {
            task: task.clone(),
            phase: InvoiceAdmissionPhase::InvoicePending,
            intent,
            admission_deadline_at: task.submitted_at + time::Duration::minutes(10),
            next_attempt_at: Some(task.submitted_at),
            attempt_count: 0,
            retry_reason: None,
            invoice_created_at: None,
            payment_deadline: None,
        };
        admissions.insert(
            task.task_id,
            MemoryInvoiceAdmission {
                record: admission.clone(),
                claimed_by: None,
                claim_token: None,
                claim_expires_at: None,
            },
        );
        fence_records.insert(
            task.task_id,
            InMemoryVerificationTaskFenceRecord {
                creator: task.creator.clone(),
                lock_id,
                bundle_id: task.submitted_proof_bundle.bundle_id.clone(),
                paykit_admission_required: true,
                invoice_admission_ready: false,
                status: task.status,
                entitlement_publication_claim_token: None,
                deletion_job_id: None,
            },
        );
        current_statuses.insert(task.task_id, task.status);
        records.insert(task.task_id, task.clone());
        drop(admissions);
        drop(records);
        drop(current_statuses);
        drop(fence_records);
        drop(_admission_guard);
        if let Some(claimer) = self.verification_task_claimer() {
            claimer
                .register_task(task, InvoiceAdmissionPhase::InvoicePending)
                .await;
        }
        Ok(admission)
    }

    async fn get_invoice_admission(
        &self,
        task_id: &TaskId,
    ) -> Result<Option<InvoiceAdmissionRecord>, ApplicationError> {
        Ok(self
            .invoice_admissions
            .read()
            .await
            .get(task_id)
            .map(|state| state.record.clone()))
    }

    async fn claim_next_invoice_admission(
        &self,
        worker_id: &str,
        now: time::OffsetDateTime,
        claim_ttl: time::Duration,
    ) -> Result<Option<ClaimedInvoiceAdmission>, ApplicationError> {
        let mut admissions = self.invoice_admissions.write().await;
        let Some((_, state)) = admissions
            .iter_mut()
            .filter(|(_, state)| {
                state.record.phase == InvoiceAdmissionPhase::InvoicePending
                    && state
                        .record
                        .next_attempt_at
                        .or(state.claim_expires_at)
                        .is_some_and(|claimable_at| claimable_at <= now)
                    && state
                        .claim_expires_at
                        .is_none_or(|claim_expires_at| claim_expires_at <= now)
            })
            .min_by_key(|(_, state)| {
                (
                    state.record.next_attempt_at.or(state.claim_expires_at),
                    state.record.task.submitted_at,
                    state.record.task.task_id.to_string(),
                )
            })
        else {
            return Ok(None);
        };
        let claim_token = uuid::Uuid::new_v4();
        state.claimed_by = Some(worker_id.to_owned());
        state.claim_token = Some(claim_token);
        state.claim_expires_at = Some(now + claim_ttl);
        state.record.next_attempt_at = None;
        state.record.attempt_count = state.record.attempt_count.saturating_add(1);
        Ok(Some(ClaimedInvoiceAdmission {
            admission: state.record.clone(),
            claim_token,
            deadline_expired: now >= state.record.admission_deadline_at,
        }))
    }

    async fn mark_invoice_admission_ready(
        &self,
        task_id: &TaskId,
        worker_id: &str,
        claim_token: &uuid::Uuid,
        now: time::OffsetDateTime,
        invoice_created_at: time::OffsetDateTime,
        payment_deadline: time::OffsetDateTime,
    ) -> Result<Option<InvoiceAdmissionRecord>, ApplicationError> {
        if payment_deadline <= invoice_created_at {
            return Err(ApplicationError::InvalidVerificationTaskState {
                message: "invoice payment deadline must follow invoice creation".to_owned(),
            });
        }
        let mut admissions = self.invoice_admissions.write().await;
        let Some(state) = admissions.get_mut(task_id).filter(|state| {
            state.record.phase == InvoiceAdmissionPhase::InvoicePending
                && state.claimed_by.as_deref() == Some(worker_id)
                && state.claim_token.as_ref() == Some(claim_token)
                && state
                    .claim_expires_at
                    .is_some_and(|claim_expires_at| claim_expires_at > now)
        }) else {
            return Ok(None);
        };
        state.record.phase = InvoiceAdmissionPhase::Ready;
        state.record.invoice_created_at = Some(invoice_created_at);
        state.record.payment_deadline = Some(payment_deadline);
        state.record.next_attempt_at = None;
        state.record.retry_reason = None;
        state.claimed_by = None;
        state.claim_token = None;
        state.claim_expires_at = None;
        let record = state.record.clone();
        drop(admissions);
        if let Some(fence_record) = self.deletion_fence.records.write().await.get_mut(task_id) {
            fence_record.invoice_admission_ready = true;
        }
        if let Some(claimer) = self.verification_task_claimer() {
            claimer
                .mark_invoice_admission_ready(task_id, payment_deadline)
                .await;
        }
        Ok(Some(record))
    }

    async fn schedule_invoice_admission_retry(
        &self,
        task_id: &TaskId,
        worker_id: &str,
        claim_token: &uuid::Uuid,
        now: time::OffsetDateTime,
        retry_after: time::Duration,
        retry_reason: Option<InvoiceAdmissionRetryReason>,
    ) -> Result<Option<InvoiceAdmissionRecord>, ApplicationError> {
        let mut admissions = self.invoice_admissions.write().await;
        let Some(state) = admissions.get_mut(task_id).filter(|state| {
            state.record.phase == InvoiceAdmissionPhase::InvoicePending
                && state.record.admission_deadline_at > now
                && state.claimed_by.as_deref() == Some(worker_id)
                && state.claim_token.as_ref() == Some(claim_token)
                && state.claim_expires_at.is_some_and(|expires| expires > now)
        }) else {
            return Ok(None);
        };
        state.record.next_attempt_at =
            Some((now + retry_after).min(state.record.admission_deadline_at));
        if retry_reason.is_some() {
            state.record.retry_reason = retry_reason;
        }
        state.claimed_by = None;
        state.claim_token = None;
        state.claim_expires_at = None;
        Ok(Some(state.record.clone()))
    }

    async fn mark_invoice_admission_failed(
        &self,
        task_id: &TaskId,
        worker_id: &str,
        claim_token: &uuid::Uuid,
        now: time::OffsetDateTime,
        failure_message: &str,
    ) -> Result<Option<InvoiceAdmissionRecord>, ApplicationError> {
        let message = failure_message.trim();
        if message.is_empty() {
            return Err(ApplicationError::InvalidVerificationTaskFailureMessage);
        }
        let task = self.records.read().await.get(task_id).cloned();
        let Some(task) = task else {
            return Ok(None);
        };
        let _admission_guard = self
            .deletion_fence
            .acquire_lock_admission(
                &task.creator,
                task.submitted_proof_bundle.pubky_lock_resource.lock_id(),
            )
            .await;
        let mut fence_records = self.deletion_fence.records.write().await;
        let mut current_statuses = self.deletion_fence.current_statuses.write().await;
        let mut records = self.records.write().await;
        let mut admissions = self.invoice_admissions.write().await;
        let Some(state) = admissions.get_mut(task_id).filter(|state| {
            state.record.phase == InvoiceAdmissionPhase::InvoicePending
                && state.claimed_by.as_deref() == Some(worker_id)
                && state.claim_token.as_ref() == Some(claim_token)
                && state.claim_expires_at.is_some_and(|expires| expires > now)
        }) else {
            return Ok(None);
        };
        state.record.phase = InvoiceAdmissionPhase::Failed;
        state.record.task.status = VerificationTaskStatus::Failed;
        state.record.task.started_at = Some(now);
        state.record.task.completed_at = Some(now);
        state.record.task.failure_message = Some(message.to_owned());
        state.record.next_attempt_at = None;
        state.record.retry_reason = None;
        state.claimed_by = None;
        state.claim_token = None;
        state.claim_expires_at = None;
        let updated = task.with_lifecycle_of(&state.record.task);
        records.insert(*task_id, updated);
        current_statuses.insert(*task_id, VerificationTaskStatus::Failed);
        if let Some(fence_record) = fence_records.get_mut(task_id) {
            fence_record.status = VerificationTaskStatus::Failed;
        }
        Ok(Some(state.record.clone()))
    }
}

fn validate_invoice_admission_inputs(
    task: &VerificationTaskRecord,
    intent: &InvoiceAdmissionIntentV1,
) -> Result<(), ApplicationError> {
    if intent.version != INVOICE_ADMISSION_INTENT_VERSION
        || intent.payment_in == 0
        || task.status != VerificationTaskStatus::Pending
        || task.creator != intent.creator
        || task.submitted_proof_bundle.bundle_id != intent.bundle_id
        || task.submitted_proof_bundle.pubky_lock_resource != intent.lock_resource
        || task.submitted_proof_bundle.reader_public_key.as_ref() != Some(&intent.reader)
    {
        return Err(ApplicationError::InvalidVerificationTaskState {
            message: "invoice admission intent diverges from pending verification task".to_owned(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;
    use std::sync::Arc;

    use serde_json::json;
    use time::macros::datetime;

    use locks_core::ids::{BundleId, CreatorPubky, PubkyLockResource};
    use locks_core::lock_policy::VerifierType;
    use locks_core::verification::{Proof, SUBMITTED_PROOF_BUNDLE_VERSION, SubmittedProofBundle};

    use super::*;
    use crate::application::models::{
        INVOICE_ADMISSION_INTENT_VERSION, InvoiceAdmissionIntentV1, InvoiceAdmissionPhase,
        VerificationTaskStatus,
    };
    use crate::application::ports::{InvoiceAdmissionRepository, VerificationTaskClaimer};

    const TASK_ID: &str = "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d10";
    const OTHER_TASK_ID: &str = "018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2d11";
    const LOCK_ID: &str = "000G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG";
    const BUNDLE_ID: &str = "000G40R40M30E209185GR38E1W";

    #[tokio::test]
    async fn ordinary_v1_admission_rejects_pending_folded_handle_even_for_different_lock() {
        let fence = Arc::new(InMemoryVerificationTaskDeletionFence::new());
        let repo = InMemoryVerificationTaskRepository::with_deletion_fence(Arc::clone(&fence));
        let mut ordinary = task(VerificationTaskStatus::Pending);
        ordinary.submitted_proof_bundle.pubky_lock_resource =
            PubkyLockResource::from_str(&format!(
                "{}/pub/app.locks/100G40R40M30E209185GR38E1W8124GK2GAHC5RR34D1P70X3RFG.json",
                ordinary.creator
            ))
            .unwrap();
        fence.folded_auth_reservations.write().await.insert((
            ordinary.creator.clone(),
            ordinary.submitted_proof_bundle.bundle_id.clone(),
        ));

        assert_eq!(
            repo.insert_verification_task(ordinary).await,
            Err(ApplicationError::VerificationTaskConflict)
        );
    }

    #[tokio::test]
    async fn insert_update_read_and_delete_use_explicit_semantics() {
        let repo = InMemoryVerificationTaskRepository::new();
        let task_id = TaskId::from_str(TASK_ID).unwrap();
        let pending = task(VerificationTaskStatus::Pending);
        let in_progress = pending
            .transition_to(
                VerificationTaskStatus::InProgress,
                datetime!(2026-05-29 12:01:00 UTC),
                None,
            )
            .unwrap();

        assert_eq!(repo.get_verification_task(&task_id).await.unwrap(), None);
        assert_eq!(
            repo.update_verification_task(pending.clone()).await,
            Err(ApplicationError::MissingRecord {
                record: "verification_task",
            })
        );

        repo.insert_verification_task(pending.clone())
            .await
            .unwrap();
        assert_eq!(
            repo.insert_verification_task(pending.clone()).await,
            Err(ApplicationError::DuplicateRecord {
                record: "verification_task",
            })
        );

        repo.update_verification_task(in_progress.clone())
            .await
            .unwrap();
        assert_eq!(
            repo.get_verification_task(&task_id).await.unwrap(),
            Some(in_progress)
        );

        repo.delete_verification_task(&task_id).await.unwrap();
        repo.delete_verification_task(&task_id).await.unwrap();
        assert_eq!(repo.get_verification_task(&task_id).await.unwrap(), None);
    }

    #[tokio::test]
    async fn repository_callbacks_do_not_await_claimer_while_holding_admission_guard() {
        let fence = Arc::new(InMemoryVerificationTaskDeletionFence::new());
        let repo = Arc::new(InMemoryVerificationTaskRepository::with_deletion_fence(
            Arc::clone(&fence),
        ));
        let first = task(VerificationTaskStatus::Pending);
        repo.insert_verification_task(first.clone()).await.unwrap();
        let claimer = Arc::new(InMemoryVerificationTaskClaimer::with_task_repository(
            vec![first.clone()],
            repo.clone(),
        ));
        repo.attach_verification_task_claimer(Arc::downgrade(&claimer));

        let admission = fence
            .acquire_lock_admission(
                &first.creator,
                first.submitted_proof_bundle.pubky_lock_resource.lock_id(),
            )
            .await;
        let second = task_with(
            OTHER_TASK_ID,
            "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy",
            "000G40R40M30E209185GR38E1V",
            VerificationTaskStatus::Pending,
        );
        let inserting_repo = Arc::clone(&repo);
        let inserting =
            tokio::spawn(async move { inserting_repo.insert_verification_task(second).await });
        tokio::task::yield_now().await;
        assert!(!inserting.is_finished());

        let claiming = tokio::spawn(async move {
            claimer
                .claim_next_verification_task(
                    "worker",
                    first.submitted_at,
                    first.submitted_at + time::Duration::minutes(1),
                )
                .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        drop(admission);

        let (inserted, claimed) = tokio::time::timeout(std::time::Duration::from_secs(1), async {
            tokio::join!(inserting, claiming)
        })
        .await
        .expect("repository/claimer lock cycle must not deadlock");
        inserted.unwrap().unwrap();
        assert!(claimed.unwrap().unwrap().is_some());
    }

    #[tokio::test]
    async fn lookup_by_handle_matches_creator_and_bundle_id() {
        let repo = InMemoryVerificationTaskRepository::new();
        let creator =
            CreatorPubky::from_str("pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy")
                .unwrap();
        let other_creator =
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap();
        let bundle_id = BundleId::from_str(BUNDLE_ID).unwrap();
        let task = task_with(
            TASK_ID,
            "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy",
            BUNDLE_ID,
            VerificationTaskStatus::Pending,
        );
        let other_creator_task = task_with(
            OTHER_TASK_ID,
            "pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky",
            BUNDLE_ID,
            VerificationTaskStatus::Pending,
        );

        repo.insert_verification_task(other_creator_task.clone())
            .await
            .unwrap();
        repo.insert_verification_task(task.clone()).await.unwrap();

        assert_eq!(
            repo.get_verification_task_by_handle(&creator, &bundle_id)
                .await
                .unwrap(),
            Some(task)
        );
        assert_eq!(
            repo.get_verification_task_by_handle(&other_creator, &bundle_id)
                .await
                .unwrap(),
            Some(other_creator_task)
        );
        assert_eq!(
            repo.get_verification_task_by_handle(
                &CreatorPubky::from_str(
                    "pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo"
                )
                .unwrap(),
                &bundle_id,
            )
            .await
            .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn insert_replays_exact_public_handle_and_rejects_changed_payload() {
        let repo = InMemoryVerificationTaskRepository::new();
        let original = task_with(
            TASK_ID,
            "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy",
            BUNDLE_ID,
            VerificationTaskStatus::Pending,
        );
        let duplicate_handle = task_with(
            OTHER_TASK_ID,
            "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy",
            BUNDLE_ID,
            VerificationTaskStatus::Pending,
        );

        repo.insert_verification_task(original.clone())
            .await
            .unwrap();
        let started = original
            .clone()
            .transition_to(
                VerificationTaskStatus::InProgress,
                datetime!(2026-05-29 12:01:00 UTC),
                None,
            )
            .unwrap();
        repo.update_verification_task(started.clone())
            .await
            .unwrap();

        assert_eq!(
            repo.insert_verification_task(duplicate_handle.clone())
                .await,
            Err(ApplicationError::DuplicateRecord {
                record: "verification_task",
            })
        );
        let mut changed = duplicate_handle;
        changed.submitted_proof_bundle.proofs.clear();
        assert_eq!(
            repo.insert_verification_task(changed).await,
            Err(ApplicationError::VerificationTaskConflict)
        );
        assert_eq!(
            repo.get_verification_task(&TaskId::from_str(TASK_ID).unwrap())
                .await
                .unwrap(),
            Some(started)
        );
        assert_eq!(
            repo.get_verification_task(&TaskId::from_str(OTHER_TASK_ID).unwrap())
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn invoice_admission_insert_is_exactly_replayable_and_sets_ten_minute_deadline() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        let intent = invoice_intent(&task);

        let inserted = repo
            .insert_invoice_pending_task(task.clone(), intent.clone())
            .await
            .unwrap();
        let replayed = repo
            .insert_invoice_pending_task(task.clone(), intent.clone())
            .await
            .unwrap();

        assert_eq!(inserted, replayed);
        assert_eq!(inserted.task, task);
        assert_eq!(inserted.phase, InvoiceAdmissionPhase::InvoicePending);
        assert_eq!(inserted.intent, intent);
        assert_eq!(
            inserted.admission_deadline_at,
            task.submitted_at + time::Duration::minutes(10)
        );
        assert_eq!(inserted.next_attempt_at, Some(task.submitted_at));
        assert_eq!(inserted.attempt_count, 0);

        let mut changed = intent;
        changed.reader =
            CreatorPubky::from_str("pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo")
                .unwrap();
        let mut changed_task = task;
        changed_task.submitted_proof_bundle.reader_public_key = Some(changed.reader.clone());
        assert_eq!(
            repo.insert_invoice_pending_task(changed_task, changed)
                .await,
            Err(ApplicationError::VerificationTaskConflict)
        );
    }

    #[tokio::test]
    async fn invoice_admission_insert_rejects_unsupported_intent_version() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        let mut intent = invoice_intent(&task);
        intent.version = INVOICE_ADMISSION_INTENT_VERSION + 1;

        assert!(matches!(
            repo.insert_invoice_pending_task(task, intent).await,
            Err(ApplicationError::InvalidVerificationTaskState { message })
                if message.contains("intent diverges")
        ));
    }

    #[tokio::test]
    async fn invoice_admission_ready_transition_rejects_stale_claim_token() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        repo.insert_invoice_pending_task(task.clone(), invoice_intent(&task))
            .await
            .unwrap();
        let claim = repo
            .claim_next_invoice_admission("worker-a", task.submitted_at, time::Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            repo.mark_invoice_admission_ready(
                &task.task_id,
                "worker-a",
                &uuid::Uuid::new_v4(),
                task.submitted_at,
                task.submitted_at,
                task.submitted_at + time::Duration::hours(24),
            )
            .await
            .unwrap(),
            None
        );
        assert_eq!(
            repo.schedule_invoice_admission_retry(
                &task.task_id,
                "worker-a",
                &uuid::Uuid::new_v4(),
                task.submitted_at,
                time::Duration::seconds(5),
                None,
            )
            .await
            .unwrap(),
            None
        );
        assert_eq!(
            repo.mark_invoice_admission_failed(
                &task.task_id,
                "worker-a",
                &uuid::Uuid::new_v4(),
                task.submitted_at,
                "invoice admission failed",
            )
            .await
            .unwrap(),
            None
        );
        let ready = repo
            .mark_invoice_admission_ready(
                &task.task_id,
                "worker-a",
                &claim.claim_token,
                task.submitted_at,
                task.submitted_at,
                task.submitted_at + time::Duration::hours(24),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ready.phase, InvoiceAdmissionPhase::Ready);
        assert_eq!(ready.task.status, VerificationTaskStatus::Pending);
        assert_eq!(ready.next_attempt_at, None);
    }

    #[tokio::test]
    async fn invoice_admission_reclaims_expired_lease_with_fresh_token() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        repo.insert_invoice_pending_task(task.clone(), invoice_intent(&task))
            .await
            .unwrap();
        let lease = time::Duration::seconds(5);
        let first = repo
            .claim_next_invoice_admission("worker-a", task.submitted_at, lease)
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            repo.claim_next_invoice_admission(
                "worker-b",
                task.submitted_at + lease - time::Duration::nanoseconds(1),
                lease,
            )
            .await
            .unwrap(),
            None
        );
        let second = repo
            .claim_next_invoice_admission("worker-b", task.submitted_at + lease, lease)
            .await
            .unwrap()
            .unwrap();

        assert_ne!(second.claim_token, first.claim_token);
        assert_eq!(second.admission.attempt_count, 2);
    }

    #[tokio::test]
    async fn invoice_admission_retry_is_due_gated_and_failure_is_fenced() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        repo.insert_invoice_pending_task(task.clone(), invoice_intent(&task))
            .await
            .unwrap();
        let first = repo
            .claim_next_invoice_admission("worker-a", task.submitted_at, time::Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();
        let due_at = task.submitted_at + time::Duration::seconds(5);
        let retry = repo
            .schedule_invoice_admission_retry(
                &task.task_id,
                "worker-a",
                &first.claim_token,
                task.submitted_at,
                time::Duration::seconds(5),
                None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retry.next_attempt_at, Some(due_at));
        assert_eq!(retry.attempt_count, 1);
        assert_eq!(
            repo.claim_next_invoice_admission(
                "worker-b",
                due_at - time::Duration::nanoseconds(1),
                time::Duration::minutes(1),
            )
            .await
            .unwrap(),
            None
        );
        let second = repo
            .claim_next_invoice_admission("worker-b", due_at, time::Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.admission.attempt_count, 2);

        let failed = repo
            .mark_invoice_admission_failed(
                &task.task_id,
                "worker-b",
                &second.claim_token,
                due_at,
                "invoice admission failed",
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(failed.phase, InvoiceAdmissionPhase::Failed);
        assert_eq!(failed.task.status, VerificationTaskStatus::Failed);
        assert_eq!(
            failed.task.failure_message.as_deref(),
            Some("invoice admission failed")
        );
        assert_eq!(failed.task.entitlement_to_publish, None);
        assert_eq!(failed.next_attempt_at, None);
    }

    #[tokio::test]
    async fn invoice_admission_retry_keeps_reader_setup_reason_across_other_transient_errors() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        repo.insert_invoice_pending_task(task.clone(), invoice_intent(&task))
            .await
            .unwrap();
        let first = repo
            .claim_next_invoice_admission("worker-a", task.submitted_at, time::Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();
        repo.schedule_invoice_admission_retry(
            &task.task_id,
            "worker-a",
            &first.claim_token,
            task.submitted_at,
            time::Duration::ZERO,
            Some(InvoiceAdmissionRetryReason::ReaderWalletSetupNeeded),
        )
        .await
        .unwrap()
        .unwrap();
        let second = repo
            .claim_next_invoice_admission("worker-b", task.submitted_at, time::Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();
        let retry = repo
            .schedule_invoice_admission_retry(
                &task.task_id,
                "worker-b",
                &second.claim_token,
                task.submitted_at,
                time::Duration::seconds(1),
                None,
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            retry.retry_reason,
            Some(InvoiceAdmissionRetryReason::ReaderWalletSetupNeeded)
        );
    }

    #[tokio::test]
    async fn invoice_admission_fractional_claim_and_retry_durations_keep_precision() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        repo.insert_invoice_pending_task(task.clone(), invoice_intent(&task))
            .await
            .unwrap();

        let claim_ttl = time::Duration::milliseconds(750);
        let claim = repo
            .claim_next_invoice_admission("worker-a", task.submitted_at, claim_ttl)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            repo.invoice_admissions
                .read()
                .await
                .get(&task.task_id)
                .unwrap()
                .claim_expires_at,
            Some(task.submitted_at + claim_ttl)
        );

        let retry_started_at = task.submitted_at + time::Duration::milliseconds(250);
        let retry_after = time::Duration::milliseconds(1_250);
        let retry = repo
            .schedule_invoice_admission_retry(
                &task.task_id,
                "worker-a",
                &claim.claim_token,
                retry_started_at,
                retry_after,
                None,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retry.next_attempt_at, Some(retry_started_at + retry_after));
    }

    #[tokio::test]
    async fn expired_invoice_admission_remains_claimable_for_terminal_failure() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        let inserted = repo
            .insert_invoice_pending_task(task.clone(), invoice_intent(&task))
            .await
            .unwrap();

        let claim = repo
            .claim_next_invoice_admission(
                "worker-a",
                inserted.admission_deadline_at,
                time::Duration::minutes(1),
            )
            .await
            .unwrap()
            .expect("deadline-expired admission remains eligible for terminalization");
        assert_eq!(claim.admission.task.task_id, task.task_id);
        assert!(claim.deadline_expired);
        assert!(
            repo.mark_invoice_admission_failed(
                &task.task_id,
                "worker-a",
                &claim.claim_token,
                inserted.admission_deadline_at,
                "invoice admission deadline expired",
            )
            .await
            .unwrap()
            .is_some()
        );
    }

    #[tokio::test]
    async fn invoice_admission_ready_accepts_live_claim_that_finishes_after_deadline() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        let inserted = repo
            .insert_invoice_pending_task(task.clone(), invoice_intent(&task))
            .await
            .unwrap();
        let claimed_at = inserted.admission_deadline_at - time::Duration::seconds(5);
        let claim = repo
            .claim_next_invoice_admission("worker-a", claimed_at, time::Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();
        assert!(!claim.deadline_expired);

        let ready = repo
            .mark_invoice_admission_ready(
                &task.task_id,
                "worker-a",
                &claim.claim_token,
                inserted.admission_deadline_at + time::Duration::seconds(10),
                task.submitted_at,
                task.submitted_at + time::Duration::hours(24),
            )
            .await
            .unwrap()
            .expect("a live claim taken before the deadline may mark ready after it");
        assert_eq!(ready.phase, InvoiceAdmissionPhase::Ready);
        assert_eq!(ready.task.status, VerificationTaskStatus::Pending);
        assert_eq!(
            repo.claim_next_invoice_admission(
                "worker-b",
                inserted.admission_deadline_at + time::Duration::minutes(5),
                time::Duration::minutes(1),
            )
            .await
            .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn invoice_admission_deadline_still_bounds_retries_and_lease_fences_late_ready() {
        let repo = InMemoryVerificationTaskRepository::new();
        let mut task = task(VerificationTaskStatus::Pending);
        task.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky")
                .unwrap(),
        );
        let inserted = repo
            .insert_invoice_pending_task(task.clone(), invoice_intent(&task))
            .await
            .unwrap();
        let claim = repo
            .claim_next_invoice_admission(
                "worker-a",
                inserted.admission_deadline_at - time::Duration::seconds(5),
                time::Duration::minutes(1),
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            repo.schedule_invoice_admission_retry(
                &task.task_id,
                "worker-a",
                &claim.claim_token,
                inserted.admission_deadline_at + time::Duration::seconds(1),
                time::Duration::seconds(5),
                None,
            )
            .await
            .unwrap(),
            None
        );
        let after_lease = inserted.admission_deadline_at + time::Duration::minutes(2);
        assert_eq!(
            repo.mark_invoice_admission_ready(
                &task.task_id,
                "worker-a",
                &claim.claim_token,
                after_lease,
                task.submitted_at,
                task.submitted_at + time::Duration::hours(24),
            )
            .await
            .unwrap(),
            None
        );
        let reclaimed = repo
            .claim_next_invoice_admission("worker-b", after_lease, time::Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();
        assert!(reclaimed.deadline_expired);
        assert_eq!(
            repo.mark_invoice_admission_ready(
                &task.task_id,
                "worker-a",
                &claim.claim_token,
                after_lease,
                task.submitted_at,
                task.submitted_at + time::Duration::hours(24),
            )
            .await
            .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn single_and_atomic_updates_keep_the_stored_bundle_and_client_reference() {
        let repo = InMemoryVerificationTaskRepository::new();
        let stored = task_with_reference(TASK_ID, BUNDLE_ID, "order-1");
        let other = task_with_reference(OTHER_TASK_ID, "000G40R40M30E209185GR38E1V", "order-9");
        repo.insert_verification_task(stored.clone()).await.unwrap();
        repo.insert_verification_task(other.clone()).await.unwrap();

        let started = tampered(
            stored
                .transition_to(
                    VerificationTaskStatus::InProgress,
                    datetime!(2026-05-29 12:01:00 UTC),
                    None,
                )
                .unwrap(),
        );
        repo.update_verification_task(started.clone())
            .await
            .unwrap();
        let after_single = repo
            .get_verification_task(&stored.task_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_single.status, VerificationTaskStatus::InProgress);
        assert_eq!(after_single.started_at, started.started_at);
        assert_eq!(
            after_single.submitted_proof_bundle,
            stored.submitted_proof_bundle
        );
        assert_eq!(after_single.submitted_at, stored.submitted_at);

        let expired = |record: &VerificationTaskRecord| {
            let in_progress = if record.status == VerificationTaskStatus::Pending {
                record
                    .transition_to(
                        VerificationTaskStatus::InProgress,
                        datetime!(2026-05-29 12:01:00 UTC),
                        None,
                    )
                    .unwrap()
            } else {
                record.clone()
            };
            tampered(
                in_progress
                    .expire(
                        crate::application::models::VerificationTerminalReason::ContentLockDeleted,
                        datetime!(2026-05-29 12:02:00 UTC),
                    )
                    .unwrap(),
            )
        };
        repo.update_verification_tasks_atomically(vec![expired(&after_single), expired(&other)])
            .await
            .unwrap();
        for original in [&stored, &other] {
            let reread = repo
                .get_verification_task(&original.task_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(reread.status, VerificationTaskStatus::Expired);
            assert_eq!(
                reread.submitted_proof_bundle,
                original.submitted_proof_bundle
            );
        }
    }

    #[tokio::test]
    async fn claimed_transition_keeps_the_stored_bundle_and_client_reference() {
        let repo = Arc::new(InMemoryVerificationTaskRepository::new());
        let stored = task_with_reference(TASK_ID, BUNDLE_ID, "order-1");
        repo.insert_verification_task(stored.clone()).await.unwrap();
        let claimer = InMemoryVerificationTaskClaimer::with_task_repository(
            vec![stored.clone()],
            repo.clone(),
        );
        let now = stored.submitted_at;
        let claimed = claimer
            .claim_next_verification_task("worker", now, now + time::Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();

        let failed = tampered(
            claimed
                .task
                .transition_to(
                    VerificationTaskStatus::Failed,
                    now + time::Duration::seconds(5),
                    Some("verifier rejected proof".to_owned()),
                )
                .unwrap(),
        );
        let persisted = claimer
            .persist_claimed_verification_task_transition(
                failed,
                "worker",
                &claimed.claim_token,
                now + time::Duration::seconds(5),
            )
            .await
            .unwrap()
            .unwrap();

        assert_eq!(persisted.status, VerificationTaskStatus::Failed);
        assert_eq!(
            persisted.submitted_proof_bundle,
            stored.submitted_proof_bundle
        );
        let reread = repo
            .get_verification_task(&stored.task_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reread.status, VerificationTaskStatus::Failed);
        assert_eq!(reread.submitted_proof_bundle, stored.submitted_proof_bundle);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_submissions_with_different_client_references_store_one() {
        const RACERS: usize = 8;
        let repo = Arc::new(InMemoryVerificationTaskRepository::new());
        let barrier = Arc::new(tokio::sync::Barrier::new(RACERS));
        let mut racers = Vec::new();
        for index in 0..RACERS {
            let repo = Arc::clone(&repo);
            let barrier = Arc::clone(&barrier);
            let mut candidate = task_with_reference(
                &format!("018fc6ec-2f3d-4f7e-8b7d-6f5c4b3a2e{index:02}"),
                BUNDLE_ID,
                &format!("order-{index}"),
            );
            let invoice_path = index % 2 == 1;
            if invoice_path {
                candidate.submitted_proof_bundle.reader_public_key =
                    Some(invoice_intent(&candidate).reader);
            }
            racers.push(tokio::spawn(async move {
                barrier.wait().await;
                let result = if invoice_path {
                    repo.insert_invoice_pending_task(candidate.clone(), invoice_intent(&candidate))
                        .await
                        .map(|_| ())
                } else {
                    repo.insert_verification_task(candidate.clone()).await
                };
                (candidate, result)
            }));
        }
        let mut winners = Vec::new();
        for racer in racers {
            let (candidate, result) = racer.await.unwrap();
            match result {
                Ok(()) => winners.push(candidate),
                Err(ApplicationError::VerificationTaskConflict) => {}
                other => panic!("unexpected concurrent insert result: {other:?}"),
            }
        }
        assert_eq!(winners.len(), 1);
        let stored = repo
            .get_verification_task_by_handle(
                &winners[0].creator,
                &winners[0].submitted_proof_bundle.bundle_id,
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.submitted_proof_bundle,
            winners[0].submitted_proof_bundle
        );
        assert_eq!(repo.records.read().await.len(), 1);
    }

    fn task_with_reference(
        task_id: &str,
        bundle_id: &str,
        reference: &str,
    ) -> VerificationTaskRecord {
        let mut record = task_with(
            task_id,
            "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy",
            bundle_id,
            VerificationTaskStatus::Pending,
        );
        record.submitted_proof_bundle.client_reference =
            Some(locks_core::ids::ClientReference::from_str(reference).unwrap());
        record
    }

    /// The update a buggy or hostile caller could pass: same task, rewritten identity.
    fn tampered(mut record: VerificationTaskRecord) -> VerificationTaskRecord {
        record.submitted_proof_bundle.client_reference =
            Some(locks_core::ids::ClientReference::from_str("order-rewritten").unwrap());
        record.submitted_proof_bundle.reader_public_key = Some(
            CreatorPubky::from_str("pubky7ir1ttte48bcp4zjychjyscicrwi1j34mtt91ptsafdbjmr8g9eo")
                .unwrap(),
        );
        record.submitted_proof_bundle.proofs[0].payload = json!({ "rewritten": true });
        record.submitted_at = datetime!(2026-06-01 00:00:00 UTC);
        record
    }

    fn task(status: VerificationTaskStatus) -> VerificationTaskRecord {
        task_with(
            TASK_ID,
            "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy",
            BUNDLE_ID,
            status,
        )
    }

    fn task_with(
        task_id: &str,
        creator: &str,
        bundle_id: &str,
        status: VerificationTaskStatus,
    ) -> VerificationTaskRecord {
        VerificationTaskRecord {
            task_id: TaskId::from_str(task_id).unwrap(),
            creator: CreatorPubky::from_str(creator).unwrap(),
            submitted_proof_bundle: SubmittedProofBundle {
                version: SUBMITTED_PROOF_BUNDLE_VERSION,
                bundle_id: BundleId::from_str(bundle_id).unwrap(),
                pubky_lock_resource: PubkyLockResource::from_str(&format!(
                    "{creator}/pub/app.locks/{LOCK_ID}.json"
                ))
                .unwrap(),
                reader_public_key: None,
                client_reference: None,
                proofs: vec![Proof {
                    criterion_id: "criterion-1".to_owned(),
                    verifier_type: VerifierType::DevStatic,
                    payload: json!({}),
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

    fn invoice_intent(task: &VerificationTaskRecord) -> InvoiceAdmissionIntentV1 {
        InvoiceAdmissionIntentV1 {
            version: INVOICE_ADMISSION_INTENT_VERSION,
            creator: task.creator.clone(),
            bundle_id: task.submitted_proof_bundle.bundle_id.clone(),
            lock_resource: task.submitted_proof_bundle.pubky_lock_resource.clone(),
            reader: CreatorPubky::from_str(
                "pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky",
            )
            .unwrap(),
            payment_in: 24,
        }
    }
}
