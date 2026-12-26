//! SQL for looking again at purchases that ran out of time.

use crate::application::models::{FIRST_PAYMENT_RECHECK_DELAY, PAYMENT_RECHECK_PERIOD};

/// SQL condition for a task that only time ended and whose next payment check is due.
///
/// `deadline` is the SQL expression of its payment deadline. The time of the statement is used
/// because an index can only be searched for a value that stays the same.
pub(super) fn payment_recheck_is_due(deadline: &str) -> String {
    format!(
        "(status IN ('expired', 'failed')
          AND terminal_reason IN (
              'proposal_expired', 'payment_deadline_expired',
              'graph_condition_not_observed_by_deadline', 'verification_unavailable_by_deadline'
          )
          AND {deadline} > statement_timestamp() - interval '{period} seconds'
          AND COALESCE(next_attempt_at, completed_at + interval '{first_delay} seconds')
              <= statement_timestamp()
          AND (claim_expires_at IS NULL OR claim_expires_at <= statement_timestamp()))",
        period = PAYMENT_RECHECK_PERIOD.whole_seconds(),
        first_delay = FIRST_PAYMENT_RECHECK_DELAY.whole_seconds(),
    )
}

/// SQL condition for a task whose Lock was neither deleted by force nor taken by a deletion.
pub(super) const LOCK_IS_NOT_DELETED: &str = "NOT EXISTS (
        SELECT 1 FROM content_lock_force_deletion_receipts receipt
        WHERE receipt.creator = verification_tasks.creator
          AND verification_tasks.submitted_proof_bundle->>'pubky_lock_resource' =
              receipt.creator || '/pub/app.locks/' || receipt.lock_id || '.json'
    )
    AND NOT EXISTS (
        SELECT 1 FROM content_lock_deletion_task_snapshot snapshot
        WHERE snapshot.verification_task_id = verification_tasks.task_id
    )";

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, str::FromStr};

    use locks_core::{
        ids::{BundleId, CreatorPubky, GuardedResourceHash, PubkyLockResource, TaskId},
        lock_policy::{
            AccessPolicy, CONTENT_LOCK_VERSION, ContentLock, GraphParticipantV2, GraphPolicyV2,
            GraphPredicateV2, GuardedResource, LockLogic, LockServerConfig, PaymentPolicyV2,
            VerifierType,
        },
        verification::{
            EntitlementLifetime, Proof, SUBMITTED_PROOF_BUNDLE_V2_VERSION,
            SUBMITTED_PROOF_BUNDLE_VERSION, SatisfiedByV2, SubmittedProofBundle,
            SubmittedProofBundleV2, VERIFIED_PROOF_BUNDLE_VERSION, VerificationResult,
            VerifiedProofBundle,
        },
    };
    use sqlx::PgPool;
    use time::{Duration, OffsetDateTime, macros::datetime};
    use uuid::Uuid;

    use crate::{
        application::{
            mixed_v2_reducer::recheck_mixed_snapshot,
            models::{
                BitcoinOutpointV2, ClaimedPaymentTask, ContentLockDeletionJob,
                INVOICE_ADMISSION_INTENT_VERSION, InvoiceAdmissionIntentV1, MixedRootState,
                MixedTaskRecord, MixedTaskSnapshot, MixedTaskSnapshotV1, PAYMENT_RECHECK_PERIOD,
                PaymentAssetV2, PaymentProviderStatus, PaymentRequestStateV2, PaymentRootState,
                PaymentSampleStatusV2, PaymentSampleV2, PaymentStateV2, PaymentTaskRecord,
                PaymentTaskSnapshot, PrepareForceDeletionResult, VerificationTaskRecord,
                VerificationTaskStatus, VerificationTerminalReason,
            },
            payment_v2_reducer::recheck_payment_snapshot,
            ports::{
                AdmitPaymentTask, ContentLockDeletionRepository, EntitlementRepository,
                InvoiceAdmissionRepository, MixedTaskClaimer, MixedTaskRepository,
                PaymentTaskClaimer, PaymentTaskRepository, VerificationTaskClaimer,
                VerificationTaskRepository,
            },
        },
        infrastructure::{
            memory::entitlements::InMemoryEntitlementRepository,
            postgres::{
                PostgresContentLockDeletionRepository, PostgresMixedTaskRepository,
                PostgresPaymentTaskRepository, PostgresVerificationTaskClaimer,
                PostgresVerificationTaskRepository, testing::TestDatabase,
            },
        },
    };

    const CREATOR: &str = "pubkytkrq8zmwb8a3m9k15csu3q17qmfgqnp9dskbrg9uq1rydpyxp7qy";
    const READER: &str = "pubkyorhzqdiexwmi6iidktucgud63ufa5nwtsuzdxe176a8izd6jsqky";
    const WINDOW_SECONDS: u64 = 300;
    const WINDOW: Duration = Duration::minutes(5);
    const CLAIM_TIME: Duration = Duration::minutes(5);

    const PROPOSAL_EXPIRED: PaymentRootState =
        PaymentRootState::Expired(VerificationTerminalReason::ProposalExpired);
    const UNAVAILABLE: PaymentRootState =
        PaymentRootState::Failed(VerificationTerminalReason::VerificationUnavailableByDeadline);

    fn creator() -> CreatorPubky {
        CreatorPubky::from_str(CREATOR).unwrap()
    }

    fn reader() -> CreatorPubky {
        CreatorPubky::from_str(READER).unwrap()
    }

    fn content_lock() -> ContentLock {
        ContentLock {
            version: CONTENT_LOCK_VERSION,
            creator: creator(),
            primary_resource: Some(
                GuardedResource::new(
                    "/priv/app.locks/content/post.json".to_owned(),
                    GuardedResourceHash::from_bytes([7; 32]),
                    "application/json".to_owned(),
                    42,
                )
                .unwrap(),
            ),
            secondary_resources: BTreeMap::new(),
            criteria: vec![],
            lock_logic: LockLogic::All { criteria: vec![] },
            access_policy: AccessPolicy {
                requested_credential_ttl_seconds: 900,
            },
            lock_server: LockServerConfig { override_: None },
            created_at: datetime!(2026-08-12 04:00:00 UTC),
        }
    }

    fn lock_resource() -> PubkyLockResource {
        let lock_id = content_lock().lock_id().unwrap();
        PubkyLockResource::from_str(&format!("{CREATOR}/pub/app.locks/{lock_id}.json")).unwrap()
    }

    fn new_task_id() -> TaskId {
        TaskId::from_str(&Uuid::new_v4().to_string()).unwrap()
    }

    fn payment_policy() -> PaymentPolicyV2 {
        PaymentPolicyV2 {
            recipient_pubky: creator(),
            amount: "50000".to_owned(),
            asset: "BTC".to_owned(),
            minimum_confirmations: 1,
        }
    }

    async fn database_now(pool: &PgPool) -> OffsetDateTime {
        sqlx::query_scalar("SELECT clock_timestamp()")
            .fetch_one(pool)
            .await
            .unwrap()
    }

    async fn stored_status(pool: &PgPool, task_id: &TaskId) -> (String, Option<String>) {
        sqlx::query_as("SELECT status, terminal_reason FROM verification_tasks WHERE task_id = $1")
            .bind(task_id.as_uuid())
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// Stands for a worker that stopped: its claim runs out without a result.
    async fn expire_claim(pool: &PgPool, task_id: &TaskId) {
        sqlx::query(
            "UPDATE verification_tasks SET claim_expires_at = clock_timestamp() WHERE task_id = $1",
        )
        .bind(task_id.as_uuid())
        .execute(pool)
        .await
        .unwrap();
    }

    /// The provider's answer that shows a payment made at the deadline.
    fn paid_at_the_deadline(
        bundle_id: &BundleId,
        accepted_at: OffsetDateTime,
        deadline: OffsetDateTime,
    ) -> PaymentProviderStatus {
        let sample = PaymentSampleV2 {
            observed_at: deadline,
            status: PaymentSampleStatusV2::Confirmed,
            outpoint: Some(BitcoinOutpointV2 {
                txid: "ab".repeat(32),
                vout: 0,
            }),
            confirmations: 1,
            amount_matched: true,
        };
        PaymentProviderStatus {
            creator: creator(),
            bundle_id: bundle_id.clone(),
            request_state: PaymentRequestStateV2::Accepted,
            payment_state: PaymentStateV2::Confirmed,
            invoice_created_at: accepted_at + Duration::seconds(1),
            proposal_expires_at: accepted_at + Duration::seconds(60),
            deadline,
            asset: PaymentAssetV2::Btc,
            minimum_confirmations: 1,
            current_sample: Some(sample.clone()),
            first_threshold_satisfied: Some(sample),
            bitcoin: None,
            usdt_arbitrum: None,
        }
    }

    async fn admit_payment(repository: &PostgresPaymentTaskRepository, number: u8) -> TaskId {
        let lock_hash = content_lock().lock_hash().unwrap();
        repository
            .admit_payment_task(AdmitPaymentTask {
                task_id: new_task_id(),
                submitted_proof_bundle: SubmittedProofBundleV2 {
                    version: SUBMITTED_PROOF_BUNDLE_V2_VERSION,
                    bundle_id: BundleId::from_bytes([number; 16]),
                    pubky_lock_resource: lock_resource(),
                    reader_pubky: Some(reader()),
                },
                lock_hash: *lock_hash.as_bytes(),
                payment: payment_policy(),
                verification_window_seconds: WINDOW_SECONDS,
            })
            .await
            .unwrap()
            .task_id
    }

    /// Adds a payment purchase that ended with `root` at its deadline, `deadline_ago` ago.
    async fn ended_payment(
        pool: &PgPool,
        number: u8,
        root: PaymentRootState,
        deadline_ago: Duration,
    ) -> PaymentTaskRecord {
        let repository = PostgresPaymentTaskRepository::new(pool.clone());
        admit_payment(&repository, number).await;
        let bundle_id = BundleId::from_bytes([number; 16]);
        let mut task = repository
            .get_payment_task_by_handle(&creator(), &bundle_id)
            .await
            .unwrap()
            .unwrap();
        let deadline = database_now(pool).await - deadline_ago;
        let state = task.snapshot.as_v1_mut();
        state.accepted_at = deadline - WINDOW;
        state.deadline_at = deadline;
        state.root = root;
        let status = match root {
            PaymentRootState::Expired(_) => "expired",
            _ => "failed",
        };
        store_ended_task(
            pool,
            &task.task_id,
            state.accepted_at,
            task.snapshot.to_json().unwrap(),
            status,
            root.terminal_reason().unwrap(),
            deadline,
        )
        .await;
        repository
            .get_payment_task_by_handle(&creator(), &bundle_id)
            .await
            .unwrap()
            .unwrap()
    }

    async fn store_ended_task(
        pool: &PgPool,
        task_id: &TaskId,
        accepted_at: OffsetDateTime,
        snapshot: serde_json::Value,
        status: &str,
        reason: VerificationTerminalReason,
        ended_at: OffsetDateTime,
    ) {
        sqlx::query(
            "UPDATE verification_tasks
             SET submitted_at = $2, evaluator_snapshot = $3, status = $4, terminal_reason = $5,
                 started_at = $2, completed_at = $6
             WHERE task_id = $1",
        )
        .bind(task_id.as_uuid())
        .bind(accepted_at)
        .bind(snapshot)
        .bind(status)
        .bind(reason.as_str())
        .bind(ended_at)
        .execute(pool)
        .await
        .unwrap();
    }

    async fn claim_payment(
        repository: &PostgresPaymentTaskRepository,
        worker: &str,
    ) -> Option<ClaimedPaymentTask> {
        let now = OffsetDateTime::now_utc();
        repository
            .claim_next_payment_task(worker, now, now + CLAIM_TIME)
            .await
            .unwrap()
    }

    fn paid(task: &PaymentTaskRecord) -> PaymentTaskSnapshot {
        let ended = task.snapshot.as_v1();
        let status = paid_at_the_deadline(&ended.bundle_id, ended.accepted_at, ended.deadline_at);
        let now = OffsetDateTime::now_utc();
        PaymentTaskSnapshot::V1(
            recheck_payment_snapshot(ended, status, now)
                .unwrap()
                .unwrap(),
        )
    }

    async fn persist_paid(
        repository: &PostgresPaymentTaskRepository,
        worker: &str,
        claim: &ClaimedPaymentTask,
    ) -> Option<PaymentTaskRecord> {
        repository
            .persist_claimed_payment_snapshot(
                &claim.task.task_id,
                worker,
                &claim.claim_token,
                OffsetDateTime::now_utc(),
                claim.task.evaluator_revision,
                paid(&claim.task),
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn one_worker_checks_an_ended_purchase_and_it_keeps_its_status() {
        for (root, status) in [
            (PROPOSAL_EXPIRED, VerificationTaskStatus::Expired),
            (UNAVAILABLE, VerificationTaskStatus::Failed),
        ] {
            let database = TestDatabase::create().await;
            let repository = PostgresPaymentTaskRepository::new(database.pool().clone());
            let ended = ended_payment(database.pool(), 1, root, Duration::minutes(5)).await;

            let (first, second) = tokio::join!(
                claim_payment(&repository, "worker-a"),
                claim_payment(&repository, "worker-b"),
            );
            let (worker, claim) = match (first, second) {
                (Some(claim), None) => ("worker-a", claim),
                (None, Some(claim)) => ("worker-b", claim),
                other => panic!("exactly one worker must get the purchase: {other:?}"),
            };
            assert_eq!(claim.task, ended);
            let snapshot = ended.snapshot.as_v1();
            let visible = repository
                .get_payment_task_by_handle(&creator(), &snapshot.bundle_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(visible, ended);

            let now = OffsetDateTime::now_utc();
            let scheduled = repository
                .schedule_payment_task_retry(
                    &ended.task_id,
                    worker,
                    &claim.claim_token,
                    now,
                    claim.task.evaluator_revision,
                    ended.snapshot.clone(),
                    now + Duration::minutes(1),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(scheduled.status, status);
            assert_eq!(scheduled.completed_at, ended.completed_at);
            assert_eq!(scheduled.snapshot, ended.snapshot);
            assert_eq!(claim_payment(&repository, "worker-a").await, None);

            database.cleanup().await;
        }
    }

    #[tokio::test]
    async fn same_answer_completes_an_ended_purchase_once_after_a_restart() {
        let database = TestDatabase::create().await;
        let repository = PostgresPaymentTaskRepository::new(database.pool().clone());
        let ended = ended_payment(database.pool(), 1, PROPOSAL_EXPIRED, Duration::minutes(5)).await;

        let stopped = claim_payment(&repository, "worker").await.unwrap();
        expire_claim(database.pool(), &ended.task_id).await;
        let restarted = claim_payment(&repository, "worker").await.unwrap();

        assert_eq!(persist_paid(&repository, "worker", &stopped).await, None);
        let publishing = persist_paid(&repository, "worker", &restarted)
            .await
            .unwrap();
        assert_eq!(
            publishing.status,
            VerificationTaskStatus::PublishingEntitlement
        );
        assert_eq!(publishing.completed_at, None);
        assert_eq!(
            publishing
                .entitlement_to_publish
                .as_ref()
                .unwrap()
                .satisfied_by,
            [SatisfiedByV2::Payment]
        );
        assert_eq!(persist_paid(&repository, "worker", &restarted).await, None);

        // The worker stops once more, after it has written the entitlement.
        let entitlements = InMemoryEntitlementRepository::new();
        let entitlement = publishing.entitlement_to_publish.unwrap();
        entitlements
            .insert_verified_proof_bundle_v2(entitlement.clone())
            .await
            .unwrap();
        expire_claim(database.pool(), &ended.task_id).await;
        let last = claim_payment(&repository, "worker").await.unwrap();
        assert_eq!(
            last.task.status,
            VerificationTaskStatus::PublishingEntitlement
        );
        entitlements
            .insert_verified_proof_bundle_v2(last.task.entitlement_to_publish.unwrap())
            .await
            .unwrap();
        let completed = repository
            .complete_claimed_payment_publication(
                &ended.task_id,
                "worker",
                &last.claim_token,
                OffsetDateTime::now_utc(),
                last.task.evaluator_revision,
                last.task.entitlement_publication_token.unwrap(),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(completed.status, VerificationTaskStatus::Completed);
        assert_eq!(
            entitlements
                .get_verified_proof_bundle_v2(&entitlement.creator, &entitlement.bundle_id)
                .await
                .unwrap(),
            Some(entitlement)
        );
        assert_eq!(claim_payment(&repository, "worker").await, None);

        database.cleanup().await;
    }

    #[tokio::test]
    async fn final_and_old_purchases_are_not_checked_again() {
        let database = TestDatabase::create().await;
        let repository = PostgresPaymentTaskRepository::new(database.pool().clone());
        let minute = Duration::minutes(1);
        for (number, root) in (1..).zip([
            PaymentRootState::Expired(VerificationTerminalReason::PaymentRequestRejected),
            PaymentRootState::Expired(VerificationTerminalReason::PaymentRequestCanceled),
            PaymentRootState::Expired(VerificationTerminalReason::ContentLockDeleted),
            PaymentRootState::Failed(VerificationTerminalReason::InvalidVerifierResponse),
            PaymentRootState::Failed(VerificationTerminalReason::VerificationConflict),
        ]) {
            ended_payment(database.pool(), number, root, minute * 5).await;
        }
        ended_payment(
            database.pool(),
            10,
            PROPOSAL_EXPIRED,
            PAYMENT_RECHECK_PERIOD + minute,
        )
        .await;
        assert_eq!(claim_payment(&repository, "worker").await, None);

        let last_chance = ended_payment(
            database.pool(),
            11,
            PROPOSAL_EXPIRED,
            PAYMENT_RECHECK_PERIOD - minute,
        )
        .await;
        let claim = claim_payment(&repository, "worker").await.unwrap();
        assert_eq!(claim.task.task_id, last_chance.task_id);

        database.cleanup().await;
    }

    #[tokio::test]
    async fn open_purchase_is_served_before_an_ended_one() {
        let database = TestDatabase::create().await;
        let repository = PostgresPaymentTaskRepository::new(database.pool().clone());
        let ended = ended_payment(database.pool(), 1, PROPOSAL_EXPIRED, Duration::minutes(5)).await;
        let open = admit_payment(&repository, 2).await;

        let first = claim_payment(&repository, "worker").await.unwrap();
        assert_eq!(first.task.task_id, open);
        let second = claim_payment(&repository, "worker").await.unwrap();
        assert_eq!(second.task.task_id, ended.task_id);

        database.cleanup().await;
    }

    #[tokio::test]
    async fn deletion_is_accepted_while_an_ended_purchase_is_checked_and_stops_the_check() {
        for force in [false, true] {
            let database = TestDatabase::create().await;
            let repository = PostgresPaymentTaskRepository::new(database.pool().clone());
            let deletions = PostgresContentLockDeletionRepository::new(database.pool().clone());
            let ended =
                ended_payment(database.pool(), 1, PROPOSAL_EXPIRED, Duration::minutes(5)).await;
            let claim = claim_payment(&repository, "worker").await.unwrap();

            let lock = content_lock();
            let lock_id = lock.lock_id().unwrap();
            let expected_reason = if force {
                assert!(matches!(
                    deletions
                        .prepare_force_deletion(&lock.creator, &lock_id)
                        .await
                        .unwrap(),
                    PrepareForceDeletionResult::Synchronous(None)
                ));
                "content_lock_deleted"
            } else {
                let started_at = database_now(database.pool()).await;
                let job = ContentLockDeletionJob::new(Uuid::new_v4(), lock, started_at).unwrap();
                deletions.insert_job(job).await.unwrap();
                "proposal_expired"
            };

            assert_eq!(persist_paid(&repository, "worker", &claim).await, None);
            assert_eq!(claim_payment(&repository, "worker").await, None);
            assert_eq!(
                stored_status(database.pool(), &ended.task_id).await,
                ("expired".to_owned(), Some(expected_reason.to_owned()))
            );

            database.cleanup().await;
        }
    }

    #[tokio::test]
    async fn ended_mixed_purchase_completes_by_its_payment() {
        let database = TestDatabase::create().await;
        let pool = database.pool();
        let repository = PostgresMixedTaskRepository::new(pool.clone());
        let deadline = database_now(pool).await - Duration::minutes(5);
        let accepted_at = deadline - WINDOW;
        let bundle_id = BundleId::from_bytes([1; 16]);
        let snapshot = MixedTaskSnapshotV1::new(
            SubmittedProofBundleV2 {
                version: SUBMITTED_PROOF_BUNDLE_V2_VERSION,
                bundle_id: bundle_id.clone(),
                pubky_lock_resource: lock_resource(),
                reader_pubky: None,
            },
            *content_lock().lock_hash().unwrap().as_bytes(),
            reader(),
            GraphPolicyV2 {
                operator: None,
                predicates: vec![GraphPredicateV2::Follows {
                    follower: GraphParticipantV2::Reader,
                    followed: GraphParticipantV2::Creator,
                }],
            },
            payment_policy(),
            accepted_at,
            WINDOW_SECONDS,
        )
        .unwrap();
        let task = MixedTaskRecord {
            task_id: new_task_id(),
            snapshot: MixedTaskSnapshot::V1(snapshot.clone()),
            evaluator_revision: 0,
            status: VerificationTaskStatus::Pending,
            terminal_reason: None,
            entitlement_to_publish: None,
            entitlement_publication_token: None,
            completed_at: None,
        };
        repository.insert_mixed_task(task.clone()).await.unwrap();
        let reason = VerificationTerminalReason::GraphConditionNotObservedByDeadline;
        let mut ended = snapshot;
        ended.root = MixedRootState::Expired(reason);
        store_ended_task(
            pool,
            &task.task_id,
            accepted_at,
            MixedTaskSnapshot::V1(ended.clone()).to_json().unwrap(),
            "expired",
            reason,
            deadline,
        )
        .await;

        let now = OffsetDateTime::now_utc();
        let claim = repository
            .claim_next_mixed_task("worker", now, now + CLAIM_TIME)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.task.status, VerificationTaskStatus::Expired);
        let status = paid_at_the_deadline(&bundle_id, accepted_at, deadline);
        let paid = recheck_mixed_snapshot(&ended, status, now)
            .unwrap()
            .unwrap();
        let publishing = repository
            .persist_claimed_mixed_snapshot(
                &task.task_id,
                "worker",
                &claim.claim_token,
                now,
                claim.task.evaluator_revision,
                MixedTaskSnapshot::V1(paid),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            publishing.status,
            VerificationTaskStatus::PublishingEntitlement
        );
        assert_eq!(
            publishing.entitlement_to_publish.unwrap().satisfied_by,
            [SatisfiedByV2::Payment]
        );

        database.cleanup().await;
    }

    /// Adds a v1 purchase that ended with `reason` at its deadline, `deadline_ago` ago.
    async fn ended_v1_purchase(
        pool: &PgPool,
        number: u8,
        reason: VerificationTerminalReason,
        deadline_ago: Duration,
    ) -> VerificationTaskRecord {
        ended_v1_purchase_with_window(pool, number, reason, deadline_ago, 24).await
    }

    async fn ended_v1_purchase_with_window(
        pool: &PgPool,
        number: u8,
        reason: VerificationTerminalReason,
        deadline_ago: Duration,
        payment_in: u32,
    ) -> VerificationTaskRecord {
        let repository = PostgresVerificationTaskRepository::new(pool.clone());
        let deadline = database_now(pool).await - deadline_ago;
        let submitted_at = deadline - Duration::hours(payment_in.into());
        let task = VerificationTaskRecord {
            task_id: new_task_id(),
            creator: creator(),
            submitted_proof_bundle: SubmittedProofBundle {
                version: SUBMITTED_PROOF_BUNDLE_VERSION,
                bundle_id: BundleId::from_bytes([number; 16]),
                pubky_lock_resource: lock_resource(),
                reader_public_key: Some(reader()),
                client_reference: None,
                proofs: vec![Proof {
                    criterion_id: "payment".to_owned(),
                    verifier_type: VerifierType::PaykitPayment,
                    payload: serde_json::json!({}),
                }],
            },
            status: VerificationTaskStatus::Pending,
            submitted_at,
            started_at: None,
            completed_at: None,
            failure_message: None,
            terminal_reason: None,
            entitlement_to_publish: None,
        };
        let intent = InvoiceAdmissionIntentV1 {
            version: INVOICE_ADMISSION_INTENT_VERSION,
            creator: creator(),
            bundle_id: task.submitted_proof_bundle.bundle_id.clone(),
            lock_resource: lock_resource(),
            reader: reader(),
            payment_in: payment_in.into(),
        };
        repository
            .insert_invoice_pending_task(task.clone(), intent)
            .await
            .unwrap();
        let now = OffsetDateTime::now_utc();
        let admission = repository
            .claim_next_invoice_admission("invoice-worker", now, Duration::minutes(1))
            .await
            .unwrap()
            .unwrap();
        repository
            .mark_invoice_admission_ready(
                &task.task_id,
                "invoice-worker",
                &admission.claim_token,
                now,
                submitted_at,
                deadline,
            )
            .await
            .unwrap()
            .unwrap();
        sqlx::query(
            "UPDATE verification_tasks
             SET status = 'expired', terminal_reason = $2, started_at = $3, completed_at = $4
             WHERE task_id = $1",
        )
        .bind(task.task_id.as_uuid())
        .bind(reason.as_str())
        .bind(submitted_at)
        .bind(deadline)
        .execute(pool)
        .await
        .unwrap();
        repository
            .get_verification_task(&task.task_id)
            .await
            .unwrap()
            .unwrap()
    }

    fn publishing(task: &VerificationTaskRecord) -> VerificationTaskRecord {
        task.begin_entitlement_publication(VerifiedProofBundle {
            version: VERIFIED_PROOF_BUNDLE_VERSION,
            bundle_id: task.submitted_proof_bundle.bundle_id.clone(),
            pubky_lock_resource: task.submitted_proof_bundle.pubky_lock_resource.clone(),
            verification_result: VerificationResult { criteria: vec![] },
            entitlement_lifetime: EntitlementLifetime::Unbounded,
        })
        .unwrap()
    }

    #[tokio::test]
    async fn ended_v1_purchase_keeps_its_status_until_it_completes_once() {
        let database = TestDatabase::create().await;
        let pool = database.pool();
        let claimer = PostgresVerificationTaskClaimer::new(pool.clone());
        let reason = VerificationTerminalReason::PaymentDeadlineExpired;
        let ended = ended_v1_purchase(pool, 1, reason, Duration::minutes(5)).await;
        let now = OffsetDateTime::now_utc();

        let (first, second) = tokio::join!(
            claimer.claim_next_verification_task("worker", now, now + CLAIM_TIME),
            claimer.claim_next_verification_task("worker", now, now + CLAIM_TIME),
        );
        let mut claims = [first.unwrap(), second.unwrap()].into_iter().flatten();
        let claim = claims.next().unwrap();
        assert!(claims.next().is_none());
        assert_eq!(claim.task, ended);

        let unpaid = claimer
            .schedule_verification_task_retry(
                &ended.task_id,
                "worker",
                &claim.claim_token,
                now,
                now - Duration::seconds(1),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unpaid, ended);

        let stopped = claimer
            .claim_next_verification_task("worker", now, now + CLAIM_TIME)
            .await
            .unwrap()
            .unwrap();
        expire_claim(pool, &ended.task_id).await;
        let restarted = claimer
            .claim_next_verification_task("worker", now, now + CLAIM_TIME)
            .await
            .unwrap()
            .unwrap();
        for (claim_token, expected) in [
            (stopped.claim_token, None),
            (restarted.claim_token, Some(publishing(&ended))),
            (restarted.claim_token, None),
        ] {
            assert_eq!(
                claimer
                    .persist_claimed_verification_task_transition(
                        publishing(&ended),
                        "worker",
                        &claim_token,
                        now,
                    )
                    .await
                    .unwrap(),
                expected
            );
        }
        let completed = publishing(&ended)
            .complete_entitlement_publication(database_now(pool).await)
            .unwrap();
        assert!(
            claimer
                .persist_claimed_verification_task_transition(
                    completed,
                    "worker",
                    &restarted.claim_token,
                    now,
                )
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            claimer
                .claim_next_verification_task("worker", now, now + CLAIM_TIME)
                .await
                .unwrap(),
            None
        );

        database.cleanup().await;
    }

    #[tokio::test]
    async fn final_and_old_v1_purchases_are_not_checked_again() {
        let database = TestDatabase::create().await;
        let pool = database.pool();
        let claimer = PostgresVerificationTaskClaimer::new(pool.clone());
        let minute = Duration::minutes(1);
        for (number, reason, deadline_ago) in [
            (
                1,
                VerificationTerminalReason::PaymentRequestRejected,
                minute * 5,
            ),
            (
                2,
                VerificationTerminalReason::PaymentRequestCanceled,
                minute * 5,
            ),
            (
                3,
                VerificationTerminalReason::ProposalExpired,
                PAYMENT_RECHECK_PERIOD + minute,
            ),
        ] {
            ended_v1_purchase(pool, number, reason, deadline_ago).await;
        }
        let now = OffsetDateTime::now_utc();
        assert_eq!(
            claimer
                .claim_next_verification_task("worker", now, now + CLAIM_TIME)
                .await
                .unwrap(),
            None
        );

        database.cleanup().await;
    }

    #[tokio::test]
    async fn v1_purchase_that_ended_long_before_its_deadline_is_still_checked() {
        let database = TestDatabase::create().await;
        let pool = database.pool();
        let claimer = PostgresVerificationTaskClaimer::new(pool.clone());
        let reason = VerificationTerminalReason::ProposalExpired;
        // The reader had 61 days to pay. The proposal expired after one day, 40 days ago.
        let ended =
            ended_v1_purchase_with_window(pool, 1, reason, Duration::days(-20), 61 * 24).await;
        sqlx::query(
            "UPDATE verification_tasks SET completed_at = submitted_at + interval '1 day'
             WHERE task_id = $1",
        )
        .bind(ended.task_id.as_uuid())
        .execute(pool)
        .await
        .unwrap();
        let now = OffsetDateTime::now_utc();
        let claim = claimer
            .claim_next_verification_task("worker", now, now + CLAIM_TIME)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.task.task_id, ended.task_id);

        database.cleanup().await;
    }

    #[tokio::test]
    async fn ended_v1_purchase_of_a_deleted_lock_stays_ended() {
        for force in [false, true] {
            let database = TestDatabase::create().await;
            let pool = database.pool();
            let claimer = PostgresVerificationTaskClaimer::new(pool.clone());
            let deletions = PostgresContentLockDeletionRepository::new(pool.clone());
            let reason = VerificationTerminalReason::ProposalExpired;
            let ended = ended_v1_purchase(pool, 1, reason, Duration::minutes(5)).await;
            let now = OffsetDateTime::now_utc();
            let claim = claimer
                .claim_next_verification_task("worker", now, now + CLAIM_TIME)
                .await
                .unwrap()
                .unwrap();

            let lock = content_lock();
            if force {
                deletions
                    .prepare_force_deletion(&lock.creator, &lock.lock_id().unwrap())
                    .await
                    .unwrap();
            } else {
                let started_at = database_now(pool).await;
                let job = ContentLockDeletionJob::new(Uuid::new_v4(), lock, started_at).unwrap();
                deletions.insert_job(job).await.unwrap();
            }

            assert_eq!(
                claimer
                    .persist_claimed_verification_task_transition(
                        publishing(&ended),
                        "worker",
                        &claim.claim_token,
                        now,
                    )
                    .await
                    .unwrap(),
                None
            );
            if force {
                expire_claim(pool, &ended.task_id).await;
            }
            assert_eq!(
                claimer
                    .claim_next_verification_task("worker", now, now + CLAIM_TIME)
                    .await
                    .unwrap(),
                None
            );
            assert_eq!(stored_status(pool, &ended.task_id).await.0, "expired");

            database.cleanup().await;
        }
    }
}
