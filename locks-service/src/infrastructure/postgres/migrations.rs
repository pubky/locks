use sqlx::PgPool;
use sqlx::migrate::Migrator;

use super::PostgresError;

// Embed ordered migrations so production and isolated test schemas execute identical SQL.
static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// Runs managed Postgres migrations for Lock Server runtime-owned tables.
pub async fn run_migrations(pool: &PgPool) -> Result<(), PostgresError> {
    MIGRATOR.run(pool).await.map_err(PostgresError::from)
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;
    use std::collections::HashSet;

    use sqlx::Row;
    use sqlx::migrate::Migrator;
    use time::macros::datetime;

    use super::super::testing::TestDatabase;

    const EXACT_PUBLISHED_MIGRATION_SHA384: [&str; 26] = [
        "482b82635a50208e887c12d2c9a81828578eea71ad6005281552bae23d74d945095e257d89671bba929b09e95f55a8eb",
        "1bbe43ea9ca0331bac97135625a73c04e7b570631b9603b5a3211b92ea727d30d370f219654fab08b68b796caf99b976",
        "f18e63c7518ade25470087d8d39f91bc214ee8c7882ad4482f995650af82ecbfe0acbf6c5b2242ea6e2e2726a9b84556",
        "af27aceddf6791c09f9356e86e923bf013ad7feb245fecb8e2fb27164f586e1e524df6b1be538f0531403095b8905b0d",
        "b41af00f334586d8411f1c50ea3aa730ad575df125885e56fe0c5ba3b311cd951eb0f605736c314ce8b4c43d799ed33f",
        "663e400c355d04a460f1eb1e34ab42a5b71cc860bb2b9c510dc76d2dc10da20e2519f9bd61f262ed52f40a24d0fd1e03",
        "f6dbc58bcf78ac160574d58a3622e2dabf7db99b739db64ed8448ea0dfcb4b034db41a02e742b845cefdd7c2a7f132fa",
        "83ad8daa6e0245009d0efda398af9b677537e1255a0871ffb57c9eefb5d9b1c85ff213edcb8eb71917424b2ce04b7b99",
        "2cc5858784a43fd9a619b6e647bed251ea037fe553bc5d09af5697ca78d7887dafd1f7ab22217de42a89de4f032e02a8",
        "e4913fa86785be29dcf5b6e5c8d07f1230ff299105ba9cded23c5f3afbb7e3ae47ab632aacaa8618aced4a5f73423cd9",
        "53590b37260f2fcea860f151d99a052a03c23fde60a3c72bb9531fbc65cd8a80ff26c848924f7efbe7fd209e31d17172",
        "fdf7fb3e947bae3d3c0db5c6acf55fb2113483e3c780624b92435114935a3b007c29141b7b50ae041978b67d1846f55b",
        "efa0e2117395f7f496983201b72f10b026d78c74f2c1dffd8ea06f7b858f51a5b78198b8034101debc604a0d2cba1a30",
        "f144f734bf71a985d42d0f9b73fb52c2120a967f4aa5a814595cb3d361976e5f91ef70139c043d15b466350d1362cd91",
        "2e99b695e60afadf7535cb481c678a475469c29c625f85fc61a752be5f6d4c728c1821587b34dea7a7d0e0bec35e7422",
        "5481351f5865c9d634dea6d8f28a16a7b58c6b1979739d15d72f089177c1c20235fdc037abce4d351e5a0f6c235038ee",
        "84ac646f5f1b22edf1325cc5d36a93b3ed53cab514136e15c12d237013e4453423aabdf01689d69187b7e91c4f8eb21a",
        "eb4cec405a6d003cbc811328c5b29f1be4deaf078d5c236e0b42158633e5a8f001f9bb2e8370e139dfa738493c7f77a7",
        "c2abdd3fc95c35e24c76fa77830e761bd44be9a97ab4873f29746975dcc1893fb83556ac98ac26829f39cf599ee01bbc",
        "73aaae14d9a4b66d42e66b48729695539367a5d9ff2364c9adb8456414e4dfc092efdd55eacd670cdbd1a1880dbe8d2f",
        "2fa8062175b72c149d67a603cc864fa98b8d1e713e3f68b902062738c4f9a587afb601a563b70e31130d39a94515d56d",
        "bd6f355ca99d2166f9ecaa55b36f21218260ec82b59f5744b6b05809f4e3edc819795607030300bcb3c9024e696c6284",
        "3247642df5d61ee2dbaceaa74b5f0555fa723c1719fa335b6ae5815176f3d67a823ee3fe47c14ee0e5cd9d20b29cd7a6",
        "3392fd4107c555661da722e5389f13703b185c4c7272af41695da6346fc699d372ceffe3c834dbd3ff0c8507cf6626e1",
        "969587bd999941575899dac2fb322dee6bba266ee74d7b20c4b1053e58355eca4498913aedccb175d347f2b8e2293297",
        "3b4c9a739458b5da0391d8a6ebd159584f229d66f039dac52ff3ee2eae0fbc03d40d723fd6502c20d1e699c21c13602a",
    ];
    const EXACT_RC3_0031_SHA384: &str = "83eb133c159a5e577a0e5244e18f0b58c6f057c80db5502f0cf50a38c64e1308e210d1d35fc1a0a9b2e68b7347fed2e4";

    fn checksum_hex(checksum: &[u8]) -> String {
        checksum.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    fn exact_published_migrator() -> Migrator {
        let migrations = EXACT_PUBLISHED_MIGRATION_SHA384
            .iter()
            .enumerate()
            .map(|(index, expected_checksum)| {
                let version = i64::try_from(index + 1).unwrap();
                let migration = super::MIGRATOR
                    .iter()
                    .find(|migration| migration.version == version)
                    .unwrap_or_else(|| panic!("exact published migration {version:04} is missing"));
                assert_eq!(
                    checksum_hex(migration.checksum.as_ref()),
                    *expected_checksum,
                    "migration {:04} differs from the exact published artifact",
                    migration.version
                );
                migration.clone()
            })
            .collect();

        Migrator {
            migrations: Cow::Owned(migrations),
            ignore_missing: false,
            locking: false,
            no_tx: false,
        }
    }

    #[test]
    fn migration_versions_are_unique() {
        let mut versions = HashSet::new();
        for migration in super::MIGRATOR.iter() {
            assert!(
                versions.insert(migration.version),
                "duplicate migration version {}",
                migration.version
            );
        }
    }

    #[tokio::test]
    async fn run_migrations_creates_runtime_tables_and_is_idempotent() {
        let database = TestDatabase::create().await;

        super::run_migrations(database.pool())
            .await
            .expect("second migration run is idempotent");

        let mut connection = database
            .pool()
            .acquire()
            .await
            .expect("acquire migrated connection");
        assert_table_exists(&mut connection, "verification_tasks").await;
        assert_table_exists(&mut connection, "access_credentials").await;
        assert_table_exists(&mut connection, "creator_authorities").await;
        assert_table_exists(&mut connection, "pending_creator_connect_flows").await;
        assert_table_exists(&mut connection, "frontend_session_codes").await;
        assert_table_exists(&mut connection, "frontend_sessions").await;
        assert_table_exists(&mut connection, "reader_auth_challenges").await;
        assert_table_exists(&mut connection, "reader_sessions").await;
        assert_table_exists(&mut connection, "content_lock_ownership").await;
        assert_table_exists(&mut connection, "content_lock_deletion_jobs").await;
        assert_table_exists(&mut connection, "content_lock_force_deletion_receipts").await;
        assert_table_exists(&mut connection, "content_lock_publication_intents").await;
        assert_table_exists(&mut connection, "content_lock_deletion_task_snapshot").await;
        assert_table_exists(&mut connection, "content_lock_access_drain_credentials").await;
        assert_table_exists(&mut connection, "content_lock_access_drain_reads").await;
        assert_column_exists(&mut connection, "verification_tasks", "creator").await;
        assert_column_exists(&mut connection, "verification_tasks", "bundle_id").await;
        assert_column_exists(&mut connection, "verification_tasks", "next_attempt_at").await;
        assert_column_exists(&mut connection, "verification_tasks", "claim_token").await;
        assert_column_exists(&mut connection, "verification_tasks", "terminal_reason").await;
        assert_column_exists(
            &mut connection,
            "verification_tasks",
            "invoice_admission_phase",
        )
        .await;
        assert_column_exists(&mut connection, "verification_tasks", "invoice_created_at").await;
        assert_column_exists(&mut connection, "verification_tasks", "payment_deadline").await;
        assert_column_exists(
            &mut connection,
            "content_lock_deletion_jobs",
            "final_issuance_started_at",
        )
        .await;
        assert_column_exists(
            &mut connection,
            "verification_tasks",
            "invoice_admission_intent",
        )
        .await;
        assert_column_exists(
            &mut connection,
            "content_lock_deletion_jobs",
            "final_credential_issuance_deadline",
        )
        .await;
        assert_column_exists(
            &mut connection,
            "verification_tasks",
            "admission_deadline_at",
        )
        .await;
        assert_column_exists(
            &mut connection,
            "content_lock_deletion_jobs",
            "final_read_deadline",
        )
        .await;
        assert_column_exists(
            &mut connection,
            "verification_tasks",
            "entitlement_to_publish",
        )
        .await;
        assert_column_exists(&mut connection, "verification_tasks", "evaluator_mode").await;
        assert_column_exists(&mut connection, "verification_tasks", "evaluator_snapshot").await;
        assert_column_exists(&mut connection, "verification_tasks", "evaluator_revision").await;
        assert_column_exists(
            &mut connection,
            "content_lock_deletion_task_snapshot",
            "had_active_credential_at_cutoff",
        )
        .await;
        assert_column_exists(
            &mut connection,
            "content_lock_deletion_task_snapshot",
            "final_credential_eligible_at",
        )
        .await;
        assert_column_exists(&mut connection, "access_credentials", "deletion_job_id").await;
        assert_index_exists(
            &mut connection,
            "verification_tasks",
            "verification_tasks_due_pending_idx",
        )
        .await;
        assert_index_exists(
            &mut connection,
            "verification_tasks",
            "verification_tasks_due_graph_idx",
        )
        .await;
        assert_index_exists(
            &mut connection,
            "verification_tasks",
            "verification_tasks_due_payment_idx",
        )
        .await;
        assert_column_exists(&mut connection, "creator_authorities", "auth_kind").await;
        assert_column_exists(&mut connection, "creator_authorities", "granted_scopes").await;
        assert_column_exists(&mut connection, "creator_authorities", "secret").await;
        assert_column_exists(
            &mut connection,
            "pending_creator_connect_flows",
            "authorization_url",
        )
        .await;
        assert_column_exists(&mut connection, "frontend_session_codes", "code_hash").await;
        assert_column_exists(&mut connection, "frontend_sessions", "token_hash").await;
        assert_column_exists(&mut connection, "content_lock_ownership", "creator").await;
        assert_column_exists(&mut connection, "content_lock_ownership", "guarded_path").await;
        assert_column_exists(&mut connection, "content_lock_ownership", "lock_id").await;
        assert_column_exists(&mut connection, "content_lock_ownership", "status").await;
        assert_column_exists(
            &mut connection,
            "content_lock_deletion_jobs",
            "frozen_content_lock",
        )
        .await;
        assert_column_exists(&mut connection, "content_lock_deletion_jobs", "claim_token").await;
        assert_column_exists(
            &mut connection,
            "content_lock_deletion_jobs",
            "force_requested_at",
        )
        .await;
        assert_unique_constraint_exists(
            &mut connection,
            "verification_tasks",
            "verification_tasks_creator_bundle_unique",
        )
        .await;
        assert_unique_constraint_exists(
            &mut connection,
            "content_lock_ownership",
            "content_lock_ownership_creator_path_unique",
        )
        .await;
        assert_unique_constraint_exists(
            &mut connection,
            "content_lock_deletion_jobs",
            "content_lock_deletion_jobs_creator_lock_unique",
        )
        .await;
        drop(connection);

        database.cleanup().await;
    }

    #[tokio::test]
    async fn reset_only_upgrade_clears_runtime_state_once() {
        let database = TestDatabase::create_unmigrated().await;
        let baseline = Migrator {
            migrations: Cow::Owned(super::MIGRATOR.iter().take(9).cloned().collect()),
            ignore_missing: false,
            locking: false,
            no_tx: false,
        };
        baseline.run(database.pool()).await.unwrap();

        let task_id = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO verification_tasks (
                 task_id, status, submitted_proof_bundle, submitted_at, creator, bundle_id
             ) VALUES ($1, 'pending', '{}'::jsonb, NOW(), 'creator', 'bundle')",
        )
        .bind(task_id)
        .execute(database.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO access_credentials (
                 lookup_key, creator, bundle_id, expires_at
             ) VALUES ($1, 'creator', 'bundle', NOW() + INTERVAL '1 hour')",
        )
        .bind(b"prototype-credential".as_slice())
        .execute(database.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO creator_authorities (
                 creator, auth_kind, granted_scopes, secret
             ) VALUES ('creator', 'cookie', '[]'::jsonb, 'prototype-secret')",
        )
        .execute(database.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO pending_creator_connect_flows (
                 flow_id, return_to, state, authorization_url, requested_scopes,
                 created_at, expires_at
             ) VALUES (
                 'flow', 'https://example.test/return', 'state',
                 'pubkyauth://signin', '[]'::jsonb, NOW(), NOW() + INTERVAL '1 hour'
             )",
        )
        .execute(database.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO frontend_session_codes (
                 code_hash, creator, state, return_to, created_at, expires_at
             ) VALUES (
                 $1, 'creator', 'state', 'https://example.test/return',
                 NOW(), NOW() + INTERVAL '1 hour'
             )",
        )
        .bind(b"prototype-code".as_slice())
        .execute(database.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO frontend_sessions (token_hash, creator, created_at, expires_at)
             VALUES ($1, 'creator', NOW(), NOW() + INTERVAL '1 hour')",
        )
        .bind(b"prototype-session".as_slice())
        .execute(database.pool())
        .await
        .unwrap();

        super::run_migrations(database.pool()).await.unwrap();

        for table in [
            "verification_tasks",
            "access_credentials",
            "creator_authorities",
            "pending_creator_connect_flows",
            "frontend_session_codes",
            "frontend_sessions",
        ] {
            let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
                .fetch_one(database.pool())
                .await
                .unwrap();
            assert_eq!(count, 0, "prototype rows remain in {table}");
        }

        let applied_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(database.pool())
                .await
                .unwrap();
        assert_eq!(
            applied_versions,
            super::MIGRATOR
                .iter()
                .map(|migration| migration.version)
                .collect::<Vec<_>>()
        );

        sqlx::query(
            "INSERT INTO frontend_sessions (token_hash, creator, created_at, expires_at)
             VALUES ($1, 'post-upgrade-creator', NOW(), NOW() + INTERVAL '1 hour')",
        )
        .bind(b"post-upgrade-session".as_slice())
        .execute(database.pool())
        .await
        .unwrap();
        super::run_migrations(database.pool()).await.unwrap();
        let session_count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM frontend_sessions")
            .fetch_one(database.pool())
            .await
            .unwrap();
        assert_eq!(session_count, 1, "restart repeated the destructive reset");

        database.cleanup().await;
    }

    #[tokio::test]
    async fn verification_task_state_constraint_rejects_incomplete_terminal_and_publication_tuples()
    {
        let database = TestDatabase::create().await;

        for (status, extra_columns, extra_values) in [
            ("completed", "", ""),
            ("failed", ", started_at, completed_at", ", NOW(), NOW()"),
            ("expired", ", started_at, completed_at", ", NOW(), NOW()"),
            ("publishing_entitlement", ", started_at", ", NOW()"),
        ] {
            let result = sqlx::query(&format!(
                "INSERT INTO verification_tasks (
                    task_id, status, submitted_proof_bundle, submitted_at, creator, bundle_id
                    {extra_columns}
                 ) VALUES ($1, $2, '{{}}'::jsonb, NOW(), $3, $4 {extra_values})"
            ))
            .bind(uuid::Uuid::new_v4())
            .bind(status)
            .bind(format!("creator-{status}"))
            .bind(format!("bundle-{status}"))
            .execute(database.pool())
            .await;

            assert!(result.is_err(), "incomplete {status} tuple was accepted");
        }

        database.cleanup().await;
    }

    #[tokio::test]
    async fn only_tasks_that_ran_out_of_time_can_be_claimed_after_their_end() {
        let database = TestDatabase::create().await;

        for (status, reason, can_be_claimed) in [
            ("expired", "proposal_expired", true),
            ("expired", "payment_deadline_expired", true),
            ("expired", "graph_condition_not_observed_by_deadline", true),
            ("failed", "verification_unavailable_by_deadline", true),
            ("expired", "payment_request_rejected", false),
            ("expired", "payment_request_canceled", false),
            ("expired", "content_lock_deleted", false),
            ("failed", "invalid_verifier_response", false),
            ("failed", "verification_conflict", false),
        ] {
            let task_id = uuid::Uuid::new_v4();
            sqlx::query(
                "INSERT INTO verification_tasks (
                    task_id, status, submitted_proof_bundle, submitted_at, creator, bundle_id,
                    started_at, completed_at, terminal_reason
                 ) VALUES ($1, $2, '{}'::jsonb, NOW(), $3, 'bundle', NOW(), NOW(), $4)",
            )
            .bind(task_id)
            .bind(status)
            .bind(format!("creator-{reason}"))
            .bind(reason)
            .execute(database.pool())
            .await
            .unwrap();
            let claim = sqlx::query(
                "UPDATE verification_tasks
                 SET claimed_by = 'worker', claim_token = $2, claim_expires_at = NOW()
                 WHERE task_id = $1",
            )
            .bind(task_id)
            .bind(uuid::Uuid::new_v4())
            .execute(database.pool())
            .await;
            assert_eq!(claim.is_ok(), can_be_claimed, "{status} {reason}");
        }

        database.cleanup().await;
    }

    #[tokio::test]
    async fn invoice_admission_migration_marks_existing_accepted_tasks_ready() {
        let database = TestDatabase::create_unmigrated().await;
        let baseline = Migrator {
            migrations: Cow::Owned(super::MIGRATOR.iter().take(12).cloned().collect()),
            ignore_missing: false,
            locking: false,
            no_tx: false,
        };
        baseline.run(database.pool()).await.unwrap();
        let task_id = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO verification_tasks (
                task_id, status, submitted_proof_bundle, submitted_at, creator, bundle_id
             ) VALUES ($1, 'pending', '{}'::jsonb, clock_timestamp(), 'creator', 'bundle')",
        )
        .bind(task_id)
        .execute(database.pool())
        .await
        .unwrap();

        super::run_migrations(database.pool()).await.unwrap();

        let row: (
            String,
            Option<serde_json::Value>,
            Option<time::OffsetDateTime>,
        ) = sqlx::query_as(
            "SELECT invoice_admission_phase, invoice_admission_intent,
                        admission_deadline_at
                 FROM verification_tasks WHERE task_id = $1",
        )
        .bind(task_id)
        .fetch_one(database.pool())
        .await
        .unwrap();
        assert_eq!(row, ("ready".to_owned(), None, None));

        database.cleanup().await;
    }

    #[tokio::test]
    async fn migration_0024_rejects_every_preexisting_resumable_deletion_state() {
        for (state, failure_code) in [
            ("queued", None),
            ("running", None),
            ("failed", Some("retry_exhausted")),
        ] {
            let database = TestDatabase::create().await;
            sqlx::raw_sql(
                "DROP TABLE content_lock_access_drain_reads;
             DROP TABLE content_lock_access_drain_credentials;
             ALTER TABLE access_credentials DROP COLUMN deletion_job_id;
             ALTER TABLE content_lock_deletion_task_snapshot
                 DROP CONSTRAINT content_lock_deletion_task_snapshot_final_issuance_valid,
                 DROP CONSTRAINT content_lock_deletion_task_snapshot_final_eligibility_valid,
                 DROP COLUMN final_credential_issued_at,
                 DROP COLUMN final_credential_eligible_at,
                 DROP COLUMN had_active_credential_at_cutoff;
             ALTER TABLE content_lock_deletion_jobs
                 DROP CONSTRAINT content_lock_deletion_jobs_final_window_shape,
                 DROP COLUMN final_read_deadline,
                 DROP COLUMN final_credential_issuance_deadline,
                 DROP COLUMN final_issuance_started_at;",
            )
            .execute(database.pool())
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO content_lock_deletion_jobs
                 (job_id, creator, lock_id, frozen_content_lock, deletion_started_at,
                  state, phase, failure_code, claimed_by, claim_token, claim_expires_at)
             VALUES (
                 $1, 'creator', 'lock', '{}'::jsonb, NOW(),
                 $2, 'withdraw', $3,
                 CASE WHEN $2 = 'running' THEN 'worker' ELSE NULL END,
                 CASE WHEN $2 = 'running' THEN $4::uuid ELSE NULL END,
                 CASE WHEN $2 = 'running' THEN NOW() + INTERVAL '1 minute' ELSE NULL END
             )",
            )
            .bind(uuid::Uuid::new_v4())
            .bind(state)
            .bind(failure_code)
            .bind(uuid::Uuid::new_v4())
            .execute(database.pool())
            .await
            .unwrap();
            let migration = super::MIGRATOR
                .iter()
                .find(|migration| migration.version == 24)
                .expect("migration 0024 exists");

            let error = sqlx::raw_sql(migration.sql.as_ref())
                .execute(database.pool())
                .await
                .expect_err(
                    "0024 must fail closed instead of misclassifying a resumable deletion job",
                );
            assert!(
                error
                    .to_string()
                    .contains("drain or explicitly reset pre-0024 deletion jobs"),
                "unexpected migration error for {state}: {error}"
            );

            database.cleanup().await;
        }
    }

    #[tokio::test]
    async fn exact_pr18_migration_prefix_upgrades_through_current_without_collision() {
        let database = TestDatabase::create_unmigrated().await;
        let pr18 = Migrator {
            migrations: Cow::Owned(super::MIGRATOR.iter().take(20).cloned().collect()),
            ignore_missing: false,
            locking: false,
            no_tx: false,
        };

        pr18.run(database.pool()).await.unwrap();
        let pr18_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(database.pool())
                .await
                .unwrap();
        assert_eq!(pr18_versions, (1..=20).collect::<Vec<_>>());

        super::run_migrations(database.pool()).await.unwrap();
        let upgraded_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(database.pool())
                .await
                .unwrap();
        assert_eq!(upgraded_versions, (1..=35).collect::<Vec<_>>());

        database.cleanup().await;
    }

    #[tokio::test]
    async fn exact_published_migration_prefix_upgrades_through_current_without_collision() {
        assert_eq!(
            EXACT_PUBLISHED_MIGRATION_SHA384.len(),
            26,
            "published migration checksum fixture must cover 0001 through 0026"
        );
        let published = exact_published_migrator();
        let database = TestDatabase::create_unmigrated().await;
        published.run(database.pool()).await.unwrap();
        let before: Vec<(i64, Vec<u8>)> =
            sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations ORDER BY version")
                .fetch_all(database.pool())
                .await
                .unwrap();
        assert_eq!(
            before.iter().map(|row| row.0).collect::<Vec<_>>(),
            (1..=26).collect::<Vec<_>>()
        );
        assert_eq!(
            before
                .iter()
                .map(|row| checksum_hex(&row.1))
                .collect::<Vec<_>>(),
            EXACT_PUBLISHED_MIGRATION_SHA384,
            "seeded migration ledger must contain exact published checksums"
        );

        super::run_migrations(database.pool()).await.unwrap();
        let after: Vec<(i64, Vec<u8>)> =
            sqlx::query_as("SELECT version, checksum FROM _sqlx_migrations ORDER BY version")
                .fetch_all(database.pool())
                .await
                .unwrap();
        assert_eq!(
            after.iter().map(|row| row.0).collect::<Vec<_>>(),
            (1..=35).collect::<Vec<_>>()
        );
        assert_eq!(
            &after[..26],
            before.as_slice(),
            "published migration checksums changed"
        );
        database.cleanup().await;
    }

    #[tokio::test]
    async fn populated_0031_upgrade_classifies_safe_provider_v2_and_refuses_post_drain_state() {
        for (phase, should_succeed) in [
            ("withdraw", true),
            ("start_payment_drain", true),
            ("drain_payments", false),
            ("drain_existing_credentials", false),
        ] {
            let database = TestDatabase::create_unmigrated().await;
            let through_0031 = Migrator {
                migrations: Cow::Owned(super::MIGRATOR.iter().take(31).cloned().collect()),
                ignore_missing: false,
                locking: false,
                no_tx: false,
            };
            through_0031.run(database.pool()).await.unwrap();
            let job_id = uuid::Uuid::new_v4();
            let task_id = uuid::Uuid::new_v4();
            sqlx::query(
                "INSERT INTO content_lock_deletion_jobs
                     (job_id, creator, lock_id, frozen_content_lock, deletion_started_at,
                      state, phase)
                 VALUES ($1, 'upgrade-creator', 'upgrade-lock', '{}'::jsonb,
                         clock_timestamp(), 'queued', $2)",
            )
            .bind(job_id)
            .bind(phase)
            .execute(database.pool())
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO verification_tasks
                     (task_id, creator, bundle_id, status, submitted_proof_bundle,
                      submitted_at, started_at, completed_at, entitlement_to_publish,
                      invoice_admission_phase, evaluator_mode, evaluator_snapshot,
                      evaluator_revision, deletion_job_id)
                 VALUES ($1, 'upgrade-creator', 'upgrade-bundle', 'completed',
                         '{\"proofs\":[]}'::jsonb, clock_timestamp(), clock_timestamp(),
                         clock_timestamp(), '{}'::jsonb, 'ready', 'payment',
                         '{\"schema_version\":1}'::jsonb, 7, $2)",
            )
            .bind(task_id)
            .bind(job_id)
            .execute(database.pool())
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO content_lock_deletion_task_snapshot
                     (deletion_job_id, verification_task_id, creator, bundle_id,
                      pubky_lock_resource, status_at_cutoff, paykit_admission_required,
                      resolved_status, resolved_at, final_credential_eligible_at)
                 VALUES ($1, $2, 'upgrade-creator', 'upgrade-bundle',
                         'upgrade-creator/pub/app.locks/upgrade-lock.json', 'completed', TRUE,
                         'completed', clock_timestamp(), clock_timestamp())",
            )
            .bind(job_id)
            .bind(task_id)
            .execute(database.pool())
            .await
            .unwrap();

            let result = super::run_migrations(database.pool()).await;
            if should_succeed {
                result.unwrap();
                let row: (
                    String,
                    String,
                    Option<String>,
                    Option<time::OffsetDateTime>,
                    Option<time::OffsetDateTime>,
                ) = sqlx::query_as(
                    "SELECT obligation_kind, provider_reconciliation_state,
                            resolved_status, resolved_at, final_credential_eligible_at
                     FROM content_lock_deletion_task_snapshot
                     WHERE deletion_job_id = $1",
                )
                .bind(job_id)
                .fetch_one(database.pool())
                .await
                .unwrap();
                assert_eq!(row.0, "provider_v2");
                assert_eq!(row.1, "pending");
                assert_eq!((row.2, row.3, row.4), (None, None, None));
            } else {
                let error = result.expect_err("post-drain provider-v2 upgrade must refuse closed");
                assert!(
                    error.to_string().contains(
                        "active provider-v2 deletion that may have crossed payment drain"
                    ),
                    "unexpected 0032 refusal: {error}"
                );
            }
            database.cleanup().await;
        }
    }

    #[tokio::test]
    async fn populated_0031_upgrade_preserves_completed_graceful_provider_v2_evidence() {
        let migration_0031 = super::MIGRATOR
            .iter()
            .find(|migration| migration.version == 31)
            .expect("migration 0031 exists");
        assert_eq!(
            checksum_hex(migration_0031.checksum.as_ref()),
            EXACT_RC3_0031_SHA384,
            "0031 fixture must use the exact v0.1.1-rc3 migration"
        );
        let database = TestDatabase::create_unmigrated().await;
        let through_0031 = Migrator {
            migrations: Cow::Owned(super::MIGRATOR.iter().take(31).cloned().collect()),
            ignore_missing: false,
            locking: false,
            no_tx: false,
        };
        through_0031.run(database.pool()).await.unwrap();
        let job_id = uuid::Uuid::new_v4();
        let task_id = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO content_lock_deletion_jobs
                 (job_id, creator, lock_id, frozen_content_lock, deletion_started_at,
                  state, phase)
             VALUES ($1, 'upgrade-creator', 'upgrade-lock', '{}'::jsonb,
                     clock_timestamp(), 'completed', 'purge_operational_state')",
        )
        .bind(job_id)
        .execute(database.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO verification_tasks
                 (task_id, creator, bundle_id, status, submitted_proof_bundle,
                  submitted_at, started_at, completed_at, entitlement_to_publish,
                  invoice_admission_phase, evaluator_mode, evaluator_snapshot,
                  evaluator_revision, deletion_job_id)
             VALUES ($1, 'upgrade-creator', 'upgrade-bundle', 'completed',
                     '{\"proofs\":[]}'::jsonb, clock_timestamp(), clock_timestamp(),
                     clock_timestamp(), '{}'::jsonb, 'ready', 'payment',
                     '{\"schema_version\":1,\"root\":\"satisfied\"}'::jsonb, 7, $2)",
        )
        .bind(task_id)
        .bind(job_id)
        .execute(database.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO content_lock_deletion_task_snapshot
                 (deletion_job_id, verification_task_id, creator, bundle_id,
                  pubky_lock_resource, status_at_cutoff, paykit_admission_required,
                  resolved_status, resolved_at, final_credential_eligible_at)
             VALUES ($1, $2, 'upgrade-creator', 'upgrade-bundle',
                     'upgrade-creator/pub/app.locks/upgrade-lock.json', 'completed', TRUE,
                     'completed', '2026-11-01 12:00:00+00', '2026-11-01 12:05:00+00')",
        )
        .bind(job_id)
        .bind(task_id)
        .execute(database.pool())
        .await
        .unwrap();

        sqlx::query(
            "UPDATE content_lock_deletion_task_snapshot
             SET resolved_status = NULL
             WHERE deletion_job_id = $1",
        )
        .bind(job_id)
        .execute(database.pool())
        .await
        .unwrap();
        let unresolved_error = super::run_migrations(database.pool())
            .await
            .expect_err("completed rc3 deletion without terminal resolution must fail closed");
        assert!(
            unresolved_error
                .to_string()
                .contains("completed provider-v2 deletion without a persisted rc3 fence"),
            "unexpected unresolved completed-deletion error: {unresolved_error}"
        );
        sqlx::query(
            "UPDATE content_lock_deletion_task_snapshot
             SET resolved_status = 'completed'
             WHERE deletion_job_id = $1",
        )
        .bind(job_id)
        .execute(database.pool())
        .await
        .unwrap();

        super::run_migrations(database.pool())
            .await
            .expect("completed ordinary rc3 deletion must upgrade without operator repair");

        type MigratedProviderV2Row = (
            String,
            String,
            i64,
            serde_json::Value,
            Option<String>,
            Option<time::OffsetDateTime>,
            Option<time::OffsetDateTime>,
            Option<time::OffsetDateTime>,
            Option<String>,
            Option<serde_json::Value>,
        );
        let row: MigratedProviderV2Row = sqlx::query_as(
            "SELECT obligation_kind, provider_reconciliation_state,
                    evaluator_revision_at_cutoff, evaluator_snapshot_at_cutoff,
                    resolved_status, resolved_at, final_credential_eligible_at,
                    provider_reconciled_at, provider_create_replay_result,
                    provider_status_snapshot
             FROM content_lock_deletion_task_snapshot
             WHERE deletion_job_id = $1",
        )
        .bind(job_id)
        .fetch_one(database.pool())
        .await
        .unwrap();
        assert_eq!(row.0, "provider_v2");
        assert_eq!(row.1, "terminal");
        assert_eq!(row.2, 7);
        assert_eq!(
            row.3,
            serde_json::json!({"schema_version": 1, "root": "satisfied"})
        );
        assert_eq!(row.4.as_deref(), Some("completed"));
        assert_eq!(row.5, Some(datetime!(2026-11-01 12:00:00 UTC)));
        assert_eq!(row.6, Some(datetime!(2026-11-01 12:05:00 UTC)));
        assert_eq!(row.7, row.5);
        assert_eq!(row.8, None);
        assert_eq!(row.9, None);

        let applied_versions: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(database.pool())
                .await
                .unwrap();
        assert_eq!(applied_versions, (1..=35).collect::<Vec<_>>());

        let mut connection = database.pool().acquire().await.unwrap();
        sqlx::query(
            "CREATE TEMP TABLE migrated_legacy_snapshot AS
             SELECT * FROM content_lock_deletion_task_snapshot
             WHERE deletion_job_id = $1",
        )
        .bind(job_id)
        .execute(&mut *connection)
        .await
        .unwrap();
        sqlx::query(
            "DELETE FROM content_lock_deletion_task_snapshot
             WHERE deletion_job_id = $1",
        )
        .bind(job_id)
        .execute(&mut *connection)
        .await
        .unwrap();
        let synthesized = sqlx::query(
            "INSERT INTO content_lock_deletion_task_snapshot
             SELECT * FROM migrated_legacy_snapshot",
        )
        .execute(&mut *connection)
        .await;
        let synthesis_error = synthesized
            .expect_err("post-0032 rows must not synthesize the rc3 terminal-evidence exemption")
            .to_string();
        assert!(
            synthesis_error.contains("content_lock_snapshot_provider_terminal_evidence_post_0032"),
            "unexpected synthesized legacy-shape error: {synthesis_error}"
        );
        database.cleanup().await;
    }

    #[tokio::test]
    async fn populated_exact_0032_to_0033_preserves_evaluator_bytes_and_folded_auth_lifecycles() {
        let database = TestDatabase::create_unmigrated().await;
        let through_0032 = Migrator {
            migrations: Cow::Owned(super::MIGRATOR.iter().take(32).cloned().collect()),
            ignore_missing: false,
            locking: false,
            no_tx: false,
        };
        through_0032.run(database.pool()).await.unwrap();

        let graph_task = uuid::Uuid::new_v4();
        let payment_task = uuid::Uuid::new_v4();
        for (task_id, mode, bundle, snapshot) in [
            (
                graph_task,
                "graph",
                "upgrade-graph-bundle",
                serde_json::json!({"schema_version":1,"root":"pending","graph":{"z":1,"a":2}}),
            ),
            (
                payment_task,
                "payment",
                "upgrade-payment-bundle",
                serde_json::json!({"schema_version":1,"root":"pending","payment":{"z":1,"a":2}}),
            ),
        ] {
            sqlx::query(
                "INSERT INTO verification_tasks
                     (task_id, creator, bundle_id, status, submitted_proof_bundle,
                      submitted_at, evaluator_mode, evaluator_snapshot, evaluator_revision)
                 VALUES ($1, $2, $3, 'pending', '{}'::jsonb, clock_timestamp(), $4, $5, 7)",
            )
            .bind(task_id)
            .bind(format!("upgrade-{mode}-creator"))
            .bind(bundle)
            .bind(mode)
            .bind(snapshot)
            .execute(database.pool())
            .await
            .unwrap();
        }
        let evaluator_before: Vec<(uuid::Uuid, Vec<u8>, String, i64)> = sqlx::query_as(
            "SELECT task_id, convert_to(evaluator_snapshot::text, 'UTF8'), evaluator_mode,
                    evaluator_revision
             FROM verification_tasks ORDER BY task_id",
        )
        .fetch_all(database.pool())
        .await
        .unwrap();

        let created = datetime!(2026-11-01 12:00:00 UTC);
        let expires = created + time::Duration::minutes(10);
        let purge = created + time::Duration::hours(24);
        for (index, status) in ["pending", "accepted", "expired", "restart_required"]
            .into_iter()
            .enumerate()
        {
            let terminal = (status != "pending").then_some(created);
            let purge_after = (status != "pending").then_some(purge);
            let task_id = (status == "accepted").then_some(graph_task);
            let secret = (status == "pending").then_some("encrypted-v1-fixture");
            sqlx::query(
                "INSERT INTO folded_auth_attempts
                     (creator, bundle_id, generation, state_hash, status,
                      submitted_proof_bundle, pubky_lock_resource, lock_hash,
                      verification_window_seconds, graph_policy, encrypted_flow_secret,
                      created_at, expires_at, terminal_at, purge_after, task_id)
                 VALUES ($1, $2, 1, $3, $4, '{}'::jsonb, $5, $6, 300,
                         '{}'::jsonb, $7, $8, $9, $10, $11, $12)",
            )
            .bind(format!("folded-{index}-creator"))
            .bind(format!("folded-{index}-bundle"))
            .bind(vec![u8::try_from(index + 1).unwrap(); 32])
            .bind(status)
            .bind(format!("folded-{index}-creator/pub/app.locks/lock.json"))
            .bind(vec![u8::try_from(index + 10).unwrap(); 32])
            .bind(secret)
            .bind(created)
            .bind(expires)
            .bind(terminal)
            .bind(purge_after)
            .bind(task_id)
            .execute(database.pool())
            .await
            .unwrap();
        }
        type FoldedBefore = (String, String, Vec<u8>, Option<String>, Option<uuid::Uuid>);
        let folded_before: Vec<FoldedBefore> = sqlx::query_as(
            "SELECT bundle_id, status, state_hash, encrypted_flow_secret, task_id
                 FROM folded_auth_attempts ORDER BY bundle_id",
        )
        .fetch_all(database.pool())
        .await
        .unwrap();

        super::run_migrations(database.pool()).await.unwrap();

        let evaluator_after: Vec<(uuid::Uuid, Vec<u8>, String, i64)> = sqlx::query_as(
            "SELECT task_id, convert_to(evaluator_snapshot::text, 'UTF8'), evaluator_mode,
                    evaluator_revision
             FROM verification_tasks ORDER BY task_id",
        )
        .fetch_all(database.pool())
        .await
        .unwrap();
        assert_eq!(evaluator_after, evaluator_before);
        type FoldedAfter = (
            String,
            String,
            Vec<u8>,
            Option<String>,
            Option<uuid::Uuid>,
            String,
            Option<serde_json::Value>,
        );
        let folded_after: Vec<FoldedAfter> = sqlx::query_as(
            "SELECT bundle_id, status, state_hash, encrypted_flow_secret, task_id,
                    evaluator_mode, payment_policy
             FROM folded_auth_attempts ORDER BY bundle_id",
        )
        .fetch_all(database.pool())
        .await
        .unwrap();
        assert_eq!(folded_after.len(), folded_before.len());
        for (after, before) in folded_after.into_iter().zip(folded_before) {
            assert_eq!((after.0, after.1, after.2, after.3, after.4), before);
            assert_eq!(after.5, "graph");
            assert_eq!(after.6, None);
        }
        database.cleanup().await;
    }

    #[tokio::test]
    async fn exact_0030_prefix_backfills_graph_mode_without_changing_graph_snapshots() {
        let database = TestDatabase::create_unmigrated().await;
        let through_0030 = Migrator {
            migrations: Cow::Owned(super::MIGRATOR.iter().take(30).cloned().collect()),
            ignore_missing: false,
            locking: false,
            no_tx: false,
        };
        through_0030.run(database.pool()).await.unwrap();

        let applied_before: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(database.pool())
                .await
                .unwrap();
        assert_eq!(applied_before, (1..=30).collect::<Vec<_>>());

        let pending_task_id = uuid::Uuid::new_v4();
        let terminal_task_id = uuid::Uuid::new_v4();
        sqlx::query(
            "INSERT INTO verification_tasks (
                task_id, status, submitted_proof_bundle, submitted_at, creator, bundle_id,
                evaluator_snapshot, evaluator_revision
             ) VALUES ($1, 'pending', '{}'::jsonb, clock_timestamp(), $2, $3, $4, 7)",
        )
        .bind(pending_task_id)
        .bind("graph-backfill-pending-creator")
        .bind("graph-backfill-pending-bundle")
        .bind(serde_json::json!({
            "version": 1,
            "root": {"kind": "all", "children": [{"kind": "paid"}]},
            "observations": []
        }))
        .execute(database.pool())
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO verification_tasks (
                task_id, status, submitted_proof_bundle, submitted_at, started_at,
                completed_at, creator, bundle_id, terminal_reason, evaluator_snapshot,
                evaluator_revision
             ) VALUES (
                $1, 'expired', '{}'::jsonb, clock_timestamp(), clock_timestamp(),
                clock_timestamp(), $2, $3, 'graph_condition_not_observed_by_deadline', $4, 11
             )",
        )
        .bind(terminal_task_id)
        .bind("graph-backfill-terminal-creator")
        .bind("graph-backfill-terminal-bundle")
        .bind(serde_json::json!({
            "version": 1,
            "root": {"kind": "any", "children": [{"kind": "paid"}]},
            "observations": [{"kind": "payment", "observed": false}]
        }))
        .execute(database.pool())
        .await
        .unwrap();

        let pending_before: (Vec<u8>, String, Option<String>, i64) = sqlx::query_as(
            "SELECT convert_to(evaluator_snapshot::text, 'UTF8'), status, terminal_reason,
                    evaluator_revision
             FROM verification_tasks WHERE task_id = $1",
        )
        .bind(pending_task_id)
        .fetch_one(database.pool())
        .await
        .unwrap();
        let terminal_before: (Vec<u8>, String, Option<String>, i64) = sqlx::query_as(
            "SELECT convert_to(evaluator_snapshot::text, 'UTF8'), status, terminal_reason,
                    evaluator_revision
             FROM verification_tasks WHERE task_id = $1",
        )
        .bind(terminal_task_id)
        .fetch_one(database.pool())
        .await
        .unwrap();

        super::run_migrations(database.pool()).await.unwrap();

        let applied_after: Vec<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
                .fetch_all(database.pool())
                .await
                .unwrap();
        assert_eq!(applied_after, (1..=35).collect::<Vec<_>>());

        let pending_after: (Vec<u8>, String, Option<String>, i64, String) = sqlx::query_as(
            "SELECT convert_to(evaluator_snapshot::text, 'UTF8'), status, terminal_reason,
                    evaluator_revision, evaluator_mode
             FROM verification_tasks WHERE task_id = $1",
        )
        .bind(pending_task_id)
        .fetch_one(database.pool())
        .await
        .unwrap();
        let terminal_after: (Vec<u8>, String, Option<String>, i64, String) = sqlx::query_as(
            "SELECT convert_to(evaluator_snapshot::text, 'UTF8'), status, terminal_reason,
                    evaluator_revision, evaluator_mode
             FROM verification_tasks WHERE task_id = $1",
        )
        .bind(terminal_task_id)
        .fetch_one(database.pool())
        .await
        .unwrap();

        assert_eq!(
            (
                pending_after.0,
                pending_after.1,
                pending_after.2,
                pending_after.3
            ),
            pending_before,
            "0031 changed pending graph snapshot bytes or lifecycle state"
        );
        assert_eq!(pending_after.4, "graph");
        assert_eq!(
            (
                terminal_after.0,
                terminal_after.1,
                terminal_after.2,
                terminal_after.3
            ),
            terminal_before,
            "0031 changed terminal graph snapshot bytes or lifecycle state"
        );
        assert_eq!(terminal_after.4, "graph");

        database.cleanup().await;
    }

    #[tokio::test]
    async fn upgrade_changes_deletion_job_task_reference_to_set_null() {
        let database = TestDatabase::create_unmigrated().await;
        let prior_schema = Migrator {
            migrations: Cow::Owned(super::MIGRATOR.iter().take(22).cloned().collect()),
            ignore_missing: false,
            locking: false,
            no_tx: false,
        };
        prior_schema.run(database.pool()).await.unwrap();

        let before: String = sqlx::query_scalar(
            "SELECT confdeltype::text
             FROM pg_constraint
             WHERE conrelid = 'verification_tasks'::regclass
               AND conname = 'verification_tasks_deletion_job_id_fkey'",
        )
        .fetch_one(database.pool())
        .await
        .unwrap();
        assert_eq!(before, "a", "prior schema must retain NO ACTION semantics");

        super::run_migrations(database.pool()).await.unwrap();

        let after: String = sqlx::query_scalar(
            "SELECT confdeltype::text
             FROM pg_constraint
             WHERE conrelid = 'verification_tasks'::regclass
               AND conname = 'verification_tasks_deletion_job_id_fkey'",
        )
        .fetch_one(database.pool())
        .await
        .unwrap();
        assert_eq!(after, "n", "upgrade must install ON DELETE SET NULL");

        database.cleanup().await;
    }

    async fn assert_table_exists(
        connection: &mut sqlx::pool::PoolConnection<sqlx::Postgres>,
        table_name: &str,
    ) {
        let exists = sqlx::query(
            "SELECT EXISTS (
                SELECT 1
                FROM information_schema.tables
                WHERE table_schema = current_schema()
                  AND table_name = $1
            )",
        )
        .bind(table_name)
        .fetch_one(connection.as_mut())
        .await
        .expect("query table existence")
        .try_get::<bool, _>(0)
        .expect("table existence is bool");

        assert!(exists, "expected table {table_name} to exist");
    }

    async fn assert_column_exists(
        connection: &mut sqlx::pool::PoolConnection<sqlx::Postgres>,
        table_name: &str,
        column_name: &str,
    ) {
        let exists = sqlx::query(
            "SELECT EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = current_schema()
                  AND table_name = $1
                  AND column_name = $2
            )",
        )
        .bind(table_name)
        .bind(column_name)
        .fetch_one(connection.as_mut())
        .await
        .expect("query column existence")
        .try_get::<bool, _>(0)
        .expect("column existence is bool");

        assert!(
            exists,
            "expected column {table_name}.{column_name} to exist"
        );
    }

    async fn assert_unique_constraint_exists(
        connection: &mut sqlx::pool::PoolConnection<sqlx::Postgres>,
        table_name: &str,
        constraint_name: &str,
    ) {
        let exists = sqlx::query(
            "SELECT EXISTS (
                SELECT 1
                FROM information_schema.table_constraints
                WHERE table_schema = current_schema()
                  AND table_name = $1
                  AND constraint_name = $2
                  AND constraint_type = 'UNIQUE'
            )",
        )
        .bind(table_name)
        .bind(constraint_name)
        .fetch_one(connection.as_mut())
        .await
        .expect("query unique constraint existence")
        .try_get::<bool, _>(0)
        .expect("constraint existence is bool");

        assert!(
            exists,
            "expected unique constraint {constraint_name} on {table_name} to exist"
        );
    }

    async fn assert_index_exists(
        connection: &mut sqlx::pool::PoolConnection<sqlx::Postgres>,
        table_name: &str,
        index_name: &str,
    ) {
        let exists = sqlx::query(
            "SELECT EXISTS (
                SELECT 1
                FROM pg_indexes
                WHERE schemaname = current_schema()
                  AND tablename = $1
                  AND indexname = $2
            )",
        )
        .bind(table_name)
        .bind(index_name)
        .fetch_one(connection.as_mut())
        .await
        .expect("query index existence")
        .try_get::<bool, _>(0)
        .expect("index existence is bool");

        assert!(
            exists,
            "expected index {index_name} on {table_name} to exist"
        );
    }
}
