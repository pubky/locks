-- A purchase that ran out of time is checked for a payment that was made by its deadline. Meanwhile
-- it keeps its status, so a worker can now hold a claim on an ended task.
ALTER TABLE verification_tasks
    DROP CONSTRAINT verification_tasks_state_check;

ALTER TABLE verification_tasks
    ADD CONSTRAINT verification_tasks_state_check CHECK (
        CASE status
            WHEN 'pending' THEN
                started_at IS NULL
                AND completed_at IS NULL
                AND failure_message IS NULL
                AND terminal_reason IS NULL
                AND entitlement_to_publish IS NULL
                AND (
                    (claimed_by IS NULL AND claim_token IS NULL AND claim_expires_at IS NULL)
                    OR
                    (invoice_admission_phase = 'invoice_pending'
                     AND claimed_by IS NOT NULL
                     AND claim_token IS NOT NULL
                     AND claim_expires_at IS NOT NULL)
                )
            WHEN 'in_progress' THEN
                started_at IS NOT NULL
                AND completed_at IS NULL
                AND failure_message IS NULL
                AND terminal_reason IS NULL
                AND entitlement_to_publish IS NULL
                AND (
                    (claimed_by IS NULL AND claim_token IS NULL AND claim_expires_at IS NULL)
                    OR
                    (claimed_by IS NOT NULL AND claim_token IS NOT NULL AND claim_expires_at IS NOT NULL)
                )
            WHEN 'publishing_entitlement' THEN
                started_at IS NOT NULL
                AND completed_at IS NULL
                AND failure_message IS NULL
                AND terminal_reason IS NULL
                AND entitlement_to_publish IS NOT NULL
                AND (
                    (claimed_by IS NULL AND claim_token IS NULL AND claim_expires_at IS NULL)
                    OR
                    (claimed_by IS NOT NULL AND claim_token IS NOT NULL AND claim_expires_at IS NOT NULL)
                )
            WHEN 'completed' THEN
                started_at IS NOT NULL
                AND completed_at IS NOT NULL
                AND failure_message IS NULL
                AND terminal_reason IS NULL
                AND entitlement_to_publish IS NOT NULL
                AND claimed_by IS NULL
                AND claim_token IS NULL
                AND claim_expires_at IS NULL
            WHEN 'failed' THEN
                started_at IS NOT NULL
                AND completed_at IS NOT NULL
                AND (
                    (
                        NULLIF(BTRIM(failure_message), '') IS NOT NULL
                        AND terminal_reason IS NULL
                    )
                    OR
                    (
                        failure_message IS NULL
                        AND COALESCE(
                            terminal_reason IN (
                                'verification_unavailable_by_deadline',
                                'invalid_verifier_response',
                                'verification_conflict'
                            ),
                            FALSE
                        )
                    )
                )
                AND entitlement_to_publish IS NULL
                AND (
                    (claimed_by IS NULL AND claim_token IS NULL AND claim_expires_at IS NULL)
                    OR
                    (COALESCE(terminal_reason = 'verification_unavailable_by_deadline', FALSE)
                     AND claimed_by IS NOT NULL
                     AND claim_token IS NOT NULL
                     AND claim_expires_at IS NOT NULL)
                )
            WHEN 'expired' THEN
                started_at IS NOT NULL
                AND completed_at IS NOT NULL
                AND failure_message IS NULL
                AND terminal_reason IS NOT NULL
                AND terminal_reason IN (
                    'payment_request_rejected',
                    'payment_request_canceled',
                    'proposal_expired',
                    'payment_deadline_expired',
                    'content_lock_deleted',
                    'graph_condition_not_observed_by_deadline'
                )
                AND entitlement_to_publish IS NULL
                AND (
                    (claimed_by IS NULL AND claim_token IS NULL AND claim_expires_at IS NULL)
                    OR
                    (terminal_reason IN (
                        'proposal_expired',
                        'payment_deadline_expired',
                        'graph_condition_not_observed_by_deadline'
                    )
                     AND claimed_by IS NOT NULL
                     AND claim_token IS NOT NULL
                     AND claim_expires_at IS NOT NULL)
                )
            ELSE FALSE
        END
    );

CREATE INDEX verification_tasks_payment_recheck_idx
    ON verification_tasks (payment_deadline)
    WHERE status IN ('expired', 'failed')
      AND terminal_reason IN (
          'proposal_expired', 'payment_deadline_expired',
          'graph_condition_not_observed_by_deadline', 'verification_unavailable_by_deadline'
      )
      AND evaluator_mode IS NULL;

CREATE INDEX verification_tasks_evaluator_payment_recheck_idx
    ON verification_tasks (evaluator_mode, completed_at)
    WHERE status IN ('expired', 'failed')
      AND terminal_reason IN (
          'proposal_expired', 'payment_deadline_expired',
          'graph_condition_not_observed_by_deadline', 'verification_unavailable_by_deadline'
      )
      AND evaluator_mode IS NOT NULL;
