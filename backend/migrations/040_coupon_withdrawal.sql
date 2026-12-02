ALTER TABLE adhesive_samples
    ADD COLUMN withdrawn_at timestamptz,
    ADD COLUMN withdrawn_by bigint REFERENCES users(id),
    ADD COLUMN withdrawal_note text,
    ADD CONSTRAINT adhesive_sample_withdrawal_complete CHECK (
        (withdrawn_at IS NULL AND withdrawn_by IS NULL AND withdrawal_note IS NULL)
        OR (withdrawn_at IS NOT NULL AND withdrawn_by IS NOT NULL AND withdrawal_note IS NOT NULL)
    );

ALTER TABLE repair_matches
    ADD COLUMN invalidated_at timestamptz,
    ADD COLUMN invalidated_by bigint REFERENCES users(id),
    ADD COLUMN invalidation_reason text,
    ADD COLUMN superseded_by bigint REFERENCES repair_matches(job_id),
    ADD CONSTRAINT repair_match_invalidation_complete CHECK (
        (invalidated_at IS NULL AND invalidated_by IS NULL AND invalidation_reason IS NULL)
        OR (invalidated_at IS NOT NULL AND invalidated_by IS NOT NULL AND invalidation_reason IS NOT NULL)
    );

CREATE TABLE match_samples (
    job_id bigint NOT NULL REFERENCES repair_matches(job_id) ON DELETE CASCADE,
    sample_code text NOT NULL REFERENCES adhesive_samples(code),
    PRIMARY KEY (job_id, sample_code)
);
CREATE INDEX match_samples_code ON match_samples(sample_code, job_id);

CREATE INDEX adhesive_active_samples ON adhesive_samples(medium, panel, code)
    WHERE withdrawn_at IS NULL;

CREATE INDEX repair_matches_open ON repair_matches(socket, job_id DESC)
    WHERE invalidated_at IS NULL AND superseded_by IS NULL;

CREATE INDEX bead_locks_pending_match ON bead_locks(matching_job_id)
    WHERE status = 'locked';
