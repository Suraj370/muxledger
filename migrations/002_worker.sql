-- 002_worker.sql: what the worker needs to render and mux a job.
--
-- MUXING: every chunk is DONE and a worker is concatenating them. The mux step
-- is leased like a chunk (mux_owner / mux_lease_expires_at / mux_attempts), so
-- if the muxing worker dies, another one picks the job up. A MUXING job with
-- no owner is waiting to be claimed.

BEGIN;

ALTER TABLE export_jobs DROP CONSTRAINT export_jobs_status_valid;
ALTER TABLE export_jobs ADD CONSTRAINT export_jobs_status_valid
    CHECK (status IN ('PENDING', 'RUNNING', 'MUXING', 'COMPLETED', 'FAILED', 'CANCELLED'));

ALTER TABLE export_jobs
    ADD COLUMN input_path           text    NOT NULL DEFAULT '',
    ADD COLUMN output_path          text    NOT NULL DEFAULT '',
    ADD COLUMN mux_owner            text,
    ADD COLUMN mux_lease_expires_at timestamptz,
    ADD COLUMN mux_attempts         integer NOT NULL DEFAULT 0,
    ADD COLUMN last_error           text,
    ADD CONSTRAINT export_jobs_mux_attempts_nonneg CHECK (mux_attempts >= 0),
    ADD CONSTRAINT export_jobs_mux_lease_pair CHECK ((mux_owner IS NULL) = (mux_lease_expires_at IS NULL)),
    ADD CONSTRAINT export_jobs_mux_lease_only_muxing CHECK (mux_owner IS NULL OR status = 'MUXING');

-- Exact frame count of the chunk's span, so a render can stop on the boundary.
ALTER TABLE export_chunks
    ADD COLUMN frames integer NOT NULL DEFAULT 0,
    ADD CONSTRAINT export_chunks_frames_nonneg CHECK (frames >= 0);

CREATE INDEX idx_jobs_muxable ON export_jobs (updated_at) WHERE status = 'MUXING';

COMMIT;
