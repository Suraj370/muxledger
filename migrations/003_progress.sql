-- 003_progress.sql: live render progress and compute time, for the API.
--
-- frames_rendered: frames the current attempt has rendered so far. The
-- worker's lease heartbeat sets it, a claim resets it to 0, and completion
-- sets it to the chunk's frame count.
--
-- compute_ms / leased_at: render time spent on the chunk. leased_at is when
-- the current attempt claimed it (NULL when no attempt is in flight). When an
-- attempt ends (complete, fail, or a reclaim of its expired lease) its time
-- is banked into compute_ms and leased_at is cleared or reset. A dead
-- worker's attempt is banked up to its last heartbeat (updated_at).
-- Live compute for a LEASED chunk is compute_ms + (updated_at - leased_at).

BEGIN;

ALTER TABLE export_chunks
    ADD COLUMN frames_rendered integer     NOT NULL DEFAULT 0,
    ADD COLUMN compute_ms      bigint      NOT NULL DEFAULT 0,
    ADD COLUMN leased_at       timestamptz,
    ADD CONSTRAINT export_chunks_frames_rendered_nonneg CHECK (frames_rendered >= 0),
    ADD CONSTRAINT export_chunks_compute_ms_nonneg      CHECK (compute_ms >= 0);

COMMIT;
