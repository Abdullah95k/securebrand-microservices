-- +goose Up
-- D-098 item e (the owner, 21 Dec): after an erasure's second pass, the
-- scheduler cleans the raw files written before it (rawsink.Sweeper). One
-- sweep covers every request waiting, at most once a day.
--
-- erasure_requests.raw_done_at: when a sweep that started after the
-- request finished went through every raw file.
ALTER TABLE erasure_requests ADD COLUMN raw_done_at timestamptz;
CREATE INDEX erasure_requests_raw_idx ON erasure_requests (completed_at)
    WHERE status = 'done' AND raw_done_at IS NULL;

-- raw_erasure_sweeps: one row per sweep, counts only. cursor is the last
-- raw file read, so a sweep cut short (a new leader, a restart) goes on
-- from there.
CREATE TABLE raw_erasure_sweeps (
    id                bigserial PRIMARY KEY,
    started_at        timestamptz NOT NULL DEFAULT now(),
    finished_at       timestamptz,
    cursor            text NOT NULL DEFAULT '',
    objects_scanned   bigint NOT NULL DEFAULT 0,
    objects_rewritten bigint NOT NULL DEFAULT 0,
    objects_removed   bigint NOT NULL DEFAULT 0,
    objects_failed    bigint NOT NULL DEFAULT 0,
    lines_rewritten   bigint NOT NULL DEFAULT 0,
    lines_dropped     bigint NOT NULL DEFAULT 0
);

-- +goose Down
DROP TABLE raw_erasure_sweeps;
DROP INDEX erasure_requests_raw_idx;
ALTER TABLE erasure_requests DROP COLUMN raw_done_at;
