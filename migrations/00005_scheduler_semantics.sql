-- +goose Up

-- Real-scheduler semantics: cancellation, execution policy, live progress,
-- retry backoff, and a per-job event timeline.

-- 'cancelled' joins the terminal states. The column CHECK from 00001 is named
-- jobs_status_check; constraints on the partitioned parent propagate to every
-- partition, so dropping and re-adding it here covers them all.
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('pending', 'scheduled', 'running', 'succeeded', 'failed', 'cancelled'));

ALTER TABLE jobs
    -- Payload type resolved at submission, so listings never parse payloads.
    ADD COLUMN kind         text     NOT NULL DEFAULT 'sleep',
    -- 0 (lowest) .. 9 (highest); the relay drains higher priorities first.
    ADD COLUMN priority     smallint NOT NULL DEFAULT 5  CHECK (priority BETWEEN 0 AND 9),
    -- Attempt budget across handler failures and worker crashes. attempts
    -- (from 00001) doubles as the fencing token: every status write from a
    -- worker names the attempt it belongs to, so a superseded attempt (the
    -- job was cancelled, or reclaimed from a presumed-dead worker) can never
    -- overwrite the job.
    ADD COLUMN max_attempts smallint NOT NULL DEFAULT 3  CHECK (max_attempts BETWEEN 1 AND 10),
    ADD COLUMN timeout_ms   integer  NOT NULL DEFAULT 120000 CHECK (timeout_ms > 0),
    -- Fraction of the current attempt done, as the handler reports it.
    ADD COLUMN progress     real     NOT NULL DEFAULT 0;

-- Retry backoff: a command is invisible to the relay until available_at, so
-- a failed attempt can be re-enqueued "in 4 seconds" durably.
ALTER TABLE outbox ADD COLUMN available_at timestamptz NOT NULL DEFAULT now();
DROP INDEX outbox_pending_idx;
CREATE INDEX outbox_pending_idx ON outbox (available_at) WHERE status = 'pending';

-- Append-only job timeline. No foreign key: jobs' primary key includes the
-- partition key, and events are deleted with their job by the retention
-- sweep instead.
CREATE TABLE job_events (
    id      bigserial   PRIMARY KEY,
    job_id  uuid        NOT NULL,
    at      timestamptz NOT NULL DEFAULT now(),
    attempt integer     NOT NULL DEFAULT 0,
    source  text        NOT NULL,
    kind    text        NOT NULL,
    message text        NOT NULL
);
CREATE INDEX job_events_job_idx ON job_events (job_id, id);

-- Throughput stats scan recently finished jobs.
CREATE INDEX jobs_finished_at_idx ON jobs (finished_at) WHERE finished_at IS NOT NULL;

-- +goose Down
DROP INDEX jobs_finished_at_idx;
DROP TABLE job_events;
DROP INDEX outbox_pending_idx;
CREATE INDEX outbox_pending_idx ON outbox (created_at) WHERE status = 'pending';
ALTER TABLE outbox DROP COLUMN available_at;
ALTER TABLE jobs
    DROP COLUMN progress,
    DROP COLUMN timeout_ms,
    DROP COLUMN max_attempts,
    DROP COLUMN priority,
    DROP COLUMN kind;
UPDATE jobs SET status = 'failed' WHERE status = 'cancelled';
ALTER TABLE jobs DROP CONSTRAINT jobs_status_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_status_check
    CHECK (status IN ('pending', 'scheduled', 'running', 'succeeded', 'failed'));
