-- İşler (jobs) ve her işin çalıştırma denemeleri (attempts).
CREATE TABLE IF NOT EXISTS jobs (
    id             BIGSERIAL   PRIMARY KEY,
    status         TEXT        NOT NULL DEFAULT 'queued',
    attempt_count  INT         NOT NULL DEFAULT 0,
    max_attempts   INT         NOT NULL DEFAULT 3,
    failure_reason TEXT,
    result         TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    finished_at    TIMESTAMPTZ
);

-- outcome boşsa deneme canlıdır. Dolu ise succeeded ya da lost.
CREATE TABLE IF NOT EXISTS attempts (
    id           BIGSERIAL   PRIMARY KEY,
    job_id       BIGINT      NOT NULL REFERENCES jobs (id),
    number       INT         NOT NULL,
    runner_id    TEXT        NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    heartbeat_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    outcome      TEXT,
    UNIQUE (job_id, number)
);

-- Uzlaştırma döngüsü yalnız canlı denemelere bakar.
CREATE INDEX IF NOT EXISTS attempts_live_idx
    ON attempts (heartbeat_at)
    WHERE outcome IS NULL;
