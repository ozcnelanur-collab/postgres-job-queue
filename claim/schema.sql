-- İş kuyruğu tablosu.
CREATE TABLE IF NOT EXISTS jobs (
    id          BIGSERIAL PRIMARY KEY,
    priority    INT         NOT NULL,
    status      TEXT        NOT NULL DEFAULT 'pending',
    created_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    claimed_by  TEXT,
    claimed_at  TIMESTAMPTZ
);

-- En öncelikli bekleyen işi hızlı bulmak için (yalnızca pending satırlar).
CREATE INDEX IF NOT EXISTS jobs_pending_idx
    ON jobs (priority DESC, created_at, id)
    WHERE status = 'pending';

-- Her başarılı alımın kaydı. Aynı job_id birden fazla kez görünürse çift alım vardır.
CREATE TABLE IF NOT EXISTS claim_log (
    id          BIGSERIAL PRIMARY KEY,
    job_id      BIGINT      NOT NULL,
    worker      TEXT        NOT NULL,
    claimed_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
