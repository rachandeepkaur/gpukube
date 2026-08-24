-- Schema for the GPU Job Orchestrator's accounting store.
-- The Go scheduler currently keeps state in memory (internal/scheduler);
-- this schema is the natural next step for durable job history and
-- reporting, mirroring what `bjobs`/`sacct` back onto in LSF/SLURM.

CREATE TABLE IF NOT EXISTS workers (
    id                  TEXT PRIMARY KEY,
    address             TEXT NOT NULL,
    gpu_count           INT NOT NULL,
    gpu_mem_total_mb    INT NOT NULL,
    first_seen_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    last_heartbeat_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS jobs (
    id              UUID PRIMARY KEY,
    name            TEXT NOT NULL,
    command         TEXT NOT NULL,
    priority        INT NOT NULL DEFAULT 0,
    gpu_count       INT NOT NULL,
    gpu_mem_mb      INT NOT NULL,
    cpu_cores       INT NOT NULL DEFAULT 0,
    mem_mb          INT NOT NULL DEFAULT 0,
    state           TEXT NOT NULL DEFAULT 'PENDING'
                        CHECK (state IN ('PENDING','SCHEDULED','RUNNING','DONE','FAILED')),
    worker_id       TEXT REFERENCES workers(id),
    submitted_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    started_at      TIMESTAMPTZ,
    finished_at     TIMESTAMPTZ,
    exit_code       INT
);

CREATE INDEX IF NOT EXISTS idx_jobs_state ON jobs (state);
CREATE INDEX IF NOT EXISTS idx_jobs_priority ON jobs (priority DESC, submitted_at ASC);

-- Append-only event log for auditing scheduling decisions — useful when
-- debugging why backfill picked one job over another.
CREATE TABLE IF NOT EXISTS job_events (
    id          BIGSERIAL PRIMARY KEY,
    job_id      UUID NOT NULL REFERENCES jobs(id),
    event       TEXT NOT NULL,   -- e.g. 'SCHEDULED', 'DISPATCHED', 'COMPLETED'
    detail      JSONB,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
