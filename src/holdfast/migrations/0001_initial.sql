-- One row per run. `fence` goes up by one each time a worker takes the run, and every write a worker makes
-- names the fence it holds. `inbox` goes up by one for each event sent to the run, see "Parking" in DESIGN.md.
CREATE TABLE holdfast.runs (
    id uuid PRIMARY KEY,
    workflow text NOT NULL,
    version int NOT NULL,
    queue text NOT NULL,
    key text,
    concurrency_key text,
    priority int NOT NULL DEFAULT 0,
    status text NOT NULL CHECK (status IN ('queued', 'running', 'waiting', 'completed', 'failed', 'cancelled')),
    -- json and not jsonb: jsonb cannot hold the character U+0000, which does turn up in the output of models.
    input json NOT NULL,
    output json,
    error json,
    available_at timestamptz,
    worker uuid,
    fence bigint NOT NULL DEFAULT 0,
    inbox bigint NOT NULL DEFAULT 0,
    cancel_requested boolean NOT NULL DEFAULT false,
    retries int NOT NULL DEFAULT 0,
    parent_id uuid REFERENCES holdfast.runs (id) ON DELETE SET NULL,
    parent_path int[],
    created_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz,
    finished_at timestamptz,
    UNIQUE (workflow, key)
);
CREATE INDEX runs_to_claim ON holdfast.runs (queue, priority DESC, available_at, id) WHERE status = 'queued';
CREATE INDEX runs_to_wake ON holdfast.runs (available_at) WHERE status = 'waiting' AND available_at IS NOT NULL;
CREATE INDEX runs_held ON holdfast.runs (worker) WHERE status = 'running';
CREATE INDEX runs_busy ON holdfast.runs (queue, concurrency_key) WHERE status = 'running';
CREATE INDEX runs_rate ON holdfast.runs (queue, started_at) WHERE started_at IS NOT NULL;
CREATE INDEX runs_recent ON holdfast.runs (created_at DESC, id DESC);
CREATE INDEX runs_by_status ON holdfast.runs (status, created_at DESC, id DESC);
CREATE INDEX runs_children ON holdfast.runs (parent_id) WHERE parent_id IS NOT NULL;

-- The history of a run: one row for each thing the workflow asked of its context. `path` is where in the code
-- it was asked, see "Positions" in DESIGN.md. The row describes the latest attempt, `past` the ones before.
CREATE TABLE holdfast.steps (
    run_id uuid NOT NULL REFERENCES holdfast.runs (id) ON DELETE CASCADE,
    path int[] NOT NULL,
    kind text NOT NULL CHECK (kind IN ('step', 'transaction', 'sleep', 'signal', 'approval', 'child', 'now', 'patch')),
    name text NOT NULL,
    status text NOT NULL
        CHECK (status IN ('running', 'backoff', 'waiting', 'completed', 'failed', 'interrupted')),
    input json,
    output json,
    error json,
    attempt int NOT NULL DEFAULT 1,
    failures int NOT NULL DEFAULT 0,
    past jsonb NOT NULL DEFAULT '[]',
    worker uuid,
    fence bigint NOT NULL,
    child_id uuid,
    wake_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    PRIMARY KEY (run_id, path)
);
CREATE INDEX steps_to_approve ON holdfast.steps (created_at) WHERE kind = 'approval' AND status = 'waiting';

-- Signals wait here until the workflow asks for them.
CREATE TABLE holdfast.signals (
    id uuid PRIMARY KEY,
    seq bigserial NOT NULL,
    run_id uuid NOT NULL REFERENCES holdfast.runs (id) ON DELETE CASCADE,
    name text NOT NULL,
    payload json NOT NULL,
    taken_by int[],
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX signals_untaken ON holdfast.signals (run_id, name, seq) WHERE taken_by IS NULL;
-- An approval is decided once. Its signal carries the position of the question in its name.
CREATE UNIQUE INDEX signals_one_decision ON holdfast.signals (run_id, name) WHERE name LIKE 'approval:%';

-- Which worker held a run from when to when, and how that ended.
CREATE TABLE holdfast.tenures (
    run_id uuid NOT NULL REFERENCES holdfast.runs (id) ON DELETE CASCADE,
    fence bigint NOT NULL,
    worker uuid NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at timestamptz,
    ended text CHECK (ended IN ('parked', 'completed', 'failed', 'cancelled', 'released', 'lost')),
    refused int NOT NULL DEFAULT 0,
    PRIMARY KEY (run_id, fence)
);
CREATE INDEX tenures_worker ON holdfast.tenures (worker);

-- What people did to a run.
CREATE TABLE holdfast.actions (
    id uuid PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES holdfast.runs (id) ON DELETE CASCADE,
    kind text NOT NULL CHECK (kind IN ('cancel', 'retry', 'approve', 'reject')),
    actor text,
    detail jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX actions_run ON holdfast.actions (run_id, created_at);

-- A worker holds one lease for all of its runs. It can extend the lease only while it has not run out.
CREATE TABLE holdfast.workers (
    id uuid PRIMARY KEY,
    name text NOT NULL,
    queues text[] NOT NULL,
    slots int NOT NULL,
    started_at timestamptz NOT NULL DEFAULT now(),
    seen_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL,
    ended_at timestamptz,
    ended text CHECK (ended IN ('stopped', 'lost'))
);
CREATE INDEX workers_alive ON holdfast.workers (expires_at) WHERE ended_at IS NULL;

CREATE TABLE holdfast.queues (
    name text PRIMARY KEY,
    max_running int CHECK (max_running > 0),
    max_running_per_key int CHECK (max_running_per_key > 0),
    rate_count int CHECK (rate_count > 0),
    rate_seconds double precision CHECK (rate_seconds > 0),
    CHECK ((rate_count IS NULL) = (rate_seconds IS NULL))
);

CREATE TABLE holdfast.schedules (
    name text PRIMARY KEY,
    workflow text NOT NULL,
    version int NOT NULL,
    queue text NOT NULL,
    input json NOT NULL,
    cron text NOT NULL,
    timezone text NOT NULL,
    next_at timestamptz NOT NULL,
    last_at timestamptz,
    last_run uuid
);
