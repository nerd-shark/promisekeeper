-- One row per promise. The Part 9 `StoredState` enum becomes a `state` text
-- column plus the columns that variant owns. The CHECK constraints repeat the
-- enum's rules, so a row the Rust type could not represent cannot be written
-- by any other client either.
CREATE TABLE promises (
    id             uuid    PRIMARY KEY,
    -- Submission order. unix-ms timestamps can tie; this cannot.
    seq            bigint  GENERATED ALWAYS AS IDENTITY,
    agent          text    NOT NULL,
    task           text    NOT NULL,
    -- Configuration, set at submit time. Not part of the state.
    deadline_ms    bigint  CHECK (deadline_ms > 0),
    submitted_at   bigint  NOT NULL,
    state          text    NOT NULL
                   CHECK (state IN ('pending', 'running', 'resolved', 'failed', 'timed_out', 'cancelled')),
    -- State-owned columns (unix milliseconds unless noted).
    started_at     bigint,
    finished_at    bigint,
    result         text,
    error          text,
    timed_out_after_ms bigint,
    CONSTRAINT running_has_start   CHECK (state <> 'running'   OR started_at IS NOT NULL),
    CONSTRAINT resolved_has_result CHECK (state <> 'resolved'  OR (result IS NOT NULL AND finished_at IS NOT NULL)),
    CONSTRAINT failed_has_error    CHECK (state <> 'failed'    OR (error IS NOT NULL AND finished_at IS NOT NULL)),
    CONSTRAINT timed_out_has_limit CHECK (state <> 'timed_out' OR timed_out_after_ms IS NOT NULL),
    CONSTRAINT cancelled_has_end   CHECK (state <> 'cancelled' OR finished_at IS NOT NULL)
);

-- Startup recovery asks "which rows are still open?"
CREATE INDEX promises_open_idx ON promises (state) WHERE state IN ('pending', 'running');
