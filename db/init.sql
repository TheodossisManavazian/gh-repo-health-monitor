-- Serving layer. Mirrors docs/data_model.md section 3. Runs once, when the Postgres volume is first created.
-- All writes to these tables are idempotent upserts of the FULL value (never deltas).
-- To re-run after editing: `make reset-db` (drops the volume).

CREATE TABLE IF NOT EXISTS repos (
    repo_id    BIGINT PRIMARY KEY,
    repo_name  TEXT    NOT NULL,
    in_cohort  BOOLEAN NOT NULL DEFAULT TRUE
);

-- Indicators 1 and 2. week_start is a Monday (UTC).
CREATE TABLE IF NOT EXISTS repo_week_metrics (
    repo_id             BIGINT      NOT NULL REFERENCES repos (repo_id),
    week_start          DATE        NOT NULL,
    active_contributors INTEGER     NOT NULL,
    total_actions       INTEGER     NOT NULL,
    top3_actions        INTEGER     NOT NULL,
    top3_share          NUMERIC,                       -- NULL when total_actions = 0 ("unavailable")
    low_volume          BOOLEAN     NOT NULL DEFAULT FALSE,
    status              TEXT        NOT NULL DEFAULT 'provisional' CHECK (status IN ('provisional', 'final')),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (repo_id, week_start)
);

-- Indicator 3. week_start is the week the items were OPENED. Issues and PRs are reported separately.
CREATE TABLE IF NOT EXISTS repo_response_metrics (
    repo_id                  BIGINT      NOT NULL REFERENCES repos (repo_id),
    week_start               DATE        NOT NULL,
    item_type                TEXT        NOT NULL CHECK (item_type IN ('issue', 'pr')),
    items_opened             INTEGER     NOT NULL,
    answered                 INTEGER     NOT NULL,
    unanswered               INTEGER     NOT NULL,     -- 7+ days of follow-up and no response
    not_yet_eligible         INTEGER     NOT NULL,     -- less than 7 days of follow-up
    median_response_seconds  NUMERIC,                  -- among answered items; NULL if none
    answered_within_7d_frac  NUMERIC,                  -- over eligible items only; NULL if none eligible
    status                   TEXT        NOT NULL DEFAULT 'provisional' CHECK (status IN ('provisional', 'final')),
    updated_at               TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (repo_id, week_start, item_type)
);

-- Supporting evidence behind the metrics (cohort repos, qualifying events only).
CREATE TABLE IF NOT EXISTS events (
    event_id           TEXT        PRIMARY KEY,
    event_type         TEXT        NOT NULL,
    repo_id            BIGINT      NOT NULL,
    repo_name          TEXT        NOT NULL,
    actor_id           BIGINT,
    actor_login        TEXT,
    is_bot             BOOLEAN     NOT NULL,
    action             TEXT,
    item_type          TEXT        CHECK (item_type IN ('issue', 'pr')),
    item_number        BIGINT,
    item_author_login  TEXT,
    item_opened_at     TIMESTAMPTZ,
    action_at          TIMESTAMPTZ NOT NULL,          -- real action time from the payload, not the event's top-level time
    event_created_at   TIMESTAMPTZ,
    source_file        TEXT,
    source_line        BIGINT
);
CREATE INDEX IF NOT EXISTS events_repo_action_at_idx ON events (repo_id, action_at);
CREATE INDEX IF NOT EXISTS events_item_idx ON events (repo_id, item_number);

-- Lifetime aggregates behind the Historical page. Written by src/batch/lifetime.py (a full snapshot up to
-- lifetime_meta.through, replaced each time a week finishes), only read by the dashboard.
CREATE TABLE IF NOT EXISTS cohort_week_totals (
    week_start    DATE   PRIMARY KEY,
    actions       BIGINT NOT NULL,
    contributors  BIGINT NOT NULL,
    active_repos  BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS repo_lifetime (
    repo_id       BIGINT PRIMARY KEY REFERENCES repos (repo_id),
    actions       INTEGER NOT NULL,
    contributors  INTEGER NOT NULL,
    top3_share    NUMERIC,
    active_weeks  INTEGER NOT NULL,
    peak          INTEGER NOT NULL,
    pr_median     NUMERIC,
    issue_median  NUMERIC
);
CREATE TABLE IF NOT EXISTS lifetime_meta (
    id            INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    through       DATE        NOT NULL,
    computed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    actions       BIGINT      NOT NULL,
    contributors  BIGINT      NOT NULL,
    repos         BIGINT      NOT NULL,
    state_through   DATE,                 -- the state tables below hold every event before this day
    pending_through DATE                  -- set when a run starts, equals state_through once it finished
);
-- State the lifetime job keeps between runs, so a run only reads the newest events.
CREATE TABLE IF NOT EXISTS lifetime_actor_weeks (
    repo_id      BIGINT NOT NULL,
    actor_login  TEXT   NOT NULL,
    week_start   DATE   NOT NULL,
    actions      BIGINT NOT NULL,
    PRIMARY KEY (repo_id, actor_login, week_start)
);
CREATE TABLE IF NOT EXISTS lifetime_items (
    repo_id            BIGINT NOT NULL,
    item_type          TEXT   NOT NULL,
    item_number        BIGINT NOT NULL,
    opened_at          TIMESTAMPTZ,
    item_author        TEXT,
    first_response_at  TIMESTAMPTZ,
    PRIMARY KEY (repo_id, item_type, item_number)
);
-- Which raw days are in the Parquet events layer, and how many hourly files each had when compacted.
CREATE TABLE IF NOT EXISTS compacted_days (
    day          DATE        PRIMARY KEY,
    files        INTEGER     NOT NULL,
    events       BIGINT      NOT NULL,
    compacted_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per expected GH Archive hour (from the ingest manifest). Drives data-quality labels.
CREATE TABLE IF NOT EXISTS coverage_hours (
    hour_utc        TIMESTAMPTZ PRIMARY KEY,
    http_status     INTEGER     NOT NULL,
    original_bytes  BIGINT,
    sha256          TEXT
);

-- Where the always-on replay producer is in simulated time (one row). The dashboard shows it as "Simulated Now".
-- The producer also creates this table itself, so volumes created before it existed keep working.
CREATE TABLE IF NOT EXISTS replay_state (
    id               INTEGER PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    last_hour        TIMESTAMPTZ NOT NULL,
    sim_now          TIMESTAMPTZ NOT NULL,
    anchor           TIMESTAMPTZ,
    status           TEXT        NOT NULL CHECK (status IN ('catching_up', 'running', 'caught_up')),
    seconds_per_hour NUMERIC     NOT NULL,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    history_before   DATE                  -- set by demo-prep: weeks before this are batch-loaded, the stream leaves them alone
);
