-- Users seen across all ingestions
CREATE TABLE IF NOT EXISTS users (
    id          INTEGER PRIMARY KEY,
    login       TEXT NOT NULL,
    displayname TEXT,
    completed   BOOLEAN DEFAULT FALSE,
    ingested_at TIMESTAMP DEFAULT NOW()
);

-- Raw evaluation sessions
CREATE TABLE IF NOT EXISTS scale_teams (
    id            INTEGER PRIMARY KEY,
    corrector_id  INTEGER REFERENCES users(id),
    project_name  TEXT,
    project_id    INTEGER,
    final_mark    INTEGER,
    flag_name     TEXT,
    flag_positive BOOLEAN,
    comment       TEXT,
    feedback      TEXT,
    begin_at      TIMESTAMP,
    filled_at     TIMESTAMP,
    created_at    TIMESTAMP,
    ingested_at   TIMESTAMP DEFAULT NOW()
);

-- Who was evaluated in each session
CREATE TABLE IF NOT EXISTS scale_team_correcteds (
    scale_team_id INTEGER REFERENCES scale_teams(id),
    user_id       INTEGER REFERENCES users(id),
    PRIMARY KEY (scale_team_id, user_id)
);

-- Per-user graph cache
CREATE TABLE IF NOT EXISTS graph_cache (
    login        TEXT PRIMARY KEY,
    graph_json   JSONB,
    generated_at TIMESTAMP DEFAULT NOW(),
    status       TEXT DEFAULT 'pending'
    -- status: pending | ready | failed
);

-- OAuth sessions
CREATE TABLE IF NOT EXISTS sessions (
    token      TEXT PRIMARY KEY,
    login      TEXT NOT NULL,
    user_id    INTEGER NOT NULL,
    api_token  TEXT NOT NULL,
    expires_at TIMESTAMP NOT NULL,
    created_at TIMESTAMP DEFAULT NOW()
);
