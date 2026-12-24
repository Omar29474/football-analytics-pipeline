CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS gold.team_match_stats (
    match_id         BIGINT      NOT NULL,
    team_id          INT         NOT NULL,
    match_date       DATE,
    stage            TEXT,
    team             TEXT        NOT NULL,
    opponent_id      INT,
    opponent         TEXT,
    goals_for        INT,
    goals_against    INT,
    is_home          BOOLEAN,
    shots            INT,
    shots_on_target  INT,
    xg_for           DOUBLE PRECISION,
    passes           INT,
    passes_completed INT,
    xg_against       DOUBLE PRECISION,
    shots_against    INT,
    pass_accuracy    DOUBLE PRECISION,
    result           TEXT,
    points           INT,
    PRIMARY KEY (match_id, team_id)
);

CREATE TABLE IF NOT EXISTS gold.team_summary (
    team_id          INT PRIMARY KEY,
    team             TEXT        NOT NULL,
    matches          INT,
    wins             INT,
    draws            INT,
    losses           INT,
    points           INT,
    goals_for        INT,
    goals_against    INT,
    shots            INT,
    shots_on_target  INT,
    xg_for           DOUBLE PRECISION,
    xg_against       DOUBLE PRECISION,
    passes           INT,
    passes_completed INT,
    goal_diff        INT,
    xg_diff          DOUBLE PRECISION,
    pass_accuracy    DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS gold.player_summary (
    player_id        INT PRIMARY KEY,
    player           TEXT        NOT NULL,
    team             TEXT,
    shots            INT,
    goals            INT,
    xg               DOUBLE PRECISION,
    passes           INT,
    passes_completed INT,
    key_passes       INT,
    assists          INT,
    goals_minus_xg   DOUBLE PRECISION,
    pass_accuracy    DOUBLE PRECISION
);

CREATE TABLE IF NOT EXISTS gold.shot_map (
    shot_id    BIGSERIAL PRIMARY KEY,
    match_id   BIGINT,
    match      TEXT,
    match_date DATE,
    team       TEXT,
    player     TEXT,
    minute     INT,
    x          DOUBLE PRECISION,
    y          DOUBLE PRECISION,
    end_x      DOUBLE PRECISION,
    end_y      DOUBLE PRECISION,
    xg         DOUBLE PRECISION,
    outcome    TEXT,
    is_goal    BOOLEAN,
    body_part  TEXT,
    shot_type  TEXT
);

CREATE INDEX IF NOT EXISTS idx_shot_map_player ON gold.shot_map (player);
CREATE INDEX IF NOT EXISTS idx_shot_map_team   ON gold.shot_map (team);
