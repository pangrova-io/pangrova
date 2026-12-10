CREATE TABLE IF NOT EXISTS query_events (
    query_id        VARCHAR(128) PRIMARY KEY,
    sql_text        TEXT,
    principal       VARCHAR(256),
    final_state     VARCHAR(32) NOT NULL,
    create_time     TIMESTAMP,
    end_time        TIMESTAMP,
    wall_time_ms    BIGINT,
    cpu_time_ms     BIGINT,
    total_rows      BIGINT,
    total_bytes     BIGINT,
    failure_message TEXT,
    success         BOOLEAN
);
