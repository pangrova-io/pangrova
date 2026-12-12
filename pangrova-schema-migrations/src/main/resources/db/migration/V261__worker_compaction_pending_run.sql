-- An unresolved distributed compaction retains the original maintenance identity.
-- The partial uniqueness covers COMPACT and its OPTIMIZE alias together and supports
-- direct pending lookup without scanning the table's unbounded terminal history.
CREATE UNIQUE INDEX uq_table_worker_compaction_pending
    ON table_control_maintenance_run(table_id)
    WHERE state = 'RUNNING'
      AND operation IN ('COMPACT', 'OPTIMIZE')
      AND details->>'compaction_execution' = 'WORKER';
