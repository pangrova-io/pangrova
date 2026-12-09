-- Reopen the original pending collection decision by generation without scanning GC history.
CREATE INDEX IF NOT EXISTS materialization_gc_pending_collect
    ON materialization.gc_ledger (generation_id, created_at, entry_id)
    WHERE state = 'PENDING' AND decision = 'COLLECT';
