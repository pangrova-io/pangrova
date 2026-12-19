package org.pangrova.testing.integration.e2e.speculation;

import java.sql.SQLException;

/** Interrupt journal completion after the connector has published the orders stream. */
final class CdcJournalCompletionFault {
    private CdcJournalCompletionFault() {}

    static void rejectJournalCompletion(IndependentLocalProcesses processes) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE FUNCTION reject_cdc_journal_completion() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.cdc_stream_id = 'orders_stream' AND NEW.state = 'COMMITTED' THEN
                            RAISE EXCEPTION 'injected failure after CDC catalog publication';
                        END IF;
                        RETURN NEW;
                    END;
                    $$
                    """);
            statement.execute("""
                    CREATE TRIGGER reject_cdc_journal_completion BEFORE UPDATE ON write_commit_journal
                    FOR EACH ROW EXECUTE FUNCTION reject_cdc_journal_completion()
                    """);
        }
    }

    /** Stop only the successor between physical publication and the durable source commit. */
    static void holdSuccessor(IndependentLocalProcesses processes) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE FUNCTION wait_for_cdc_reader() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        IF NEW.cdc_stream_id = 'orders_stream' AND NEW.state = 'COMMITTED' THEN
                            PERFORM pg_advisory_xact_lock(161, 66);
                        END IF;
                        RETURN NEW;
                    END;
                    $$
                    """);
            statement.execute("""
                    CREATE TRIGGER reject_cdc_journal_completion BEFORE UPDATE ON write_commit_journal
                    FOR EACH ROW EXECUTE FUNCTION wait_for_cdc_reader()
                    """);
        }
    }

    static boolean successorAwaitingCommit(java.sql.Connection reader) throws SQLException {
        try (var statement = reader.createStatement(); var result = statement.executeQuery("""
                SELECT EXISTS (SELECT FROM pg_locks WHERE locktype='advisory' AND NOT granted
                    AND classid=161 AND objid=66 AND objsubid=2
                    AND database=(SELECT oid FROM pg_database WHERE datname=current_database()))
                   AND EXISTS (SELECT FROM write_commit_receipts WHERE cdc_stream_id='orders_stream'
                    AND state='PENDING')
                   AND (SELECT committed_offset FROM ingestion_stream_offsets
                    WHERE stream_name='orders_stream' AND partition_id=0)=2
                """)) {
            return result.next() && result.getBoolean(1);
        }
    }

    static void dropCompletionTrigger(IndependentLocalProcesses processes) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.createStatement()) {
            statement.execute("DROP TRIGGER reject_cdc_journal_completion ON write_commit_journal");
        }
    }
}
