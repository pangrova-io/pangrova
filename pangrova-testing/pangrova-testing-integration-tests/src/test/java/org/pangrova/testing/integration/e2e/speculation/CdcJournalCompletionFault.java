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

    static void dropCompletionTrigger(IndependentLocalProcesses processes) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.createStatement()) {
            statement.execute("DROP TRIGGER reject_cdc_journal_completion ON write_commit_journal");
        }
    }
}
