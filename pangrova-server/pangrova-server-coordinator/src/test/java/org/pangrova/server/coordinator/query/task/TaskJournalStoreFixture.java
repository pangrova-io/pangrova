package org.pangrova.server.coordinator.query.task;

import org.pangrova.coordinator.testinfra.SharedPostgresContainer;
import org.pangrova.coordinator.coordination.HighAvailabilityCoordinationService;
import org.pangrova.persistence.coordination.memory.lease.InMemoryDistributedLease;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionAnchorStore;
import org.pangrova.persistence.query.postgresql.state.JdbcQueryStateJournal;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.persistence.query.api.state.StateJournalConfig;
import org.postgresql.ds.PGSimpleDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Real task insert locks and committed observations remain observable after normal query journal purge. */
final class TaskJournalStoreFixture implements AutoCloseable {
    static final String COORDINATOR_ID = "report-coordinator";
    private final DataSource administrator;
    private final String application = "native_task_journal_" + UUID.randomUUID();
    private final JdbcQueryStateJournal journal;
    private final HighAvailabilityCoordinationService authority;

    TaskJournalStoreFixture() throws SQLException {
        administrator = SharedPostgresContainer.migratedDataSource("actual_task_journal");
        String schema;
        try (var connection = administrator.getConnection(); var statement = connection.createStatement()) {
            schema = connection.getSchema();
            statement.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public");
            statement.execute("CREATE TABLE task_insert_observations (LIKE task_state_journal)");
            statement.execute("CREATE FUNCTION observe_task_insert() RETURNS trigger LANGUAGE plpgsql AS $$"
                    + "BEGIN INSERT INTO " + schema + ".task_insert_observations SELECT NEW.*; RETURN NEW; END $$");
            statement.execute("CREATE TRIGGER observe_actual_task_insert AFTER INSERT ON task_state_journal "
                    + "FOR EACH ROW EXECUTE FUNCTION observe_task_insert()");
            statement.execute("""
                    CREATE FUNCTION hold_task_report() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        PERFORM pg_advisory_xact_lock(hashtext(current_schema()), 1874);
                        RETURN NEW;
                    END;
                    $$;
                    CREATE TRIGGER hold_task_report BEFORE INSERT ON task_state_journal
                    FOR EACH ROW WHEN (NEW.admission_seal IS NULL) EXECUTE FUNCTION hold_task_report()
                    """);
            statement.execute("CREATE TABLE query_insert_observations (LIKE query_state_journal)");
            statement.execute("CREATE FUNCTION observe_query_insert() RETURNS trigger LANGUAGE plpgsql AS $$"
                    + "BEGIN INSERT INTO " + schema + ".query_insert_observations SELECT NEW.*; RETURN NEW; END $$");
            statement.execute("CREATE TRIGGER observe_actual_query_insert AFTER INSERT ON query_state_journal "
                    + "FOR EACH ROW EXECUTE FUNCTION observe_query_insert()");
            statement.execute("""
                    CREATE TABLE query_retirement_statements (statement_text TEXT NOT NULL);
                    CREATE FUNCTION observe_query_retirement() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        INSERT INTO query_retirement_statements VALUES (current_query());
                        RETURN NULL;
                    END;
                    $$;
                    CREATE TRIGGER observe_actual_query_retirement AFTER DELETE ON query_state_journal
                    FOR EACH STATEMENT EXECUTE FUNCTION observe_query_retirement()
                    """);
        }
        var source = new PGSimpleDataSource();
        var postgres = SharedPostgresContainer.instance();
        source.setURL(postgres.getJdbcUrl());
        source.setUser(postgres.getUsername());
        source.setPassword(postgres.getPassword());
        source.setCurrentSchema(schema);
        source.setApplicationName(application);
        authority = new HighAvailabilityCoordinationService(
                new InMemoryDistributedLease(), new JdbcExecutionAnchorStore(source));
        journal = new JdbcQueryStateJournal(source, new StateJournalConfig("JDBC", source.getURL(), 20, 20, 24, 50_000));
        authority.start(COORDINATOR_ID);
    }

    JdbcQueryStateJournal journal() { return journal; }

    HighAvailabilityCoordinationService authority() { return authority; }

    Connection blockTaskReportInserts() throws SQLException {
        var connection = administrator.getConnection();
        try {
            connection.setAutoCommit(false);
            try (var statement = connection.createStatement()) {
                statement.execute("SELECT pg_advisory_xact_lock(hashtext(current_schema()), 1874)");
            }
            return connection;
        } catch (SQLException | RuntimeException | Error failure) {
            try { connection.close(); } catch (SQLException cleanupFailure) { failure.addSuppressed(cleanupFailure); }
            throw failure;
        }
    }

    boolean actualInsertWaiting() throws SQLException {
        try (var connection = administrator.getConnection(); var statement = connection.prepareStatement(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = ? "
                        + "AND wait_event_type = 'Lock' AND wait_event = 'advisory' "
                        + "AND query LIKE '%INSERT INTO task_state_journal%')")) {
            statement.setString(1, application);
            try (var result = statement.executeQuery()) { result.next(); return result.getBoolean(1); }
        }
    }

    int committed(TaskStatusReport report, org.pangrova.protocol.v2.TaskAttemptId issuedAttempt) throws SQLException {
        var context = org.pangrova.coordinator.task.TaskJournalEventContext.create(
                issuedAttempt, report.reportSequence(), report.timestampMs());
        try (var connection = administrator.getConnection(); var statement = connection.prepareStatement(
                "SELECT count(*) FROM task_insert_observations WHERE task_id=? AND state=? AND report_sequence=? "
                        + "AND timestamp_ms=? AND event_id=? AND coordinator_id=? AND query_id=? AND worker_id=? AND stage_id=?")) {
            statement.setString(1, report.taskId());
            statement.setString(2, report.state());
            statement.setLong(3, report.reportSequence());
            statement.setLong(4, report.timestampMs());
            statement.setObject(5, context.eventId());
            statement.setString(6, context.coordinatorId());
            statement.setString(7, report.queryId());
            statement.setString(8, report.workerId());
            statement.setInt(9, report.stageId());
            try (var result = statement.executeQuery()) { result.next(); return result.getInt(1); }
        }
    }

    List<String> queryStates(String queryId) throws SQLException {
        return observedStates("SELECT state FROM query_insert_observations WHERE query_id=? ORDER BY id", queryId);
    }

    List<String> taskStates(String queryId) throws SQLException {
        return observedStates("SELECT state FROM task_insert_observations WHERE query_id=? ORDER BY id", queryId);
    }

    long retirementStatements(String fingerprint) throws SQLException {
        try (var connection = administrator.getConnection();
                var statement = connection.prepareStatement(
                        "SELECT count(*) FROM query_retirement_statements WHERE statement_text LIKE ?")) {
            statement.setString(1, fingerprint);
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

    long statementCalls(String fingerprint) throws SQLException {
        try (var connection = administrator.getConnection();
                var statement = connection.prepareStatement("""
                        SELECT COALESCE(SUM(calls), 0)
                        FROM public.pg_stat_statements
                        WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                          AND query LIKE ?
                        """)) {
            statement.setString(1, fingerprint);
            try (var rows = statement.executeQuery()) {
                rows.next();
                return rows.getLong(1);
            }
        }
    }

    private List<String> observedStates(String sql, String queryId) throws SQLException {
        try (var connection = administrator.getConnection(); var statement = connection.prepareStatement(sql)) {
            statement.setString(1, queryId);
            try (var rows = statement.executeQuery()) {
                var states = new ArrayList<String>();
                while (rows.next()) states.add(rows.getString(1));
                return List.copyOf(states);
            }
        }
    }

    @Override public void close() {
        org.pangrova.common.lifecycle.ResourceCloser.closeAll(null, journal::close, authority::close);
    }
}
