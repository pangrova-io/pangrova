package org.pangrova.testing.integration.e2e.speculation;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.OffsetDateTime;

/** Captures PostgreSQL statement counts for an integration workload. */
final class MetadataStatementCounter {
    private final DataSource dataSource;
    private final CounterEpoch epoch;

    private MetadataStatementCounter(DataSource dataSource, CounterEpoch epoch) {
        this.dataSource = dataSource;
        this.epoch = epoch;
    }

    static MetadataStatementCounter open(DataSource dataSource, boolean verifyEpoch) throws SQLException {
        try (var connection = dataSource.getConnection();
                var statement = connection.createStatement()) {
            statement.execute("CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public");
            return new MetadataStatementCounter(dataSource, verifyEpoch ? currentEpoch(connection) : null);
        }
    }

    long calls(String pattern) throws SQLException {
        try (var connection = dataSource.getConnection()) {
            verifyEpoch(connection);
            long calls;
            try (var statement = connection.prepareStatement("""
                    SELECT COALESCE(SUM(calls), 0) FROM public.pg_stat_statements
                    WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
                      AND query LIKE ?
                    """)) {
                statement.setString(1, pattern);
                try (var rows = statement.executeQuery()) {
                    if (!rows.next()) {
                        throw new SQLException("Missing statement count");
                    }
                    calls = rows.getLong(1);
                }
            }
            // The statistics functions are not one atomic snapshot. Check both sides.
            verifyEpoch(connection);
            return calls;
        }
    }

    private void verifyEpoch(Connection connection) throws SQLException {
        if (epoch == null) {
            return;
        }
        CounterEpoch observed = currentEpoch(connection);
        if (!observed.equals(epoch)) {
            throw new SQLException("Invalidated PostgreSQL statement counters: initial="
                    + epoch + ", current=" + observed);
        }
    }

    private static CounterEpoch currentEpoch(Connection connection) throws SQLException {
        try (var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT dealloc, stats_reset FROM public.pg_stat_statements_info")) {
            if (!rows.next()) {
                throw new SQLException("Missing statement counter epoch");
            }
            return new CounterEpoch(rows.getLong(1), rows.getObject(2, OffsetDateTime.class));
        }
    }

    private record CounterEpoch(long dealloc, OffsetDateTime reset) { }
}
