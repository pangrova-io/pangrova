package org.pangrova.persistence.query.postgresql.audit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Random;

import javax.sql.DataSource;

import org.junit.jupiter.api.Test;
import org.pangrova.query.api.audit.QueryAuditRecord;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

/**
 * The in-memory audit store silently drops entries at its size cap and loses all
 * history on restart. These tests pin the durable replacement against the real
 * migrated schema ({@code V7__query_audit_records.sql}).
 */
class JdbcQueryAuditStoreTest extends ContainerTestBase {

    private static QueryAuditRecord record(String queryId, Instant completedAt) {
        return new QueryAuditRecord(
                queryId, "user-1", "SELECT 1", "tenant-1", 2, 5,
                10L, 20L, 30L, 40L, 50L, 60L, 70L, 80L, 90L, 100L,
                completedAt, true);
    }

    @Test
    void saveThenFindRoundTripsEveryField() throws Exception {
        DataSource source = MigratedPostgres.create();
        var store = new JdbcQueryAuditStore(source);
        Instant completedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        store.save(record("q-roundtrip", completedAt));

        assertThat(store.findById("q-roundtrip", "another-user")).isEmpty();
        var loaded = store.findById("q-roundtrip", "user-1");
        assertThat(loaded).isPresent();
        var actual = loaded.orElseThrow();
        assertThat(actual.queryId()).isEqualTo("q-roundtrip");
        assertThat(actual.userId()).isEqualTo("user-1");
        assertThat(actual.sql()).isEqualTo("SELECT 1");
        assertThat(actual.tenantId()).isEqualTo("tenant-1");
        assertThat(actual.stageCount()).isEqualTo(2);
        assertThat(actual.taskCount()).isEqualTo(5);
        assertThat(actual.cpuTimeMs()).isEqualTo(10L);
        assertThat(actual.wallTimeMs()).isEqualTo(20L);
        assertThat(actual.peakMemoryBytes()).isEqualTo(30L);
        assertThat(actual.spilledBytes()).isEqualTo(40L);
        assertThat(actual.inputRows()).isEqualTo(50L);
        assertThat(actual.outputRows()).isEqualTo(60L);
        assertThat(actual.inputBytes()).isEqualTo(70L);
        assertThat(actual.outputBytes()).isEqualTo(80L);
        assertThat(actual.shuffleReadBytes()).isEqualTo(90L);
        assertThat(actual.shuffleWriteBytes()).isEqualTo(100L);
        assertThat(actual.completedAt()).isEqualTo(completedAt);
        assertThat(actual.success()).isTrue();
    }

    @Test
    void reSavingSameQueryOverwritesInsteadOfFailingOnPrimaryKey() throws Exception {
        DataSource source = MigratedPostgres.create();
        var store = new JdbcQueryAuditStore(source);
        Instant completedAt = Instant.now().truncatedTo(ChronoUnit.MILLIS);

        store.save(record("q-retry", completedAt));
        store.save(record("q-retry", completedAt));

        assertThat(store.findById("q-retry", "user-1")).isPresent();
    }

    @Test
    void replayReusesIdenticalWideSqlAndOverwritesChangedFields() throws SQLException {
        verifyRetriedLargeAudit(MigratedPostgres.create());
    }

    static void verifyRetriedLargeAudit(DataSource source) throws SQLException {
        // Isolated synthetic table, so vacuum cannot mask physical write amplification.
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE query_audit_records SET "
                    + "(autovacuum_enabled=false, toast.autovacuum_enabled=false)");
        }
        var store = new JdbcQueryAuditStore(source);
        var reader = new JdbcQueryAuditStore(source);
        var now = Instant.parse("2026-12-09T00:00:00Z");
        byte[] payload = new byte[128 * 1024];
        new Random(71).nextBytes(payload);
        String sql = "SELECT 1 /* " + Base64.getEncoder().encodeToString(payload) + " */";
        var record = QueryAuditRecord.wallTimeOnly("q-retry-large", "user-1", sql, "tenant-1", 1, now, true);
        store.save(record);
        long initialToast = toastBytes(source);
        assertThat(initialToast).isGreaterThan(0);
        for (int replay = 1; replay <= 8; replay++) {
            var next = new QueryAuditRecord(record.queryId(), record.userId(), sql, record.tenantId(),
                    replay, replay + 1, replay + 2L, replay + 3L, replay + 4L, replay + 5L,
                    replay + 6L, replay + 7L, replay + 8L, replay + 9L, replay + 10L, replay + 11L,
                    now.plusSeconds(replay), replay % 2 == 0);
            store.save(next);
            assertThat(reader.findById(record.queryId(), record.userId())).contains(next);
        }
        assertThat(toastBytes(source)).isEqualTo(initialToast);

        var changed = QueryAuditRecord.wallTimeOnly(record.queryId(), record.userId(),
                sql + " SELECT 'é'", record.tenantId(), 20, now.plusSeconds(9), false);
        store.save(changed);
        assertThat(reader.findById(changed.queryId(), changed.userId())).contains(changed);
        var unknown = QueryAuditRecord.wallTimeOnly(record.queryId(), record.userId(), null,
                record.tenantId(), 21, now.plusSeconds(10), true);
        store.save(unknown);
        assertThat(reader.findById(unknown.queryId(), unknown.userId())).contains(unknown);
        store.save(changed);
        assertThat(reader.findById(changed.queryId(), changed.userId())).contains(changed);
    }

    private static long toastBytes(DataSource source) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
             var rows = statement.executeQuery("SELECT pg_relation_size(reltoastrelid) FROM pg_class "
                     + "WHERE oid='query_audit_records'::regclass")) {
            assertThat(rows.next()).isTrue();
            return rows.getLong(1);
        }
    }

    @Test
    void unknownQueryIsEmpty() throws Exception {
        DataSource source = MigratedPostgres.create();
        assertThat(new JdbcQueryAuditStore(source).findById("q-absent", "user-1")).isEmpty();
    }

    @Test
    void retentionDeletesOnlyRowsOlderThanTheWindow() throws Exception {
        DataSource source = MigratedPostgres.create();
        var store = new JdbcQueryAuditStore(source);
        Instant now = Instant.now();
        store.save(record("q-old", now.minus(40, ChronoUnit.DAYS)));
        store.save(record("q-new", now));

        long deleted = store.deleteOlderThan(30);

        assertThat(deleted).isEqualTo(1L);
        assertThat(store.findById("q-old", "user-1")).isEmpty();
        assertThat(store.findById("q-new", "user-1")).isPresent();
    }

    @Test
    void retentionRejectsNonPositiveWindow() throws Exception {
        DataSource source = MigratedPostgres.create();
        var store = new JdbcQueryAuditStore(source);
        assertThatThrownBy(() -> store.deleteOlderThan(0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> store.deleteOlderThan(-1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void successfulQueryRecordsAreDurableAcrossStoreInstances() throws Exception {
        DataSource source = MigratedPostgres.create();
        new JdbcQueryAuditStore(source).save(record("q-durable", Instant.now()));

        // A fresh instance stands in for a Coordinator restart: the in-memory
        // store would have lost this record entirely.
        assertThat(new JdbcQueryAuditStore(source).findById("q-durable", "user-1")).isPresent();
    }

    @Test
    void nullCompletedAtIsPersistedAsUnknownTime() throws Exception {
        DataSource source = MigratedPostgres.create();
        var store = new JdbcQueryAuditStore(source);
        store.save(record("q-no-time", null));
        assertThat(store.findById("q-no-time", "user-1").orElseThrow().completedAt()).isNull();
    }

    @Test
    void timestampsAreReadBackAsUtcInstants() throws Exception {
        DataSource source = MigratedPostgres.create();
        var store = new JdbcQueryAuditStore(source);
        Instant expected = Instant.parse("2026-01-02T03:04:05Z");
        store.save(record("q-instant", expected));

        try (var connection = source.getConnection();
             var statement = connection.prepareStatement(
                     "SELECT completed_at FROM query_audit_records WHERE query_id = ?")) {
            statement.setString(1, "q-instant");
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                Timestamp stored = rows.getTimestamp(1);
                assertThat(stored).isNotNull();
            }
        }
        assertThat(store.findById("q-instant", "user-1").orElseThrow().completedAt()).isEqualTo(expected);
    }
}
