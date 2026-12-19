package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.testing.integration.catalog.PaimonIssuedWorkerIntegrationTest.Published;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.util.OptionalLong;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@E2ETest
@Tag("native-runtime-owner")
class IndependentPaimonCompactionE2ETest extends ContainerTestBase {
    private static final String TABLE = "lake.db.docs";
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;

    @Test
    void fixedPrimaryKeyRewritePreservesUpsertsAndHistoricalVersions(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        runRewrite(reports, false, processes -> verifyRewrite(processes, "lake", true, new CyclicBarrier(1)));
    }

    @Test
    void fixedWriteOnlyMowPublishesPendingKeysThroughWorkerCompaction(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        runRewrite(reports, true, IndependentPaimonCompactionE2ETest::verifyMow);
    }

    @Test
    void fixedAppendCompactsAdjacentFilesAcrossTwoBucketsWithinTheOriginalBudget(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path reports) throws Exception {
        runRewrite(reports, false, IndependentPaimonCompactionE2ETest::verifyFixedAppend);
    }

    @FunctionalInterface
    private interface Scenario {
        void verify(IndependentLocalProcesses processes) throws Exception;
    }

    private static void runRewrite(java.nio.file.Path reports, boolean fixedMow, Scenario scenario) throws Exception {
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                IndependentPaimonDatasetSnapshotE2ETest.declarePaimonCatalog(processes, endpoint);
                var report = unqualifiedCreate(processes, reports, "lake");
                if (fixedMow) {
                    processes.enrollPaimonMow("lake", report);
                } else {
                    processes.enrollPaimonCompaction("lake", report);
                }
                scenario.verify(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon COMPACT diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyFixedAppend(IndependentLocalProcesses processes) throws Exception {
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT, payload BIGINT)"
                + " WITH ('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')", FLIGHT);
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db)
                .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
        var serving = new JdbcPaimonServingCatalog(db, catalog.deployment());
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            // Each batch uses both buckets. Four files per bucket exceed the two-file group grant.
            for (int batch = 0; batch < 4; batch++) appendBatch(sql, batch);
            var before = head(serving);
            verifyAppendRows(sql, db, before, 64);
            java.util.UUID run;
            try (var result = sql.executeQuery("COMPACT " + TABLE)) {
                assertThat(result.next()).isTrue();
                run = java.util.UUID.fromString(result.getString("task_id"));
                assertThat(result.getLong("files_compacted")).isEqualTo(8);
                assertThat(result.getLong("files_produced")).isEqualTo(4);
                assertThat(result.next()).isFalse();
            }
            var rewritten = head(serving);
            assertThat(rewritten.snapshot()).isGreaterThan(before.snapshot());
            assertThat(Published.acceptedSdkSnapshot(db, rewritten).commitKind().name()).isEqualTo("COMPACT");
            verifyPublication(db, before, rewritten, run, 1, 4);
            verifyAppendRows(sql, db, rewritten, 64);
            appendBatch(sql, 4);
            var finalHead = head(serving);
            assertThat(finalHead.snapshot()).isGreaterThan(rewritten.snapshot());
            verifyAppendRows(sql, db, finalHead, 80);
            verifyAppendRows(sql, db, rewritten, 64);
            verifyAppendRows(sql, db, before, 64);
        }
    }

    private static void appendBatch(java.sql.Statement sql, int batch) throws java.sql.SQLException {
        var values = new java.util.StringJoiner(",");
        for (int id = 1; id <= 16; id++) values.add("(" + id + "," + (16 * batch + id) + ")");
        sql.execute("INSERT INTO " + TABLE + " VALUES " + values);
    }

    private static void verifyAppendRows(java.sql.Statement sql, javax.sql.DataSource db,
            PaimonRetainedPublication publication, int expected) throws Exception {
        assertThat(Published.acceptedSdkSnapshot(db, publication).totalRecordCount()).isEqualTo((long) expected);
        var sdk = Published.readAcceptedRows(db, publication).stream()
                .sorted(java.util.Comparator.comparingLong(row -> row.getLong("payload"))).toList();
        assertThat(sdk).hasSize(expected);
        try (var rows = sql.executeQuery("SELECT id, payload FROM " + TABLE + " FOR VERSION AS OF "
                + publication.snapshot() + " ORDER BY payload")) {
            for (int i = 0; i < expected; i++) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong("id")).isEqualTo(i % 16 + 1L).isEqualTo(sdk.get(i).getLong("id"));
                assertThat(rows.getLong("payload")).isEqualTo(i + 1L).isEqualTo(sdk.get(i).getLong("payload"));
            }
            assertThat(rows.next()).isFalse();
        }
    }

    private static void verifyMow(IndependentLocalProcesses processes) throws Exception {
        processes.command(create("lake", ",'write-only'='true','deletion-vectors.enabled'='true',"
                + "'deletion-vectors.merge-on-read'='false'"), FLIGHT);
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db)
                .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
        var serving = new JdbcPaimonServingCatalog(db, catalog.deployment());
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            var expected = new java.util.Random(161).longs(128, 1, Long.MAX_VALUE).toArray();
            var values = new java.util.StringJoiner(",");
            for (int i = 0; i < expected.length; i++) values.add("(" + (i + 1) + "," + expected[i] + ")");
            sql.execute("INSERT INTO " + TABLE + " VALUES " + values);
            var pending = head(serving);
            verifyKeyedStatistics(sql, pending, 0);
            verifySdk(db, pending);
            verifyRows(sql, TABLE, pending.snapshot());
            var first = compactMow(sql, db, serving, pending, 1);
            verifyKeyedStatistics(sql, first, expected.length);
            verifySdk(db, first, expected);
            verifyRows(sql, TABLE, first.snapshot(), expected);
            sql.execute("INSERT INTO " + TABLE + " VALUES (1, 30)");
            var second = head(serving);
            verifyKeyedStatistics(sql, second, expected.length);
            verifySdk(db, second, expected);
            verifyRows(sql, TABLE, second.snapshot(), expected);
            var indexed = compactMow(sql, db, serving, second, 2);
            var updated = expected.clone();
            updated[0] = 30;
            Published.verifyDeletionVector(db, indexed);
            verifyKeyedStatistics(sql, indexed, updated.length);
            verifySdk(db, indexed, updated);
            verifyRows(sql, TABLE, indexed.snapshot(), updated);
            var rewritten = compactMow(sql, db, serving, indexed, 2);
            verifyKeyedStatistics(sql, rewritten, updated.length);
            verifySdk(db, rewritten, updated);
            verifyRows(sql, TABLE, rewritten.snapshot(), updated);
            Published.verifyDeletionVector(db, indexed);
            verifyRows(sql, TABLE, indexed.snapshot(), updated);
            verifySdk(db, first, expected);
            verifyRows(sql, TABLE, first.snapshot(), expected);
            verifyRows(sql, TABLE, pending.snapshot());
        }
    }

    private static void verifyKeyedStatistics(java.sql.Statement sql, PaimonRetainedPublication publication,
            long visible) throws java.sql.SQLException {
        try (var result = sql.executeQuery("ANALYZE TABLE " + TABLE)) {
            assertThat(result.next()).isTrue();
            assertThat(result.getString("version_token"))
                    .isEqualTo(PaimonCompactionAuthority.version(publication).token());
            assertThat(result.getLong("row_count")).isEqualTo(visible);
            assertThat(result.wasNull()).isFalse();
            long bytes = result.getLong("data_size");
            assertThat(result.wasNull()).isFalse();
            if (visible == 0) assertThat(bytes).isZero();
            else assertThat(bytes).isPositive();
            assertThat(result.next()).isFalse();
        }
    }

    private static PaimonRetainedPublication compactMow(java.sql.Statement sql, javax.sql.DataSource db,
            JdbcPaimonServingCatalog serving, PaimonRetainedPublication before, int files) throws Exception {
        try (var receipt = sql.executeQuery("COMPACT " + TABLE)) {
            assertThat(receipt.next()).isTrue();
            var run = java.util.UUID.fromString(receipt.getString("task_id"));
            assertThat(receipt.getLong("files_compacted")).isEqualTo(files);
            long outputs = receipt.getLong("files_produced");
            assertThat(outputs).isPositive();
            assertThat(receipt.next()).isFalse();
            var after = head(serving);
            assertThat(after.snapshot()).isGreaterThan(before.snapshot());
            var snapshot = Published.acceptedSdkSnapshot(db, after);
            assertThat(snapshot.id()).isEqualTo(after.snapshot());
            assertThat(snapshot.commitKind().name()).isEqualTo("COMPACT");
            verifyPublication(db, before, after, run, outputs);
            return after;
        }
    }

    private static String create(String catalogName) {
        return create(catalogName, "");
    }

    private static String create(String catalogName, String options) {
        return "CREATE TABLE " + catalogName + ".db.docs (id BIGINT, payload BIGINT,"
                + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet',"
                + "'manifest.merge-min-count'='1000','bucket'='1'" + options + ")";
    }

    static java.nio.file.Path unqualifiedCreate(IndependentLocalProcesses processes, java.nio.file.Path reports,
            String catalogName) throws Exception {
        java.sql.SQLException refusal;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            refusal = org.junit.jupiter.api.Assertions.assertThrows(java.sql.SQLException.class,
                    () -> sql.execute(create(catalogName)));
            assertThat(refusal.getMessage()).contains("createTable not supported");
        }
        // Private launcher fixture only. This report is never used for production acceptance.
        return java.nio.file.Files.writeString(reports.resolve("unqualified-create.txt"), refusal.getMessage());
    }

    static java.util.UUID verifyRewrite(IndependentLocalProcesses processes, String catalogName, boolean mutations,
            CyclicBarrier ready) throws Exception {
        String table = catalogName + ".db.docs";
        processes.command(create(catalogName), FLIGHT);
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db)
                .getCatalogDescriptor(catalogName).orElseThrow().sourceDeclaration();
        var serving = new JdbcPaimonServingCatalog(db, catalog.deployment());
        processes.command("INSERT INTO " + table + " VALUES (1, 10), (2, 20)", FLIGHT);
        var first = head(serving);
        processes.command("INSERT INTO " + table + " VALUES (1, 30), (3, 40)", FLIGHT);
        var before = head(serving);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            verifyRows(sql, table, before.snapshot(), 30, 20, 40);
            if (mutations) verifyKeyedStatistics(sql, before, -1);
            java.util.UUID run;
            ready.await(60, TimeUnit.SECONDS);
            try (var receipt = sql.executeQuery("COMPACT " + table)) {
                assertThat(receipt.next()).isTrue();
                run = java.util.UUID.fromString(receipt.getString("task_id"));
                assertThat(receipt.getLong("files_compacted")).isEqualTo(2);
                assertThat(receipt.getLong("files_produced")).isEqualTo(1);
                assertThat(receipt.next()).isFalse();
            }
            var after = head(serving);
            assertThat(after.snapshot()).isGreaterThan(before.snapshot());
            var snapshot = Published.acceptedSdkSnapshot(db, after);
            assertThat(snapshot.id()).isEqualTo(after.snapshot());
            assertThat(snapshot.commitKind().name()).isEqualTo("COMPACT");
            assertThat(snapshot.totalRecordCount()).isEqualTo(3);
            verifySdk(db, first, 10, 20);
            verifySdk(db, before, 30, 20, 40);
            verifySdk(db, after, 30, 20, 40);
            verifyRows(sql, table, first.snapshot(), 10, 20);
            verifyRows(sql, table, before.snapshot(), 30, 20, 40);
            verifyRows(sql, table, after.snapshot(), 30, 20, 40);
            verifyPublication(db, before, after, run, 1L);
            if (mutations) {
                verifyKeyedStatistics(sql, after, 3);
                verifyMutations(sql, serving, db, after);
            }
            return run;
        }
    }

    private static PaimonRetainedPublication head(JdbcPaimonServingCatalog serving) {
        var key = new SourceTableKey(ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
        return serving.select(key, OptionalLong.empty()).orElseThrow().publication();
    }

    private static void verifyMutations(java.sql.Statement sql, JdbcPaimonServingCatalog serving,
            javax.sql.DataSource db, PaimonRetainedPublication compacted) throws Exception {
        sql.execute("DELETE FROM " + TABLE + " WHERE id=3");
        var deleted = head(serving);
        assertThat(deleted.snapshot()).isGreaterThan(compacted.snapshot());
        verifyRows(sql, TABLE, deleted.snapshot(), 30, 20);
        verifySdk(db, deleted, 30, 20);
        sql.execute("CREATE TABLE lake.db.changes (id BIGINT, payload BIGINT,"
                + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet','bucket'='1')");
        sql.execute("INSERT INTO lake.db.changes VALUES (2, 50), (3, 60)");
        sql.execute("MERGE INTO " + TABLE + " t USING lake.db.changes s ON t.id = s.id "
                + "WHEN MATCHED THEN UPDATE SET payload = s.payload "
                + "WHEN NOT MATCHED THEN INSERT (id, payload) VALUES (s.id, s.payload)");
        var merged = head(serving);
        assertThat(merged.snapshot()).isGreaterThan(deleted.snapshot());
        verifyRows(sql, TABLE, merged.snapshot(), 30, 50, 60);
        verifySdk(db, merged, 30, 50, 60);
        verifyRows(sql, TABLE, deleted.snapshot(), 30, 20);
        verifyRows(sql, TABLE, compacted.snapshot(), 30, 20, 40);
        org.slf4j.LoggerFactory.getLogger(IndependentPaimonCompactionE2ETest.class).info(
                "Paimon mutations delete={} deleteMembership={} merge={} mergeMembership={}",
                deleted.revision(), deleted.membershipSha256(), merged.revision(), merged.membershipSha256());
    }

    private static void verifyPublication(javax.sql.DataSource db, PaimonRetainedPublication before,
            PaimonRetainedPublication after, java.util.UUID run, long outputs) throws java.sql.SQLException {
        verifyPublication(db, before, after, run, outputs, 1);
    }

    private static void verifyPublication(javax.sql.DataSource db, PaimonRetainedPublication before,
            PaimonRetainedPublication after, java.util.UUID run, long outputs, int groups)
            throws java.sql.SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT a.run_id, i.task_id, i.worker_id, i.drained_at, s.sealed_at, s.output_file_count,
                       s.output_bytes, r.state
                  FROM paimon_compaction_admissions a
                  JOIN table_control_maintenance_run r ON r.run_id=a.run_id
                  JOIN compaction_group_worker_issuances i ON i.run_id=a.run_id
                  JOIN paimon_compaction_stage_executions s ON s.issuance_event=i.issuance_event_id
                       AND s.fingerprint=a.fingerprint
                 WHERE a.parent_fingerprint=?
                """)) {
            statement.setString(1, before.fingerprint());
            try (var rows = statement.executeQuery()) {
                var tasks = new java.util.HashSet<String>();
                while (rows.next()) {
                    assertThat(tasks.add(rows.getString("task_id"))).isTrue();
                    assertThat(rows.getObject("run_id", java.util.UUID.class)).isEqualTo(run);
                    assertThat(rows.getString("state")).isEqualTo("SUCCEEDED");
                    assertThat(rows.getString("worker_id")).isIn("local-worker-1", "local-worker-2");
                    assertThat(rows.getTimestamp("drained_at")).isNotNull();
                    assertThat(rows.getTimestamp("sealed_at")).isNotNull();
                    assertThat(rows.getLong("output_file_count")).isEqualTo(outputs);
                    assertThat(rows.getLong("output_bytes")).isPositive();
                    org.slf4j.LoggerFactory.getLogger(IndependentPaimonCompactionE2ETest.class).info(
                            "Paimon COMPACT run={} task={} worker={} revision={} before={} after={}"
                                    + " request={} membership={}",
                            rows.getString("run_id"), rows.getString("task_id"), rows.getString("worker_id"),
                            after.revision(), before.snapshot(), after.snapshot(), after.requestSha256(),
                            after.membershipSha256());
                }
                assertThat(tasks).hasSize(groups);
            }
        }
    }

    private static void verifySdk(javax.sql.DataSource db, PaimonRetainedPublication publication, long... expected)
            throws Exception {
        var rows = Published.readAcceptedRows(db, publication).stream()
                .sorted(java.util.Comparator.comparingLong(row -> row.getLong("id"))).toList();
        assertThat(rows).hasSize(expected.length);
        for (int i = 0; i < expected.length; i++) {
            assertThat(rows.get(i).getLong("id")).isEqualTo(i + 1L);
            assertThat(rows.get(i).getLong("payload")).isEqualTo(expected[i]);
        }
    }

    private static void verifyRows(java.sql.Statement sql, String table, long snapshot, long... expected)
            throws Exception {
        try (var rows = sql.executeQuery("SELECT id, payload FROM " + table + " FOR VERSION AS OF "
                + snapshot + " ORDER BY id")) {
            for (int index = 0; index < expected.length; index++) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong("id")).isEqualTo(index + 1);
                assertThat(rows.getLong("payload")).isEqualTo(expected[index]);
            }
            assertThat(rows.next()).isFalse();
        }
    }
}
