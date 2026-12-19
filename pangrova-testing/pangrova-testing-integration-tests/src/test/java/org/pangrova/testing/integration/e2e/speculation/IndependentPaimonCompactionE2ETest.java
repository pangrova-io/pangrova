package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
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
        try (var minio = IndependentPaimonDatasetSnapshotE2ETest.minioFixture();
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentPaimonDatasetSnapshotE2ETest.startVersionedMinio(minio);
            try {
                processes.allowCatalog("lake", "db");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                IndependentPaimonDatasetSnapshotE2ETest.declarePaimonCatalog(processes, endpoint);
                var report = unqualifiedCreate(processes, reports, "lake");
                processes.enrollPaimonCompaction("lake", report);
                verifyRewrite(processes, "lake", true, new CyclicBarrier(1));
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Paimon COMPACT diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static String create(String catalogName) {
        return "CREATE TABLE " + catalogName + ".db.docs (id BIGINT, payload BIGINT,"
                + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet',"
                + "'manifest.merge-min-count'='1000','bucket'='1')";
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
            verifyPublication(db, before, after, run);
            if (mutations) verifyMutations(sql, serving, db, after);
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
            PaimonRetainedPublication after, java.util.UUID run) throws java.sql.SQLException {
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
                assertThat(rows.next()).isTrue();
                assertThat(rows.getObject("run_id", java.util.UUID.class)).isEqualTo(run);
                assertThat(rows.getString("state")).isEqualTo("SUCCEEDED");
                assertThat(rows.getString("worker_id")).isIn("local-worker-1", "local-worker-2");
                assertThat(rows.getTimestamp("drained_at")).isNotNull();
                assertThat(rows.getTimestamp("sealed_at")).isNotNull();
                assertThat(rows.getLong("output_file_count")).isOne();
                assertThat(rows.getLong("output_bytes")).isPositive();
                org.slf4j.LoggerFactory.getLogger(IndependentPaimonCompactionE2ETest.class).info(
                        "Paimon COMPACT run={} task={} worker={} revision={} before={} after={} request={} membership={}",
                        rows.getString("run_id"), rows.getString("task_id"), rows.getString("worker_id"),
                        after.revision(), before.snapshot(), after.snapshot(), after.requestSha256(),
                        after.membershipSha256());
                assertThat(rows.next()).isFalse();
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
