package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Checks the durable admission of manual and write-time quality reads on a one-slot tenant. */
@E2ETest
class IndependentQualityAdmissionE2ETest extends ContainerTestBase {
    @Test
    void qualityReadsShareOneChargedExecutionWithoutSharingItsIdentity() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            processes.useSingleQuerySlot();
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.startSecondWorker();
                verifyAdmission(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Quality diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyAdmission(IndependentLocalProcesses processes) throws Exception {
        var tenants = new org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore(
                processes.metadataDataSource());
        var tenant = tenants.getTenant(ProcessSecurityAuthority.TENANT).orElseThrow();
        assertThat(tenant.quota().maxConcurrentQueries()).isOne();
        String name = "quality_slot_" + UUID.randomUUID().toString().replace("-", "");
        String table = "spec_catalog.default." + name;
        processes.command("CREATE TABLE " + table + " (id BIGINT)", ResultProtocol.GRPC_TLS);
        processes.command("INSERT INTO " + table + " VALUES (7),(-1)", ResultProtocol.GRPC_TLS);
        observeReadAdmissions(processes);
        String manual;
        long ruleId;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            try (var rule = sql.executeQuery("CREATE DATA QUALITY RULE positive ON " + table
                    + " CHECK (id > 0) SEVERITY WARNING")) {
                assertThat(rule.next()).isTrue();
                ruleId = rule.getLong("rule_id");
            }
            try (var results = sql.executeQuery("RUN DATA QUALITY CHECK ON " + table)) {
                assertThat(results.next()).isTrue();
                assertThat(results.getLong("rule_id")).isEqualTo(ruleId);
                assertThat(results.getLong("total_rows")).isEqualTo(2);
                assertThat(results.getLong("failed_rows")).isOne();
                assertThat(results.getBoolean("passed")).isFalse();
                assertThat(results.next()).isFalse();
            }
            manual = sql.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow().queryId();
        }
        awaitRetirement(processes);
        var write = processes.command("INSERT INTO " + table + " VALUES (8)", ResultProtocol.GRPC_TLS);
        awaitRetirement(processes);
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT parent_id, count(DISTINCT child_id), min(active_count), max(active_count),
                               bool_and(exact_owner) FROM quality_admissions GROUP BY parent_id
                        """); var rows = query.executeQuery()) {
            List<String> parents = new ArrayList<>();
            while (rows.next()) {
                parents.add(rows.getString(1));
                assertThat(rows.getInt(2)).as("distinct counts and samples").isEqualTo(2);
                assertThat(rows.getInt(3)).isOne();
                assertThat(rows.getInt(4)).isOne();
                assertThat(rows.getBoolean(5)).isTrue();
            }
            assertThat(parents).containsExactlyInAnyOrder(manual, write.queryId());
        }
        try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
            var source = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
            var snapshot = source.currentSnapshot();
            try (var rows = org.apache.iceberg.data.IcebergGenerics.read(source)
                    .useSnapshot(snapshot.snapshotId()).build()) {
                assertThat(rows).extracting(row -> row.get(0, Long.class)).containsExactlyInAnyOrder(7L, -1L, 8L);
            }
            try (var input = source.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                org.slf4j.LoggerFactory.getLogger(IndependentQualityAdmissionE2ETest.class).info(
                        "event=single_slot_quality_verified manual={} write={} ruleId={} snapshot={} manifestSha256={}",
                        manual, write.queryId(), ruleId, snapshot.snapshotId(),
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(input.readAllBytes()));
            }
        }
    }

    private static void awaitRetirement(IndependentLocalProcesses processes) {
        org.awaitility.Awaitility.await().atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> assertThat(processes.activeTenantReservations()).isZero());
    }

    private static void observeReadAdmissions(IndependentLocalProcesses processes) throws Exception {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE quality_admissions(parent_id text, child_id text, active_count int, exact_owner boolean);
                    CREATE FUNCTION observe_quality_reader() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        INSERT INTO quality_admissions
                        SELECT a.execution_id, NEW.execution_id, s.active_count,
                               a.fencing_token=NEW.quality_parent_token AND a.owner_id=NEW.owner_id
                               AND a.owner_incarnation=NEW.owner_incarnation AND q.execution_bound
                        FROM execution_anchor a JOIN tenant_concurrency_queries q ON q.query_id=a.execution_id
                        JOIN tenant_concurrency_slots s USING (tenant_id)
                        WHERE a.execution_id=NEW.quality_parent_id;
                        RETURN NEW;
                    END;
                    $$;
                    CREATE TRIGGER observe_quality_reader AFTER INSERT ON execution_anchor
                    FOR EACH ROW WHEN (NEW.quality_parent_id IS NOT NULL) EXECUTE FUNCTION observe_quality_reader()
                    """);
        }
    }
}
