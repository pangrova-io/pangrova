package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.client.jdbc.PangrovaStatement;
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
    void directoryUsersManageIndependentRulesOnOneSharedTable() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            processes.enableSecondTenant();
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.startSecondWorker();
                verifyTenantRules(processes);
                verifyNullableCandidates(processes);
                verifyEmptyFirstWrite(processes);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Tenant diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyEmptyFirstWrite(IndependentLocalProcesses processes) throws Exception {
        String name = "quality_empty_" + UUID.randomUUID().toString().replace("-", "");
        String table = "spec_catalog.default." + name;
        processes.command("CREATE TABLE " + table + " (id BIGINT)", ResultProtocol.GRPC_TLS);
        long ruleId;
        UUID tableId;
        try (var connection = processes.openJdbc(); var writer = connection.createStatement()) {
            try (var rule = writer.executeQuery("CREATE DATA QUALITY RULE first_positive ON " + table
                    + " CHECK (id > 0) SEVERITY ERROR")) {
                assertThat(rule.next()).isTrue();
                ruleId = rule.getLong("rule_id");
                tableId = UUID.fromString(rule.getString("table_id"));
            }
            try (var measured = writer.executeQuery("RUN DATA QUALITY CHECK ON " + table)) {
                assertThat(measured.next()).isTrue();
                assertThat(measured.getBoolean("passed")).isTrue();
                assertThat(measured.getLong("total_rows")).isZero();
                assertThat(measured.getString("source_version")).isNull();
                assertThat(measured.getString("rule_sha256")).matches("[a-f0-9]{64}");
                assertThat(measured.getLong("failed_rows")).isZero();
                assertThat(measured.next()).isFalse();
            }
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    writer.execute("INSERT INTO " + table + " VALUES (-1)"))
                    .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Write blocked by quality rules");
            var rejected = execution(writer);
            var first = check(processes, rejected, table, tableId, ruleId, 1, 1);
            writer.execute("INSERT INTO " + table + " VALUES (7)");
            var accepted = execution(writer);
            assertThat(accepted).isNotEqualTo(rejected);
            var second = check(processes, accepted, table, tableId, ruleId, 1, 0);
            assertThat(second.committedRevision()).isGreaterThan(first.committedRevision());
            assertThat(ProcessQualityMeasurements.read(processes, rejected, table, tableId, ruleId)).isEqualTo(first);
        }
        try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
            var source = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
            try (var rows = org.apache.iceberg.data.IcebergGenerics.read(source)
                    .useSnapshot(source.currentSnapshot().snapshotId()).build()) {
                assertThat(rows).extracting(row -> row.get(0, Long.class)).containsExactly(7L);
            }
        }
    }

    /** WARNING allows the exact same rows to be checked again through the committed Native read. */
    private static void verifyNullableCandidates(IndependentLocalProcesses processes) throws Exception {
        String name = "quality_nullable_" + UUID.randomUUID().toString().replace("-", "");
        String table = "spec_catalog.default." + name;
        processes.command("CREATE TABLE " + table + " (id BIGINT, label VARCHAR, enabled BOOLEAN)",
                ResultProtocol.GRPC_TLS);
        processes.command("INSERT INTO " + table + " VALUES (1,'ok',TRUE),(2,'ok',TRUE)", ResultProtocol.GRPC_TLS);
        try (var connection = processes.openJdbc(); var writer = connection.createStatement()) {
            long ruleId;
            UUID tableId;
            try (var rule = writer.executeQuery("CREATE DATA QUALITY RULE nullable_candidate ON " + table
                    + " CHECK (NOT (id <= 0 OR id = 99) AND (id IS NULL OR id > 0)"
                    + " AND label = 'ok' AND enabled IS TRUE) SEVERITY WARNING")) {
                assertThat(rule.next()).isTrue();
                ruleId = rule.getLong("rule_id");
                tableId = UUID.fromString(rule.getString("table_id"));
            }
            writer.execute("INSERT INTO " + table + " VALUES (4,'ok',TRUE),(NULL,'ok',TRUE),(99,'ok',TRUE),"
                    + "(6,'no',TRUE),(7,'ok',FALSE)");
            var measured = check(processes, execution(writer), table, tableId, ruleId, 7, 4);
            assertThat(measured.failedRows()).as("NULL, 99, no, false").isEqualTo(4);
            try (var actual = writer.executeQuery("RUN DATA QUALITY CHECK ON " + table)) {
                assertThat(actual.next()).isTrue();
                assertThat(actual.getLong("rule_id")).isEqualTo(ruleId);
                assertThat(actual.getBoolean("passed")).isFalse();
                assertThat(actual.getLong("total_rows")).isEqualTo(7);
                assertThat(actual.getLong("failed_rows")).isEqualTo(4);
                assertThat(actual.next()).isFalse();
            }
        }
        try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
            var source = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
            try (var rows = org.apache.iceberg.data.IcebergGenerics.read(source)
                    .useSnapshot(source.currentSnapshot().snapshotId()).build()) {
                record PhysicalRow(Long id, String label, Boolean enabled) { }
                assertThat(rows).extracting(row -> new PhysicalRow(row.get(0, Long.class),
                                row.get(1, CharSequence.class).toString(), row.get(2, Boolean.class)))
                        .containsExactlyInAnyOrder(
                                new PhysicalRow(1L, "ok", true), new PhysicalRow(2L, "ok", true),
                                new PhysicalRow(4L, "ok", true), new PhysicalRow(null, "ok", true),
                                new PhysicalRow(99L, "ok", true), new PhysicalRow(6L, "no", true),
                                new PhysicalRow(7L, "ok", false));
            }
        }
    }

    private static void verifyTenantRules(IndependentLocalProcesses processes) throws Exception {
        String name = "quality_shared_" + UUID.randomUUID().toString().replace("-", "");
        String table = "spec_catalog.default." + name;
        processes.command("CREATE TABLE " + table + " (id BIGINT)", ResultProtocol.GRPC_TLS);
        processes.command("INSERT INTO " + table + " VALUES (1)", ResultProtocol.GRPC_TLS);
        String create = "CREATE DATA QUALITY RULE positive ON " + table;
        long localId;
        long peerId;
        UUID tableId;
        var firstOwner = ProcessQualityMeasurements.owner(processes);
        var secondOwner = processes.peerQualityHistory();
        String peerWrite;
        String otherWrite;
        String localWrite;
        long originalVersion;
        try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
            var original = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
            originalVersion = original.currentSnapshot().snapshotId();
        }
        try (var first = processes.openJdbc(); var second = processes.openSecondTenantJdbc();
                var local = first.createStatement(); var peer = second.createStatement()) {
            try (var rule = local.executeQuery(create + " CHECK (id > 0) SEVERITY ERROR")) {
                assertThat(rule.next()).isTrue();
                localId = rule.getLong("rule_id");
                tableId = UUID.fromString(rule.getString("table_id"));
            }
            try (var hidden = peer.executeQuery("SHOW DATA QUALITY RULES ON " + table)) {
                assertThat(hidden.next()).isFalse();
            }
            try (var rule = peer.executeQuery(create + " CHECK (id > 100) SEVERITY ERROR")) {
                assertThat(rule.next()).isTrue();
                peerId = rule.getLong("rule_id");
                assertThat(peerId).isNotEqualTo(localId);
                assertThat(rule.getString("table_id")).isEqualTo(tableId.toString());
            }
            var localDigest = verifyOwnedRule(local, table, localId, true, originalVersion);
            var peerDigest = verifyOwnedRule(peer, table, peerId, false, originalVersion);
            assertThat(peerDigest).isNotEqualTo(localDigest);
            var write = processes.command("INSERT INTO " + table + " VALUES (2)", ResultProtocol.GRPC_TLS);
            localWrite = write.queryId();
            check(processes, localWrite, table, tableId, localId, 2, 0);
            firstOwner.assertHidden(localWrite, table, tableId, peerId);
            secondOwner.assertHidden(localWrite, table, tableId, localId);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> peer.execute("INSERT INTO " + table + " VALUES (3)"))
                    .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Write blocked by quality rules");
            peerWrite = execution(peer);
            var failed = secondOwner.read(peerWrite, table, tableId, peerId);
            assertThat(failed.totalRows()).isEqualTo(2);
            assertThat(failed.failedRows()).isEqualTo(2);
            assertThat(failed.passed()).isFalse();
            firstOwner.assertHidden(peerWrite, table, tableId, peerId);
            try (var writerConnection = processes.openPeerWriterJdbc();
                    var writer = writerConnection.createStatement()) {
                try (var hidden = writer.executeQuery("SHOW DATA QUALITY RULES ON " + table)) {
                    assertThat(hidden.next()).isFalse();
                }
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> writer.execute(
                        "DROP DATA QUALITY RULE positive ON " + table))
                        .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("No matching quality rule");
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> writer.execute(
                        "INSERT INTO " + table + " VALUES (4)"))
                        .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Write blocked by quality rules")
                        .hasMessageNotContaining("positive").hasMessageNotContaining("> 100")
                        .hasMessageNotContaining("rows violate").hasMessageNotContaining("Sample violations");
                otherWrite = execution(writer);
                assertThat(otherWrite).isNotEqualTo(peerWrite);
                secondOwner.assertHidden(otherWrite, table, tableId, peerId);
                firstOwner.assertHidden(otherWrite, table, tableId, peerId);
            }
            try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
                var source = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
                var snapshot = source.currentSnapshot();
                try (var rows = org.apache.iceberg.data.IcebergGenerics.read(source)
                        .useSnapshot(snapshot.snapshotId()).build()) {
                    assertThat(rows).extracting(row -> row.get(0, Long.class)).containsExactlyInAnyOrder(1L, 2L);
                }
                try (var input = source.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                    org.slf4j.LoggerFactory.getLogger(IndependentQualityAdmissionE2ETest.class).info(
                            "event=tenant_rules_verified queryId={} tableId={} local={} peer={} "
                                    + "snapshot={} manifestSha256={}", write.queryId(), tableId, localId, peerId,
                            snapshot.snapshotId(),
                            org.pangrova.common.crypto.Sha256Digests.sha256Hex(input.readAllBytes()));
                }
            }
        }
        // The rule owner cannot read the third writer's object. Verify the two committed-only
        // evaluations in the isolated Coordinator process without publishing the object via HTTP.
        for (var execution : List.of(peerWrite, otherWrite)) {
            assertScope(processes, execution, peerId, "COMMITTED_ONLY", 2, 2);
        }
        var firstRejected = verifyCandidateRejection(processes, name, tableId, localId, "VALUES (9),(-712345)");
        var nextRejected = verifyCandidateRejection(processes, name, tableId, localId,
                "SELECT CAST(9 AS BIGINT) UNION ALL SELECT CAST(-712345 AS BIGINT)");
        assertThat(List.of(localWrite, firstRejected, nextRejected)).doesNotHaveDuplicates();
        verifyRuleRemoval(processes, name, tableId, localId, peerId);
        secondOwner.assertHidden(peerWrite, table, tableId, peerId);
        check(processes, localWrite, table, tableId, localId, 2, 0);
    }

    private static String execution(java.sql.Statement statement) throws Exception {
        return statement.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
    }

    private static ProcessQualityMeasurements.Measurement check(IndependentLocalProcesses processes,
            String execution, String table, UUID tableId, long ruleId, long total, long failed) throws Exception {
        var result = ProcessQualityMeasurements.read(processes, execution, table, tableId, ruleId);
        assertThat(result.totalRows()).isEqualTo(total);
        assertThat(result.failedRows()).isEqualTo(failed);
        assertThat(result.passed()).isEqualTo(failed == 0);
        assertScope(processes, execution, ruleId, "COMMITTED_AND_APPEND", total, failed);
        return result;
    }

    private static void assertScope(IndependentLocalProcesses processes, String execution,
            long ruleId, String scope, long total, long failed) throws Exception {
        String prefix = "event=write_quality_measured queryId=" + execution + " ruleId=" + ruleId + " ";
        var lines = processes.coordinatorLog().lines().filter(line -> line.contains(prefix)).toList();
        assertThat(lines).singleElement().asString().contains(
                prefix + "scope=" + scope + " totalRows=" + total + " failedRows=" + failed)
                .doesNotContain("-712345");
    }

    private static String verifyCandidateRejection(IndependentLocalProcesses processes, String name,
            UUID tableId, long localId, String input) throws Exception {
        String rejected;
        try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl());
                var connection = processes.openJdbc(); var writer = connection.createStatement()) {
            var source = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
            long before = source.currentSnapshot().snapshotId();
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> writer.execute(
                    "INSERT INTO spec_catalog.default." + name + " " + input))
                    .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Write blocked by quality rules")
                    .hasMessageNotContaining("positive").hasMessageNotContaining("-712345");
            rejected = writer.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class)
                    .lastAcceptedSubmission().orElseThrow().queryId();
            source.refresh();
            assertThat(source.currentSnapshot().snapshotId()).isEqualTo(before);
        }
        check(processes, rejected, "spec_catalog.default." + name, tableId, localId, 4, 1);
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT (SELECT count(*) FROM write_commit_journal WHERE query_id=?),
                               (SELECT count(*) FROM write_commit_receipts WHERE query_id=?)
                        """)) {
            query.setString(1, rejected);
            query.setString(2, rejected);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).as("no publication intent").isZero();
                assertThat(rows.getInt(2)).as("no durable receipt").isZero();
            }
        }
        return rejected;
    }

    private static void verifyRuleRemoval(IndependentLocalProcesses processes, String name, UUID tableId,
            long localId, long peerId) throws Exception {
        String table = "spec_catalog.default." + name;
        String dropId;
        String writeId;
        try (var connection = processes.openSecondTenantJdbc(); var peer = connection.createStatement()) {
            try (var dropped = peer.executeQuery("DROP DATA QUALITY RULE positive ON " + table)) {
                assertThat(dropped.next()).isTrue();
                assertThat(dropped.getLong("rule_id")).isEqualTo(peerId);
                assertThat(dropped.next()).isFalse();
            }
            var jdbc = peer.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class);
            dropId = jdbc.lastAcceptedSubmission().orElseThrow().queryId();
            try (var remaining = peer.executeQuery("SHOW DATA QUALITY RULES ON " + table)) {
                assertThat(remaining.next()).isFalse();
            }
            peer.execute("INSERT INTO " + table + " VALUES (5)");
            writeId = jdbc.lastAcceptedSubmission().orElseThrow().queryId();
        }
        try (var connection = processes.openJdbc(); var local = connection.createStatement();
                var rules = local.executeQuery("SHOW DATA QUALITY RULES ON " + table)) {
            assertThat(rules.next()).isTrue();
            assertThat(rules.getLong("rule_id")).isEqualTo(localId);
            assertThat(rules.next()).isFalse();
        }
        processes.peerQualityHistory().assertHidden(writeId, table, tableId, peerId);
        assertThat(processes.coordinatorLog()).doesNotContain(
                "event=write_quality_measured queryId=" + writeId + " ruleId=" + peerId + " ");
        try (var catalog = ProcessInputSnapshot.openCatalog(processes.warehouse(), processes.hostJdbcUrl())) {
            var source = catalog.loadTable(org.apache.iceberg.catalog.TableIdentifier.of("default", name));
            var snapshot = source.currentSnapshot();
            try (var rows = org.apache.iceberg.data.IcebergGenerics.read(source)
                    .useSnapshot(snapshot.snapshotId()).build()) {
                assertThat(rows).extracting(row -> row.get(0, Long.class)).containsExactlyInAnyOrder(1L, 2L, 5L);
            }
            try (var input = source.io().newInputFile(snapshot.manifestListLocation()).newStream()) {
                org.slf4j.LoggerFactory.getLogger(IndependentQualityAdmissionE2ETest.class).info(
                        "event=quality_drop_verified drop={} write={} tableId={} rule={} snapshot={} manifestSha256={}",
                        dropId, writeId, tableId, peerId, snapshot.snapshotId(),
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(input.readAllBytes()));
            }
        }
    }

    private static String verifyOwnedRule(java.sql.Statement statement, String table, long id, boolean passed,
            long version) throws Exception {
        try (var rules = statement.executeQuery("SHOW DATA QUALITY RULES ON " + table)) {
            assertThat(rules.next()).isTrue();
            assertThat(rules.getString("rule_name")).isEqualTo("positive");
            assertThat(rules.getLong("rule_id")).isEqualTo(id);
            assertThat(rules.next()).isFalse();
        }
        try (var results = statement.executeQuery("RUN DATA QUALITY CHECK ON " + table)) {
            assertThat(results.next()).isTrue();
            assertThat(results.getLong("rule_id")).isEqualTo(id);
            assertThat(results.getBoolean("passed")).isEqualTo(passed);
            assertThat(results.getString("source_version")).isEqualTo(Long.toString(version));
            var digest = results.getString("rule_sha256");
            assertThat(digest).matches("[a-f0-9]{64}");
            assertThat(results.next()).isFalse();
            return digest;
        }
    }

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
