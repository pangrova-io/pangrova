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
        String digest;
        try (var connection = processes.openJdbc(); var writer = connection.createStatement()) {
            try (var rule = writer.executeQuery("CREATE DATA QUALITY RULE first_positive ON " + table
                    + " CHECK (id > 0) SEVERITY ERROR")) {
                assertThat(rule.next()).isTrue();
                ruleId = rule.getLong("rule_id");
            }
            try (var measured = writer.executeQuery("RUN DATA QUALITY CHECK ON " + table)) {
                assertThat(measured.next()).isTrue();
                assertThat(measured.getBoolean("passed")).isTrue();
                assertThat(measured.getLong("total_rows")).isZero();
                assertThat(measured.getString("source_version")).isNull();
                digest = measured.getString("rule_sha256");
                assertThat(digest).matches("[a-f0-9]{64}");
            }
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    writer.execute("INSERT INTO " + table + " VALUES (-1)"))
                    .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Write blocked by quality rules");
            writer.execute("INSERT INTO " + table + " VALUES (7)");
        }
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT total_rows, failed_rows, includes_append FROM quality_check_results
                        WHERE rule_id=? AND rule_sha256=? AND source_snapshots='{}'::jsonb ORDER BY result_id
                        """)) {
            query.setLong(1, ruleId);
            query.setString(2, digest);
            try (var rows = query.executeQuery()) {
                for (int index = 0; index < 3; index++) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isEqualTo(index == 0 ? 0 : 1);
                    assertThat(rows.getLong(2)).isEqualTo(index == 1 ? 1 : 0);
                    assertThat(rows.getBoolean(3)).isEqualTo(index != 0);
                }
                assertThat(rows.next()).isFalse();
            }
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
            try (var control = processes.metadataDataSource().getConnection();
                    var statement = control.prepareStatement("""
                            SELECT passed,total_rows,failed_rows,error_message,includes_append
                            FROM quality_check_results WHERE table_id=? AND rule_id=?
                            """)) {
                statement.setObject(1, tableId);
                statement.setLong(2, ruleId);
                try (var result = statement.executeQuery()) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getBoolean("passed")).isFalse();
                    assertThat(result.getLong("total_rows")).isEqualTo(7);
                    assertThat(result.getLong("failed_rows")).as("NULL, 99, no, false").isEqualTo(4);
                    assertThat(result.getString("error_message")).startsWith("scope=COMMITTED_AND_APPEND");
                    assertThat(result.getBoolean("includes_append")).isTrue();
                    assertThat(result.next()).isFalse();
                }
            }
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
        String peerDigest;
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
            peerDigest = verifyOwnedRule(peer, table, peerId, false, originalVersion);
            assertThat(peerDigest).isNotEqualTo(localDigest);
            var write = processes.command("INSERT INTO " + table + " VALUES (2)", ResultProtocol.GRPC_TLS);
            org.assertj.core.api.Assertions.assertThatThrownBy(() -> peer.execute("INSERT INTO " + table + " VALUES (3)"))
                    .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("Write blocked by quality rules");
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
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT r.execution_tenant, r.rule_id, count(*), bool_and(c.passed), bool_or(c.passed)
                        FROM quality_rules r JOIN quality_check_results c USING (table_id, rule_id)
                        WHERE r.table_id=? GROUP BY r.execution_tenant, r.rule_id
                        """)) {
            query.setObject(1, tableId);
            var owners = new java.util.HashMap<String, Long>();
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    owners.put(rows.getString(1), rows.getLong(2));
                    assertThat(rows.getLong(3)).as("manual and write-time checks")
                            .isEqualTo(rows.getLong(2) == localId ? 2 : 3);
                    assertThat(rows.getBoolean(4)).isEqualTo(rows.getLong(2) == localId);
                    assertThat(rows.getBoolean(5)).isEqualTo(rows.getLong(2) == localId);
                }
            }
            assertThat(owners).containsExactlyInAnyOrderEntriesOf(java.util.Map.of(
                    ProcessSecurityAuthority.TENANT, localId, ProcessSecurityAuthority.SECOND_TENANT, peerId));
        }
        verifyCandidateRejection(processes, name, tableId, localId, "VALUES (9),(-712345)", 1);
        verifyCandidateRejection(processes, name, tableId, localId,
                "SELECT CAST(9 AS BIGINT) UNION ALL SELECT CAST(-712345 AS BIGINT)", 2);
        verifyRuleRemoval(processes, name, tableId, localId, peerId);
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT rule_sha256, encode(sha256(convert_to(rule_definition,'UTF8')),'hex'),
                               rule_definition::jsonb->'executionIdentity'->>'tenantId',
                               rule_definition::jsonb->>'checkExpression', source_snapshots -> ? ->> 'identity',
                               includes_append
                        FROM quality_check_results WHERE table_id=? AND rule_id=? ORDER BY result_id
                        """)) {
            query.setString(1, table);
            query.setObject(2, tableId);
            query.setLong(3, peerId);
            try (var rows = query.executeQuery()) {
                for (int check = 0; check < 3; check++) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString(1)).isEqualTo(peerDigest);
                    assertThat(rows.getString(2)).isEqualTo(peerDigest);
                    assertThat(rows.getString(3)).isEqualTo(ProcessSecurityAuthority.SECOND_TENANT);
                    assertThat(rows.getString(4)).contains("100");
                    if (check == 0) assertThat(rows.getString(5)).isEqualTo(Long.toString(originalVersion));
                    else assertThat(rows.getString(5)).isNotBlank().isNotEqualTo(Long.toString(originalVersion));
                    assertThat(rows.getObject(6)).isEqualTo(false);
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void verifyCandidateRejection(IndependentLocalProcesses processes, String name,
            UUID tableId, long localId, String input, int expectedRejections) throws Exception {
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
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT count(*) FILTER (WHERE passed AND total_rows=2 AND failed_rows=0),
                               count(*) FILTER (WHERE NOT passed AND total_rows=4 AND failed_rows=1),
                               (SELECT count(*) FROM write_commit_journal WHERE query_id=?),
                               (SELECT count(*) FROM write_commit_receipts WHERE query_id=?)
                        FROM quality_check_results WHERE table_id=? AND rule_id=?
                          AND error_message LIKE 'scope=COMMITTED_AND_APPEND%'
                          AND error_message NOT LIKE '%-712345%'
                        """)) {
            query.setString(1, rejected);
            query.setString(2, rejected);
            query.setObject(3, tableId);
            query.setLong(4, localId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).as("positive candidate checked").isOne();
                assertThat(rows.getInt(2)).as("one violation in each pair").isEqualTo(expectedRejections);
                assertThat(rows.getInt(3)).as("no publication intent").isZero();
                assertThat(rows.getInt(4)).as("no durable receipt").isZero();
            }
        }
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
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT (SELECT count(*) FROM quality_check_results WHERE table_id=? AND rule_id=?),
                               (SELECT count(*) FROM quality_rules WHERE table_id=? AND rule_id=?),
                               (SELECT count(*) FROM quality_rules WHERE table_id=? AND rule_id=?)
                        """)) {
            query.setObject(1, tableId);
            query.setLong(2, peerId);
            query.setObject(3, tableId);
            query.setLong(4, peerId);
            query.setObject(5, tableId);
            query.setLong(6, localId);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getInt(1)).as("previous checks retained").isEqualTo(3);
                assertThat(rows.getInt(2)).as("retired peer rule").isZero();
                assertThat(rows.getInt(3)).as("other tenant rule").isOne();
            }
        }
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
