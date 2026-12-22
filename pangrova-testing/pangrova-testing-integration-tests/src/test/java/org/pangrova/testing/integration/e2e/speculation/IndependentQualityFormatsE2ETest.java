package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.client.jdbc.PangrovaStatement;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Verifies committed-row checks, persisted measurements and blocked publication using independent SDK reads. */
@E2ETest
class IndependentQualityFormatsE2ETest extends ContainerTestBase {
    @TempDir
    Path oracle;

    private static final String TABLE = "spec_catalog.default.quality_scores";
    private static final Map<Long, Long> SCORES = Map.of(1L, 15L, 2L, -10L);

    @ParameterizedTest
    @ValueSource(strings = {"paimon", "lance"})
    void qualityRulesReadTheRealFormatAndVetoPublication(String format) throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.command("CREATE CATALOG spec_catalog WITH ('connector'='" + format + "', 'warehouse'='"
                        + processes.warehouse().toString().replace("'", "''") + "')", ResultProtocol.GRPC_TLS);
                processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", ResultProtocol.GRPC_TLS);
                processes.startSecondWorker();
                verifyQuality(processes, format);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Quality diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private void verifyQuality(IndependentLocalProcesses processes, String format) throws Exception {
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT, score BIGINT, payload BIGINT)",
                ResultProtocol.GRPC_TLS);
        var seed = processes.command("INSERT INTO " + TABLE + " VALUES (1, 15, 100), (2, -10, 100)",
                ResultProtocol.GRPC_TLS);
        long ruleId;
        UUID tableId;
        String manual;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            try (var rule = sql.executeQuery("CREATE DATA QUALITY RULE positive ON " + TABLE
                    + " CHECK (score > 0) SEVERITY ERROR")) {
                assertThat(rule.next()).isTrue();
                ruleId = rule.getLong("rule_id");
                tableId = UUID.fromString(rule.getString("table_id"));
            }
            try (var rows = sql.executeQuery("RUN DATA QUALITY CHECK ON " + TABLE)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong("rule_id")).isEqualTo(ruleId);
                assertThat(rows.getLong("total_rows")).isEqualTo(2);
                assertThat(rows.getLong("failed_rows")).isOne();
                assertThat(rows.getBoolean("passed")).isFalse();
                assertThat(rows.next()).isFalse();
            }
            manual = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow().queryId();
            assertThatThrownBy(() -> sql.execute("INSERT INTO " + TABLE + " VALUES (3, 20, 100)"))
                    .isInstanceOf(SQLException.class).hasMessageContaining("GOVERNANCE-0002")
                    .hasMessageContaining("Write blocked by quality rules").hasMessageNotContaining("positive");
        }
        try (var connection = processes.metadataDataSource().getConnection();
                var sql = connection.prepareStatement("""
                        SELECT count(*), bool_and(NOT passed AND total_rows=2 AND failed_rows=1)
                        FROM quality_check_results WHERE table_id=? AND rule_id=?
                        """)) {
            sql.setObject(1, tableId);
            sql.setLong(2, ruleId);
            try (var rows = sql.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).as("manual and write-time checks").isEqualTo(2);
                assertThat(rows.getBoolean(2)).isTrue();
            }
        }
        var snapshot = format.equals("paimon") ? paimon(processes) : lance(processes);
        LoggerFactory.getLogger(IndependentQualityFormatsE2ETest.class).info(
                "event=quality_format_verified format={} seed={} manual={} tableId={} ruleId={} snapshot={} sha256={}",
                format, seed.queryId(), manual, tableId, ruleId, snapshot.version(), snapshot.digest());
    }

    private record Snapshot(long version, String digest) {}

    private static Snapshot paimon(IndependentLocalProcesses processes) throws Exception {
        var options = new Options();
        options.setString("warehouse", processes.warehouse().toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var table = (FileStoreTable) catalog.getTable(Identifier.create("default", "quality_scores"));
            long version = table.latestSnapshot().orElseThrow().id();
            var builder = table.newReadBuilder();
            var scores = new HashMap<Long, Long>();
            try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) {
                    var row = rows.next();
                    assertThat(row.getLong(2)).isEqualTo(100L);
                    assertThat(scores.put(row.getLong(0), row.getLong(1))).isNull();
                }
            }
            assertThat(scores).isEqualTo(SCORES);
            try (var input = table.fileIO().newInputStream(table.snapshotManager().snapshotPath(version))) {
                return new Snapshot(version, Sha256Digests.sha256Hex(input.readAllBytes()));
            }
        }
    }

    private Snapshot lance(IndependentLocalProcesses processes) throws Exception {
        try (var connection = processes.metadataDataSource().getConnection();
                var sql = connection.createStatement();
                var rows = sql.executeQuery("""
                        SELECT h.dataset_uri,h.visible_version,p.manifest_relative_path,encode(p.manifest_sha256,'hex')
                        FROM managed_source_heads h JOIN managed_source_publications p
                          ON h.table_id=p.table_id AND h.dataset_uri=p.dataset_uri AND h.tenant_id=p.tenant_id
                          AND h.visible_version=p.published_version
                        WHERE h.catalog_name='spec_catalog' AND h.schema_name='default'
                          AND h.table_name='quality_scores' AND p.state='ACCEPTED'
                        """)) {
            assertThat(rows.next()).isTrue();
            String location = rows.getString(1);
            Path root = location.startsWith("file:") ? Path.of(URI.create(location)) : Path.of(location);
            long version = rows.getLong(2);
            assertThat(root.toRealPath().startsWith(processes.warehouse().toRealPath())).isTrue();
            String relative = rows.getString(3);
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.requireRelativePath(relative);
            byte[] manifest = Files.readAllBytes(root.resolve(relative));
            String digest = Sha256Digests.sha256Hex(manifest);
            assertThat(digest).isEqualTo(rows.getString(4));
            assertThat(rows.next()).isFalse();
            // Give the independent SDK its own version lookup without publishing into the source warehouse.
            Path lookup = oracle.resolve(PublishedLanceSchemaOracle.sdkManifestPath(version));
            Files.createDirectories(lookup.getParent());
            Files.write(lookup, manifest);
            for (String folder : java.util.List.of("data", "_transactions")) {
                Path destination = Files.createDirectory(oracle.resolve(folder));
                try (var files = Files.list(root.resolve(folder))) {
                    for (Path file : files.toList()) {
                        Files.copy(file, destination.resolve(file.getFileName()));
                    }
                }
            }
            LanceBtreeRowsOracle.read(oracle, version, SCORES);
            return new Snapshot(version, digest);
        }
    }
}
