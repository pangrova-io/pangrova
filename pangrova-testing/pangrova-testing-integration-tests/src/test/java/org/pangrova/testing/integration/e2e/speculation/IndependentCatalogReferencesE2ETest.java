package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.junit.jupiter.api.Test;
import org.pangrova.client.http.CatalogMetadataClient;
import org.pangrova.client.http.CatalogMetadataCursor;
import org.pangrova.client.http.CatalogMetadataRow;
import org.pangrova.client.jdbc.PangrovaConnection;
import org.pangrova.common.client.metadata.MetadataTableIdentifier;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;

@E2ETest
class IndependentCatalogReferencesE2ETest extends ContainerTestBase {
    private static final String TABLE = "spec_catalog.default.version_probe";
    private static final MetadataTableIdentifier ID =
            new MetadataTableIdentifier(List.of("spec_catalog", "default"), "version_probe");
    private static final Duration TIMEOUT = Duration.ofSeconds(50);

    private record Entry(String name, long snapshot) { }

    @Test
    void publicClientsReadExactIcebergReferences() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                processes.startSecondWorker();
                processes.command("CREATE TABLE " + TABLE + " (id BIGINT)", GRPC_TLS);
                processes.command("INSERT INTO " + TABLE + " VALUES (1)", GRPC_TLS);
                long pinned = metadata(processes).currentSnapshot().snapshotId();
                verifyCli(processes, "tags", List.of());
                processes.command("ALTER TABLE " + TABLE + " CREATE TAG pinned_release", GRPC_TLS);
                processes.command("INSERT INTO " + TABLE + " VALUES (2)", GRPC_TLS);
                var created = processes.query("CREATE BRANCH historical ON " + TABLE
                        + " FROM TAG pinned_release", GRPC_TLS);
                assertThat(created.output()).contains("BRANCH CREATED", TABLE, "historical");
                var latest = metadata(processes);
                long current = latest.currentSnapshot().snapshotId();
                assertThat(current).isNotEqualTo(pinned);
                assertThat(latest.refs().get("historical").snapshotId()).isEqualTo(pinned);
                assertThat(latest.refs().get("pinned_release").snapshotId()).isEqualTo(pinned);
                assertThat(latest.currentSnapshot().parentId()).isEqualTo(pinned);
                LoggerFactory.getLogger(getClass()).info("Branch query={} pinned={} current={}",
                        created.queryId(), pinned, current);
                verifyClients(processes, pinned, current);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Catalog diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static TableMetadata metadata(IndependentLocalProcesses processes) throws Exception {
        try (var db = processes.metadataDataSource().getConnection();
             var statement = db.createStatement();
             var rows = statement.executeQuery("SELECT metadata_location FROM iceberg_tables "
                     + "WHERE table_namespace='default' AND table_name='version_probe'")) {
            assertThat(rows.next()).isTrue();
            String location = rows.getString(1);
            assertThat(rows.next()).isFalse();
            Path file = location.startsWith("file:") ? Path.of(URI.create(location)) : Path.of(location);
            assertThat(file.toRealPath().startsWith(processes.warehouse().toRealPath())).isTrue();
            byte[] bytes = Files.readAllBytes(file);
            LoggerFactory.getLogger(IndependentCatalogReferencesE2ETest.class)
                    .info("Iceberg metadata sha256={}", Sha256Digests.sha256Hex(bytes));
            return TableMetadataParser.read(new InMemoryInputFile(location, bytes));
        }
    }

    private static void verifyClients(IndependentLocalProcesses processes, long pinned, long current) throws Exception {
        var tags = List.of(new Entry("pinned_release", pinned));
        var branches = List.of(new Entry("main", current), new Entry("historical", pinned));
        var snapshots = List.of(new Entry(null, pinned), new Entry(null, current));
        try (var client = processes.coordinatorClientBuilder().build();
             var jdbc = processes.openJdbc()) {
            for (CatalogMetadataClient api : List.of(client.catalogMetadata(),
                    jdbc.unwrap(PangrovaConnection.class).catalogMetadata())) {
                verifyRows(api.listTags(ID, TIMEOUT), tags, true);
                verifyRows(api.listBranches(ID, TIMEOUT), branches, true);
                verifyRows(api.listSnapshots(ID, TIMEOUT), snapshots, false);
            }
        }
        verifyCli(processes, "tags", tags);
        verifyCli(processes, "branches", branches);
        verifyCli(processes, "snapshots", snapshots);
        processes.verifyCatalogReferences(pinned, current);
    }

    private static void verifyRows(CatalogMetadataCursor<CatalogMetadataRow> cursor,
            List<Entry> expected, boolean named) {
        try (cursor) {
            var actual = new ArrayList<Entry>();
            while (cursor.next()) {
                var row = cursor.row();
                actual.add(new Entry(named ? (String) row.value("name") : null, (Long) row.value("snapshot_id")));
            }
            assertThat(cursor.awaitDrained().queryId()).isNotBlank();
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private static void verifyCli(IndependentLocalProcesses processes, String action, List<Entry> expected)
            throws Exception {
        Path output = processes.cliReceiptOutput(List.of("--catalog-action", action, "--catalog-name", "spec_catalog",
                "--schema-name", "default", "--table-name", "version_probe"), true);
        var lines = Files.readAllLines(output);
        assertThat(lines).hasSize(expected.size() + 2);
        var mapper = JsonMapperFactory.shared();
        var schema = mapper.readTree(lines.get(0));
        assertThat(schema.required("event").textValue()).isEqualTo("schema");
        var names = new ArrayList<String>();
        for (var column : schema.required("columns")) names.add(column.required("name").textValue());
        assertThat(names).containsOnlyOnce("snapshot_id");
        boolean named = !action.equals("snapshots");
        if (named) assertThat(names).containsOnlyOnce("name");
        var actual = new ArrayList<Entry>();
        for (int i = 1; i < lines.size() - 1; i++) {
            var row = mapper.readTree(lines.get(i));
            assertThat(row.required("event").textValue()).isEqualTo("row");
            var values = row.required("values");
            var id = values.required(names.indexOf("snapshot_id"));
            assertThat(id.isIntegralNumber() && id.canConvertToLong()).isTrue();
            actual.add(new Entry(named ? values.required(names.indexOf("name")).textValue() : null, id.longValue()));
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        var receipt = mapper.readTree(lines.get(lines.size() - 1));
        assertThat(receipt.required("event").textValue()).isEqualTo("complete");
        assertThat(receipt.required("rows").intValue()).isEqualTo(expected.size());
        assertThat(receipt.required("query_id").textValue()).isNotBlank();
    }
}
