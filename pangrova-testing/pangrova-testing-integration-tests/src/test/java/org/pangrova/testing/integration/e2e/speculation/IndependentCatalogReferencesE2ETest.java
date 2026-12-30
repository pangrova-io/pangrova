package org.pangrova.testing.integration.e2e.speculation;

import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.inmemory.InMemoryInputFile;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.FileSystemCatalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.services.s3.S3Client;
import org.pangrova.client.http.CatalogMetadataClient;
import org.pangrova.client.http.CatalogMetadataCursor;
import org.pangrova.client.http.CatalogMetadataRow;
import org.pangrova.client.jdbc.PangrovaConnection;
import org.pangrova.client.jdbc.PangrovaStatement;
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
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;

@E2ETest
class IndependentCatalogReferencesE2ETest extends ContainerTestBase {
    private static final String TABLE = "spec_catalog.default.version_probe";
    private static final MetadataTableIdentifier ID =
            new MetadataTableIdentifier(List.of("spec_catalog", "default"), "version_probe");
    private static final Duration TIMEOUT = Duration.ofSeconds(50);

    private record Entry(String name, Long snapshot) { }

    @Test
    void publicClientsReadPaimonReferencesAndPinnedRows() throws Exception {
        try (var processes = new IndependentLocalProcesses()) {
            try {
                processes.startCoordinatorAndFirstWorker();
                var warehouse = processes.warehouse().toString();
                processes.command("CREATE CATALOG spec_catalog WITH ('connector'='paimon', 'warehouse'='"
                        + warehouse.replace("'", "''") + "')", GRPC_TLS);
                processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", GRPC_TLS);
                processes.startSecondWorker();
                try (var sdk = new FileSystemCatalog(new LocalFileIO(), new org.apache.paimon.fs.Path(warehouse))) {
                    verifyPaimon(processes, sdk);
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Paimon diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyPaimon(IndependentLocalProcesses processes, FileSystemCatalog sdk) throws Exception {
        var id = Identifier.create("default", "version_probe");
        processes.command("CREATE TABLE " + TABLE + " (id BIGINT) WITH ('file.format'='parquet')", GRPC_TLS);
        processes.command("INSERT INTO " + TABLE + " VALUES (1)", GRPC_TLS);
        var pinned = ((FileStoreTable) sdk.getTable(id)).latestSnapshot().orElseThrow();
        referenceAction(processes, "CREATE TAG pinned_release ON " + TABLE, "TAG CREATED");
        processes.command("INSERT INTO " + TABLE + " VALUES (2)", GRPC_TLS);
        referenceAction(processes, "CREATE BRANCH historical ON " + TABLE + " FROM TAG pinned_release",
                "BRANCH CREATED");
        var table = (FileStoreTable) sdk.getTable(id);
        var current = table.latestSnapshot().orElseThrow();
        assertThat(current.id()).isGreaterThan(pinned.id());
        assertThat(table.tagManager().getOrThrow("pinned_release").trimToSnapshot()).isEqualTo(pinned);
        var branch = table.switchToBranch("historical");
        assertThat(branch.latestSnapshot().orElseThrow()).isEqualTo(pinned);
        assertThat(table.branchManager().branches()).containsExactly("historical");
        LoggerFactory.getLogger(IndependentCatalogReferencesE2ETest.class)
                .info("Paimon table={} pinned={} uuid={} current={} uuid={}",
                        table.uuid(), pinned.id(), pinned.uuid(), current.id(), current.uuid());
        var first = sdkRows(branch, pinned);
        var latest = sdkRows(table, current);
        assertThat(first).containsExactly(1L);
        assertThat(latest).containsExactlyInAnyOrder(1L, 2L);
        verifyPaimonClients(processes, pinned.id(), current.id());
        readIds(processes, " VERSION AS OF TAG 'pinned_release'", first);
        readIds(processes, "", latest);
        referenceAction(processes, "DROP BRANCH historical ON " + TABLE, "BRANCH DROPPED");
        assertThat(table.branchManager().branchExists("historical")).isFalse();
        assertThat(table.tagManager().getOrThrow("pinned_release").trimToSnapshot()).isEqualTo(pinned);
        referenceAction(processes, "DROP TAG pinned_release ON " + TABLE, "TAG DROPPED");
        assertThat(table.tagManager().get("pinned_release")).isEmpty();
        try (var client = processes.coordinatorClientBuilder().build()) {
            verifyRows(client.catalogMetadata().listTags(ID, TIMEOUT), List.of(), "tag_name");
            verifyRows(client.catalogMetadata().listBranches(ID, TIMEOUT), List.of(), "branch_name");
        }
        readIds(processes, " FOR VERSION AS OF " + pinned.id(), first);
        assertThat(table.latestSnapshot().orElseThrow()).isEqualTo(current);
    }

    private static void referenceAction(IndependentLocalProcesses processes, String sql, String action)
            throws Exception {
        var result = processes.query(sql, GRPC_TLS);
        assertThat(result.output()).contains(action, TABLE);
        requireAudit(processes, result.queryId());
    }

    private static void requireAudit(IndependentLocalProcesses processes, String queryId) {
        Awaitility.await("authenticated terminal audit " + queryId).atMost(Duration.ofSeconds(15))
                .until(() -> processes.hasAttributedQueryAudit(queryId));
    }

    private static List<Long> sdkRows(FileStoreTable table, Snapshot snapshot) throws Exception {
        var rows = new ArrayList<Long>();
        var reader = table.newReadBuilder().newRead();
        for (var split : table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.ALL).read().dataSplits()) {
            assertThat(split.snapshotId()).isEqualTo(snapshot.id());
            try (var input = reader.createReader(split).toCloseableIterator()) {
                while (input.hasNext()) rows.add(input.next().getLong(0));
            }
        }
        return rows;
    }

    private static void readIds(IndependentLocalProcesses processes, String version, List<Long> expected)
            throws Exception {
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            var actual = new ArrayList<Long>();
            try (var rows = sql.executeQuery("SELECT id FROM " + TABLE + version)) {
                while (rows.next()) actual.add(rows.getLong("id"));
            }
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
            var submission = sql.unwrap(PangrovaStatement.class).lastAcceptedSubmission().orElseThrow();
            requireAudit(processes, submission.queryId());
        }
    }

    private static void verifyPaimonClients(IndependentLocalProcesses processes, long pinned, long current)
            throws Exception {
        var tags = List.of(new Entry("pinned_release", pinned));
        var branches = List.of(new Entry("historical", null));
        var snapshots = List.of(new Entry(null, pinned), new Entry(null, current));
        try (var client = processes.coordinatorClientBuilder().build(); var jdbc = processes.openJdbc()) {
            for (CatalogMetadataClient api : List.of(client.catalogMetadata(),
                    jdbc.unwrap(PangrovaConnection.class).catalogMetadata())) {
                try (var tables = api.listTables(List.of("spec_catalog"), "default", "version_probe", TIMEOUT)) {
                    assertThat(tables.next()).isTrue();
                    assertThat(tables.row()).isEqualTo(ID);
                    assertThat(tables.next()).isFalse();
                    assertThat(tables.complete()).isTrue();
                }
                verifyRows(api.listTags(ID, TIMEOUT), tags, "tag_name");
                verifyRows(api.listBranches(ID, TIMEOUT), branches, "branch_name");
                verifyRows(api.listSnapshots(ID, TIMEOUT), snapshots, null);
            }
        }
        verifyCli(processes, "tags", tags, "tag_name");
        verifyCli(processes, "branches", branches, "branch_name");
        verifyCli(processes, "snapshots", snapshots);
        processes.verifyCatalogReferences(pinned, current);
    }

    @Test
    void publicClientsReadExactIcebergReferences() throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = IndependentLancePartitionDatasetE2ETest.versionedBucket(objects);
            try (var s3 = IndependentLancePartitionDatasetE2ETest.client(endpoint)) {
                processes.allowCatalog("spec_catalog", "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                IndependentIcebergWriteE2ETest.declareCatalog(processes, endpoint, "spec_catalog", "owned-references");
                processes.command("CREATE SCHEMA IF NOT EXISTS spec_catalog.default", GRPC_TLS);
                processes.command("CREATE TABLE " + TABLE + " (id BIGINT)", GRPC_TLS);
                processes.command("INSERT INTO " + TABLE + " VALUES (1)", GRPC_TLS);
                long pinned = metadata(processes, s3).currentSnapshot().snapshotId();
                verifyCli(processes, "tags", List.of());
                processes.command("ALTER TABLE " + TABLE + " CREATE TAG pinned_release", GRPC_TLS);
                processes.command("INSERT INTO " + TABLE + " VALUES (2)", GRPC_TLS);
                var created = processes.query("CREATE BRANCH historical ON " + TABLE
                        + " FROM TAG pinned_release", GRPC_TLS);
                assertThat(created.output()).contains("BRANCH CREATED", TABLE, "historical");
                var latest = metadata(processes, s3);
                long current = latest.currentSnapshot().snapshotId();
                assertThat(current).isNotEqualTo(pinned);
                assertThat(latest.refs().get("historical").snapshotId()).isEqualTo(pinned);
                assertThat(latest.refs().get("pinned_release").snapshotId()).isEqualTo(pinned);
                assertThat(latest.currentSnapshot().parentId()).isEqualTo(pinned);
                LoggerFactory.getLogger(getClass()).info("Branch query={} pinned={} current={}",
                        created.queryId(), pinned, current);
                verifyClients(processes, pinned, current);
                verifySnapshotRetention(processes, s3, latest);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Catalog diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void independentReferenceDdlPreservesObservedAndLinkedIcebergHistory() throws Exception {
        try (var processes = new IndependentLocalProcesses(); var sdk = new JdbcCatalog()) {
            processes.enforceExternalOwnership();
            processes.startCoordinatorAndFirstWorker();
            processes.createSourceCatalog();
            initializeExternalCatalog(sdk, processes);
            var name = org.apache.iceberg.catalog.TableIdentifier.of("default", "foreign_history");
            var table = sdk.createTable(name, new org.apache.iceberg.Schema(
                    org.apache.iceberg.types.Types.NestedField.optional(1, "id",
                            org.apache.iceberg.types.Types.LongType.get())));
            table.newAppend().commit();
            long original = table.currentSnapshot().snapshotId();
            table.manageSnapshots().createBranch("external_branch", original)
                    .createTag("external_tag", original).commit();
            String target = "spec_catalog.default.foreign_history";
            try (var connection = processes.openJdbc(); var statement = connection.createStatement()) {
                for (String mode : List.of("OBSERVED", "LINKED")) {
                    if (mode.equals("LINKED")) statement.execute("ALTER TABLE " + target + " ADOPT");
                    for (String action : List.of("DROP BRANCH external_branch", "DROP TAG external_tag")) {
                        org.assertj.core.api.Assertions.assertThatThrownBy(
                                () -> statement.execute(action + " ON " + target))
                                .isInstanceOf(java.sql.SQLException.class).hasMessageContaining(mode);
                    }
                    table.refresh();
                    assertThat(table.refs().get("external_branch").snapshotId()).isEqualTo(original);
                    assertThat(table.refs().get("external_tag").snapshotId()).isEqualTo(original);
                    assertThat(table.currentSnapshot().snapshotId()).isEqualTo(original);
                }
                statement.execute("ALTER TABLE " + target + " UNLINK");
            }
            assertThat(sdk.loadTable(name).refs()).containsKeys("external_branch", "external_tag");
        }
    }

    private static void verifySnapshotRetention(IndependentLocalProcesses processes, S3Client s3, TableMetadata before)
            throws Exception {
        try (var jdbc = processes.openJdbc(); var statement = jdbc.createStatement()) {
            long cutoff = System.currentTimeMillis() - Duration.ofDays(30).toMillis();
            for (boolean dryRun : List.of(true, false)) {
                String call = "CALL spec_catalog.expire_snapshots('default.version_probe', 20, "
                        + cutoff + ", " + dryRun + ")";
                try (var rows = statement.executeQuery(call)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getString("dry_run")).isEqualTo(Boolean.toString(dryRun));
                    assertThat(rows.getString("cleanup_mode")).isEqualTo("METADATA_ONLY");
                    assertThat(rows.getLong("expired_snapshots")).isZero();
                    assertThat(rows.getLong("deleted_file_count")).isZero();
                    assertThat(rows.next()).isFalse();
                }
                var after = metadata(processes, s3);
                assertThat(after.uuid()).isEqualTo(before.uuid());
                assertThat(after.refs()).isEqualTo(before.refs());
                assertThat(after.snapshots()).extracting(org.apache.iceberg.Snapshot::snapshotId)
                        .containsExactlyElementsOf(before.snapshots().stream()
                                .map(org.apache.iceberg.Snapshot::snapshotId).toList());
            }
        }
    }

    private static void initializeExternalCatalog(JdbcCatalog sdk, IndependentLocalProcesses processes) {
        sdk.initialize("spec_catalog", Map.of("uri", processes.hostJdbcUrl(), "jdbc.user", "pangrova",
                "jdbc.password", "pangrova_test", "jdbc.schema-version", "V1",
                "warehouse", processes.warehouse().toString()));
    }

    private static TableMetadata metadata(IndependentLocalProcesses processes, S3Client s3) throws Exception {
        var access = processes.stageAuthority();
        var head = access.meta().iceberg(access.coordinator(), "spec_catalog", "default", "version_probe");
        assertThat(head.deployment()).isEqualTo(processes.sourceDeclaration("spec_catalog").deployment());
        var pointer = access.meta().icebergCatalogPointer(access.coordinator(), "spec_catalog", "default", "version_probe");
        assertThat(pointer.deployment()).isEqualTo(head.deployment());
        assertThat(pointer.table()).isEqualTo(head.table());
        assertThat(pointer.root()).isEqualTo(head.root());
        assertThat(pointer.headRevision()).isEqualTo(head.revision());
        var receipt = head.metadata();
        assertThat(pointer.metadataUri()).isEqualTo(receipt.uri());
        var revision = receipt.revision();
        assertThat(revision.provider()).isEqualTo(org.pangrova.common.enums.StorageType.S3);
        var uri = URI.create(receipt.uri());
        assertThat(uri.getScheme()).isEqualTo("s3");
        assertThat(uri.getHost()).isEqualTo("fixture-bucket");
        assertThat(receipt.uri()).startsWith(head.root() + "/");
        assertThat(revision.matchesLocation(receipt.uri(), revision.sizeBytes())).isTrue();
        assertThat(revision.sizeBytes()).isBetween(1L, 16L << 20);
        try (var stream = s3.getObject(r -> r.bucket(uri.getHost()).key(revision.objectKey())
                .versionId(revision.versionId()))) {
            assertThat(stream.response().versionId()).isEqualTo(revision.versionId());
            byte[] bytes = stream.readNBytes(Math.toIntExact(revision.sizeBytes()) + 1);
            assertThat(bytes).hasSize(Math.toIntExact(revision.sizeBytes()));
            assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(receipt.sha256());
            var metadata = TableMetadataParser.read(new InMemoryInputFile(receipt.uri(), bytes));
            assertThat(metadata.uuid()).isEqualTo(head.table().toString());
            assertThat(metadata.currentSnapshot().snapshotId()).isEqualTo(head.snapshot());
            return metadata;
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
                verifyRows(api.listTags(ID, TIMEOUT), tags, "name");
                verifyRows(api.listBranches(ID, TIMEOUT), branches, "name");
                verifyRows(api.listSnapshots(ID, TIMEOUT), snapshots, null);
            }
        }
        verifyCli(processes, "tags", tags);
        verifyCli(processes, "branches", branches);
        verifyCli(processes, "snapshots", snapshots);
        processes.verifyCatalogReferences(pinned, current);
    }

    private static void verifyRows(CatalogMetadataCursor<CatalogMetadataRow> cursor,
            List<Entry> expected, String field) {
        try (cursor) {
            var actual = new ArrayList<Entry>();
            while (cursor.next()) {
                var row = cursor.row();
                if ("branch_name".equals(field)) {
                    assertThat(row.columns().stream().map(column -> column.name()).toList())
                            .containsExactly("branch_name", "create_time");
                    assertThat(row.value("create_time")).isNotNull();
                    actual.add(new Entry((String) row.value(field), null));
                } else {
                    actual.add(new Entry(field == null ? null : (String) row.value(field),
                            (Long) row.value("snapshot_id")));
                }
            }
            assertThat(cursor.awaitDrained().queryId()).isNotBlank();
            assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        }
    }

    private static void verifyCli(IndependentLocalProcesses processes, String action, List<Entry> expected)
            throws Exception {
        verifyCli(processes, action, expected, action.equals("snapshots") ? null : "name");
    }

    private static void verifyCli(IndependentLocalProcesses processes, String action, List<Entry> expected, String field)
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
        boolean directory = "branch_name".equals(field);
        if (directory) assertThat(names).containsExactly("branch_name", "create_time");
        else assertThat(names).containsOnlyOnce("snapshot_id");
        if (field != null) assertThat(names).containsOnlyOnce(field);
        var actual = new ArrayList<Entry>();
        for (int i = 1; i < lines.size() - 1; i++) {
            var row = mapper.readTree(lines.get(i));
            assertThat(row.required("event").textValue()).isEqualTo("row");
            var values = row.required("values");
            String name = field == null ? null : values.required(names.indexOf(field)).textValue();
            if (directory) {
                assertThat(values.required(names.indexOf("create_time")).isNull()).isFalse();
                actual.add(new Entry(name, null));
            } else {
                var id = values.required(names.indexOf("snapshot_id"));
                assertThat(id.isIntegralNumber() && id.canConvertToLong()).isTrue();
                actual.add(new Entry(name, id.longValue()));
            }
        }
        assertThat(actual).containsExactlyInAnyOrderElementsOf(expected);
        var receipt = mapper.readTree(lines.get(lines.size() - 1));
        assertThat(receipt.required("event").textValue()).isEqualTo("complete");
        assertThat(receipt.required("rows").intValue()).isEqualTo(expected.size());
        assertThat(receipt.required("query_id").textValue()).isNotBlank();
    }
}
