package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.StaticTableOperations;
import org.apache.iceberg.TableMetadataParser;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.iceberg.IcebergReservedWritePlan;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergOriginalWriteReads.Prepared;
import org.pangrova.persistence.catalog.postgresql.source.JdbcIcebergRetainedSnapshots;
import org.pangrova.protocol.catalog.IcebergOriginalWriteParent;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Managed original writes over HTTPS. The independent Iceberg reader never borrows a query role. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentManagedIcebergOssE2ETest extends ContainerTestBase {
    private static final SourceTableKey KEY = new SourceTableKey(
            ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
    private static final String WAREHOUSE = "oss://fixture-bucket/managed-iceberg";

    @Test
    void signedCreateAndAppendsRetainOriginalOssGenerations(@TempDir Path root) throws Exception {
        run(root, false);
    }

    @Test
    void signedHashPublicationRetainsExactOssFiles(@TempDir Path root) throws Exception {
        run(root, true);
    }

    @Test
    void signedRTreePublicationReadsExactOssLeavesWithoutLosingMixedBoundaryRows(@TempDir Path root) throws Exception {
        run(root, true, true);
    }

    private static void run(Path root, boolean scalar) throws Exception {
        run(root, scalar, false);
    }

    private static void run(Path root, boolean scalar, boolean spatial) throws Exception {
        try (var ca = new TestTlsAuthority(root);
                var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("managed-iceberg", "localhost", false)), bytes -> {
                            var crc = new CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        }, Md5Utils::md5AsBase64);
                var stores = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                        TestHttpsEndpoint.trustContext(ca.root()));
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var trust = root.resolve("iceberg-oss.jks");
            TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
            processes.configureOrdinaryOssCompactionTls(ca.root(), trust);
            processes.allowCatalog("lake", "db");
            processes.enableOrdinaryWriteReceipts();
            if (scalar) processes.configureScalarArtifacts(WAREHOUSE + "/indexes");
            try {
                processes.startCoordinatorAndFirstWorker();
                declareCatalog(processes, wire.endpoint(), scalar);
                if (spatial) {
                    var deployment = new PostgresCatalogDeploymentRepository(processes.metadataDataSource())
                            .getCatalogDescriptor("lake").orElseThrow().sourceDeclaration();
                    try (var sdk = new JdbcCatalog(ignored -> new InMemoryFileIO(), null, true)) {
                        sdk.initialize("lake", deployment.properties());
                        sdk.createNamespace(Namespace.of("db"));
                        assertThat(sdk.listTables(Namespace.of("db"))).isEmpty();
                    }
                    var report = Files.writeString(root.resolve("iceberg-spatial-empty.txt"),
                            deployment.deployment() + " warehouse=" + WAREHOUSE + " namespace=db tables=0 objects=0");
                    processes.enrollIcebergWrites("lake", report);
                    var config = deployment.properties();
                    var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot("scalar-index",
                            org.pangrova.common.enums.StorageType.OSS, WAREHOUSE + "/indexes", wire.endpoint(),
                            config.get("native.storage.oss.region"), Map.of(),
                            org.pangrova.protocol.catalog.CatalogStorageRoutingContract.originalOssEncryptionOptions(config));
                    RemoteRTreeQualification.verify(processes, org.pangrova.common.enums.StorageType.OSS,
                            revisions -> ScalarIndexReadAssertions.replaceIndexHeads(stores, location, revisions), wire);
                } else {
                    exercise(processes, wire, stores, root, scalar);
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Managed OSS Iceberg diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void exercise(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Path root, boolean scalar) throws Exception {
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake")
                .orElseThrow().sourceDeclaration();
        var deployment = catalog.deployment();
        try (var sdk = new JdbcCatalog(ignored -> new InMemoryFileIO(), null, true)) {
            sdk.initialize("lake", catalog.properties());
            sdk.createNamespace(Namespace.of("db"));
            assertThat(sdk.listTables(Namespace.of("db"))).isEmpty();
        }
        var reads = new JdbcIcebergOriginalWriteReads(db);
        assertThatThrownBy(() -> reads.parent(deployment, KEY, OptionalLong.empty()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("No original accepted Iceberg");
        assertThat(wire.currentObjects()).isEmpty();
        var report = Files.writeString(root.resolve("iceberg-oss-empty.txt"),
                deployment + " warehouse=" + WAREHOUSE + " namespace=db tables=0 objects=0");
        processes.enrollIcebergWrites("lake", report);
        processes.command("CREATE TABLE lake.db.docs (id BIGINT) WITH ('format-version'='2')",
                ResultProtocol.GRPC_TLS);
        var empty = reads.parent(deployment, KEY, OptionalLong.empty());
        assertThat(empty.parent().initial()).isTrue();
        verifyOriginal(db, wire, stores, empty, true);
        Prepared first;
        // Keep the probe key inside both files' bounds so metadata pruning cannot prove the miss.
        long lastInitial = scalar ? 44L : 22L;
        SdkRead initial;
        Prepared latest;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute("INSERT INTO lake.db.docs VALUES (11),(" + lastInitial + ")");
            first = reads.parent(deployment, KEY, OptionalLong.empty());
            assertThat(first.parent().identity().sequence()).isOne();
            initial = readOriginal(db, wire, stores, first, true, 11L, lastInitial);
            sql.execute(scalar ? "INSERT INTO lake.db.docs VALUES (22),(33)"
                    : "INSERT INTO lake.db.docs VALUES (33),(44)");
            latest = reads.parent(deployment, KEY, OptionalLong.empty());
        }
        assertThat(latest.parent().identity().sequence()).isEqualTo(2L);
        assertThat(latest.parent().identity().snapshot()).isNotEqualTo(first.parent().identity().snapshot());
        assertThat(latest.controlTableId()).isEqualTo(first.controlTableId()).isEqualTo(empty.controlTableId());
        assertThat(latest.parent().identity().tableUuid()).isEqualTo(first.parent().identity().tableUuid())
                .isEqualTo(empty.parent().identity().tableUuid());
        var current = readOriginal(db, wire, stores, latest, true, 11L, 22L, 33L, 44L);
        var initialFiles = initial.files();
        var latestFiles = current.files();
        var puts = wire.requests().stream().filter(request -> "PUT".equals(request.method())).toList();
        assertThat(puts).isNotEmpty().allSatisfy(request -> {
            assertThat(request.path()).startsWith("/fixture-bucket/managed-iceberg/");
            assertThat(request.authorization()).isEqualTo("JAVA_OSS_SDK");
        });
        assertThat(puts).extracting(OssVersionedObjectFixture.Request::path).doesNotHaveDuplicates();
        var original = first.parent().metadata();
        var route = IcebergReservedWritePlan.location(catalog, first.parent().identity().tableRoot());
        String key = original.revision().objectKey();
        assertThat(key).startsWith(route.baseKey() + "/");
        var replacement = stores.accessor(route.profile()).put(route, key.substring(route.baseKey().length() + 1),
                new ByteArrayInputStream(new byte[]{1}), 1, null);
        assertThat(replacement.immutableVersionId()).isNotBlank().isNotEqualTo(original.revision().versionId());
        wire.clearRequests();
        var past = reads.parent(deployment, KEY, OptionalLong.of(first.parent().identity().snapshot()));
        assertThat(past).isEqualTo(first);
        var seed = reads.parent(deployment, KEY, OptionalLong.of(-1));
        assertThat(seed).isEqualTo(empty);
        verifyOriginal(db, wire, stores, seed, false);
        verifyOriginal(db, wire, stores, past, false, 11L, lastInitial);
        assertThat(reads.parent(deployment, KEY, OptionalLong.empty())).isEqualTo(latest);
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("GET", "HEAD");
            assertThat(request.query()).startsWith("versionId=v");
        }).anySatisfy(request -> {
            assertThat(request.path()).isEqualTo("/fixture-bucket/" + key);
            assertThat(request.method()).isEqualTo("GET");
            assertThat(request.query()).isEqualTo("versionId=" + original.revision().versionId());
        });
        if (scalar) {
            assertThat(initialFiles).hasSize(1);
            assertThat(latestFiles).hasSize(2).doesNotHaveDuplicates().containsAll(initialFiles);
            String added = latestFiles.stream().filter(file -> !initialFiles.contains(file)).findFirst().orElseThrow();
            var appended = current.ids().stream().filter(id -> !initial.ids().contains(id)).toList();
            assertThat(appended).containsExactlyInAnyOrder(22L, 33L);
            var expected = Map.of(initialFiles.get(0), initial.ids(), added, appended);
            IcebergOssScalarAssertions.verify(processes, wire, stores, latest, members(db, latest),
                    WAREHOUSE + "/indexes", expected);
            assertThat(reads.parent(deployment, KEY, OptionalLong.empty())).isEqualTo(latest);
            assertThat(verifyOriginal(db, wire, stores, latest, true, 11L, 22L, 33L, 44L))
                    .containsExactlyInAnyOrderElementsOf(latestFiles);
            assertThat(verifyOriginal(db, wire, stores, past, false, 11L, lastInitial)).isEqualTo(initialFiles);
        } else {
            compactOriginalFiles(processes, wire, stores, latest);
        }
    }

    private static void compactOriginalFiles(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Prepared latest) throws Exception {
        var db = processes.metadataDataSource();
        var reads = new JdbcIcebergOriginalWriteReads(db);
        var deployment = latest.declaration().deployment();
        Long[] expected = {11L, 22L, 33L, 44L, 55L, 66L, 77L};
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            for (long value : new long[]{55, 66, 77}) {
                sql.execute("INSERT INTO lake.db.docs VALUES (" + value + ")");
            }
            var before = reads.parent(deployment, KEY, OptionalLong.empty());
            assertThat(before.controlTableId()).isEqualTo(latest.controlTableId());
            var identity = before.parent().identity();
            assertThat(identity.sequence()).isEqualTo(latest.parent().identity().sequence() + 3);
            var inputs = verifyOriginal(db, wire, stores, before, true, expected);
            assertThat(inputs).hasSize(5).doesNotHaveDuplicates();
            var inventory = members(db, before);
            wire.clearRequests();
            var run = IndependentIcebergWriteE2ETest.compact(sql, 5, 1);
            IndependentIcebergWriteE2ETest.verifyCompaction(db, before.controlTableId(), run, 1);
            // Isolate the service's reads and writes from the subsequent independent SDK oracle.
            var requests = List.copyOf(wire.requests());
            for (String path : inputs) {
                var source = inventory.get(path).revision();
                assertThat(requests).anySatisfy(request -> {
                    assertThat(request.method()).isEqualTo("GET");
                    assertThat(request.path()).isEqualTo("/fixture-bucket/" + source.objectKey());
                    assertThat(request.query()).isEqualTo("versionId=" + source.versionId());
                });
            }
            var after = reads.parent(deployment, KEY, OptionalLong.empty());
            var published = after.parent().identity();
            assertThat(after.controlTableId()).isEqualTo(before.controlTableId());
            assertThat(published.tableUuid()).isEqualTo(identity.tableUuid());
            assertThat(published.sequence()).isEqualTo(identity.sequence() + 1);
            assertThat(published.snapshot()).isNotEqualTo(identity.snapshot());
            assertThat(published.membershipDigest()).isNotEqualTo(identity.membershipDigest());
            var outputs = verifyOriginal(db, wire, stores, after, true, expected);
            assertThat(outputs).hasSize(1).doesNotContainAnyElementsOf(inputs);
            var output = members(db, after).get(outputs.get(0)).revision();
            assertThat(requests).filteredOn(request -> "PUT".equals(request.method())
                    && request.path().equals("/fixture-bucket/" + output.objectKey())).hasSize(1);
            var retained = reads.parent(deployment, KEY, OptionalLong.of(identity.snapshot()));
            assertThat(retained).isEqualTo(before);
            assertThat(verifyOriginal(db, wire, stores, retained, false, expected))
                    .containsExactlyInAnyOrderElementsOf(inputs);
        }
    }

    private static Map<String, RetainedIcebergSnapshot.Member> members(DataSource db, Prepared head)
            throws Exception {
        var parent = head.parent();
        var original = parent.metadata();
        if (parent.initial()) {
            return Map.of(original.uri(), new RetainedIcebergSnapshot.Member(original.revision(), original.sha256()));
        }
        try (var c = db.getConnection()) {
            c.setAutoCommit(false);
            var retained = JdbcIcebergRetainedSnapshots.load(c, head.declaration(), KEY.tenant(),
                    head.controlTableId(), parent.identity().tableUuid(), parent.identity().snapshot())
                    .forRead(head.declaration());
            c.commit();
            assertThat(IcebergOriginalWriteParent.from(retained)).isEqualTo(parent);
            return retained.members();
        }
    }

    private record SdkRead(List<String> files, List<Long> ids) {}

    private static List<String> verifyOriginal(DataSource db, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Prepared head, boolean current, Long... expected) throws Exception {
        return readOriginal(db, wire, stores, head, current, expected).files();
    }

    private static SdkRead readOriginal(DataSource db, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Prepared head, boolean current, Long... expected) throws Exception {
        var identity = head.parent().identity();
        assertThat(identity.tableRoot()).startsWith(WAREHOUSE + "/");
        var location = IcebergReservedWritePlan.location(head.declaration(), identity.tableRoot());
        var accessor = stores.accessor(location.profile());
        var selected = members(db, head);
        assertThat(selected.size()).isBetween(1, 128);
        try (var io = new InMemoryFileIO();
                var sdk = current ? new JdbcCatalog(ignored -> io, null, true) : null) {
            for (var entry : selected.entrySet()) {
                var revision = entry.getValue().revision();
                assertThat(revision.provider()).isEqualTo(StorageType.OSS);
                assertThat(revision.sizeBytes()).isBetween(1L, 1024L * 1024);
                assertThat(entry.getKey()).isEqualTo("oss://fixture-bucket/" + revision.objectKey());
                assertThat(wire.historicalObject("/fixture-bucket/" + revision.objectKey(), revision.versionId()))
                        .contains(new OssVersionedObjectFixture.StoredObject(Math.toIntExact(revision.sizeBytes()),
                                entry.getValue().sha256()));
                try (var input = accessor.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                    var bytes = input.readAllBytes();
                    assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(entry.getValue().sha256());
                    if (io.fileExists(entry.getKey())) {
                        try (var prior = io.newInputFile(entry.getKey()).newStream()) {
                            assertThat(prior.readAllBytes()).isEqualTo(bytes);
                        }
                    } else {
                        try (var out = io.newOutputFile(entry.getKey()).create()) {
                            out.write(bytes);
                        }
                    }
                }
            }
            var metadata = TableMetadataParser.read(io.newInputFile(identity.metadataUri()));
            assertThat(metadata.uuid()).isEqualTo(identity.tableUuid().toString());
            assertThat(metadata.lastSequenceNumber()).isEqualTo(identity.sequence());
            if (sdk != null) {
                sdk.initialize("lake", head.declaration().properties());
                var loaded = (HasTableOperations) sdk.loadTable(TableIdentifier.of("db", "docs"));
                assertThat(loaded.operations().current().metadataFileLocation()).isEqualTo(identity.metadataUri());
            }
            if (head.parent().initial()) {
                assertThat(metadata.currentSnapshot()).isNull();
                assertThat(expected).isEmpty();
                return new SdkRead(List.of(), List.of());
            }
            assertThat(metadata.currentSnapshot().snapshotId()).isEqualTo(identity.snapshot());
            assertThat(selected).containsKey(metadata.currentSnapshot().manifestListLocation());
            for (var manifest : metadata.currentSnapshot().allManifests(io)) {
                assertThat(selected).containsKey(manifest.path());
            }
            var table = new BaseTable(new StaticTableOperations(metadata, io), "lake.db.docs");
            var dataFiles = new ArrayList<String>();
            try (var plan = table.newScan().planFiles()) {
                for (var task : plan) {
                    assertThat(selected).containsKey(task.file().location());
                    assertThat(task.deletes()).isEmpty();
                    dataFiles.add(task.file().location());
                }
            }
            var found = new ArrayList<Long>();
            try (var rows = IcebergGenerics.read(table).build()) {
                for (var row : rows) found.add((Long) row.getField("id"));
            }
            assertThat(found).containsExactlyInAnyOrder(expected);
            org.slf4j.LoggerFactory.getLogger(IndependentManagedIcebergOssE2ETest.class).info(
                    "OSS Iceberg snapshot={} sequence={} membership={} metadata={} objects={}",
                    identity.snapshot(), identity.sequence(), identity.membershipDigest(),
                    head.parent().metadata().sha256(), selected.size());
            return new SdkRead(List.copyOf(dataFiles), List.copyOf(found));
        }
    }

    private static void declareCatalog(IndependentLocalProcesses processes, String endpoint, boolean scalar)
            throws Exception {
        String database;
        String schema;
        try (var c = processes.metadataDataSource().getConnection()) {
            database = c.getMetaData().getURL().split("\\?", 2)[0];
            schema = c.getSchema();
        }
        processes.command("CREATE CATALOG lake WITH ('connector'='iceberg','type'='jdbc',"
                + "'uri'='" + database.replace("'", "''") + "','jdbc.user'='pangrova',"
                + "'jdbc.password'='pangrova_test','jdbc.schema-version'='V1',"
                + "'jdbc.currentSchema'='" + schema + "','warehouse'='" + WAREHOUSE + "',"
                + "'native.storage.oss.endpoint'='" + endpoint + "','native.storage.oss.region'='cn-hangzhou',"
                + "'native.storage.oss.path-style-access'='true','native.storage.oss.tls-enabled'='true',"
                + (scalar ? "'native.storage.oss.sse-type'='AES256'," : "")
                + "'native.storage.oss.access-key'='fixture','native.storage.oss.secret-key'='fixture')",
                ResultProtocol.GRPC_TLS);
    }
}
