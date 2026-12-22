package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.enums.ConnectorRole;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.plugin.ConnectorFactory;
import org.pangrova.connector.runtime.lifecycle.ConnectorPluginInventory;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcExternalTableMetadata;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
import org.pangrova.protocol.catalog.ConnectorServiceContracts;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A metadata-only registration cannot mint a managed reader or retire any original provider object. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentExternalPaimonRegistrationE2ETest extends ContainerTestBase {
    private static final String CATALOG = "paimon_registered";
    private static final String TABLE = CATALOG + ".db.events";
    private static final String ROOT = "oss://paimon-external/external";
    private static final String PREFIX = "events/";
    private static final String ACCESS = "fixture-access";
    private static final String SECRET = "fixture-secret";
    private static final Identifier NAME = Identifier.create("db", "events");
    @TempDir Path directory;

    @Test
    @Timeout(420)
    void originalMetadataReplaysAndUnregisterLeavesEveryPaimonVersionReadable() throws Exception {
        var artifacts = LocalRuntimeArtifacts.fromRequiredProperties();
        try (var ca = new TestTlsAuthority(directory);
                var wire = OssVersionedObjectFixture.metadataDiscovery(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("paimon-registration", "localhost", false)), bytes -> {
                            var crc = new CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        });
                var provider = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider(ACCESS, SECRET),
                        TestHttpsEndpoint.trustContext(ca.root()));
                var processes = new IndependentLocalProcesses()) {
            try {
                var location = configure(processes, wire, ca);
                var accessor = provider.accessor(location.profile());
                var seed = publish(location, accessor);
                var report = measure(artifacts, seed, location, accessor);
                String register = "REGISTER TABLE " + TABLE + " LOCATION '" + seed.uri()
                        + "' VERSION " + seed.snapshot();
                reject(processes, register);
                assertThat(registration(processes)).isEmpty();
                processes.restartForExternalPaimonRegistration(report, seed.budget());
                exercise(processes, wire, location, accessor, seed, register, ca.root());
                restoreWithSdk(location, accessor, seed);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Local diagnostics: " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private ObjectLocation configure(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            TestTlsAuthority ca) throws Exception {
        Path trust = directory.resolve("paimon-oss.jks");
        TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
        processes.allowCatalog(CATALOG, "db");
        processes.configureExternalRegistrationTls(trust, Map.of(
                "PANGROVA_TEST_V161_OSS_ACCESS", ACCESS, "PANGROVA_TEST_V161_OSS_SECRET", SECRET));
        processes.startCoordinatorAndFirstWorker();
        var warehouse = Files.createDirectory(directory.resolve("managed")).toString();
        processes.command("CREATE CATALOG " + CATALOG + " WITH ('connector' = 'paimon', 'warehouse' = '"
                + warehouse + "', 'external_read_root' = '" + ROOT
                + "', 'external.storage.oss.endpoint' = '" + wire.endpoint()
                + "', 'external.storage.oss.region' = 'cn-hangzhou', "
                + "'external.storage.oss.path-style-access' = 'true', 'external.storage.oss.tls-enabled' = 'true', "
                + "'external.storage.oss.access-key' = '${ENV:PANGROVA_TEST_V161_OSS_ACCESS}', "
                + "'external.storage.oss.secret-key' = '${ENV:PANGROVA_TEST_V161_OSS_SECRET}')",
                ResultProtocol.GRPC_TLS);
        processes.command("CREATE SCHEMA " + CATALOG + ".db", ResultProtocol.GRPC_TLS);
        var descriptor = new PostgresCatalogDeploymentRepository(processes.metadataDataSource())
                .getCatalogDescriptor(CATALOG).orElseThrow();
        var route = CatalogStorageRoutingContract.externalOssMetadataRoute(descriptor.properties());
        return ObjectLocation.forRoot(JdbcExternalTableMetadata.PROFILE, StorageType.OSS, ROOT,
                route.endpoint(), route.region(), Map.of("access-key-id", ACCESS, "secret-access-key", SECRET),
                route.options());
    }

    private record Seed(long snapshot, String uuid, String path, String schema,
            Map<String, ExactObjectRevision> objects) {
        String uri() { return ROOT + "/" + path; }

        long budget() {
            return 2 * (objects.get(path).sizeBytes() + objects.get(schema).sizeBytes());
        }
    }

    private Seed publish(ObjectLocation location, ObjectStoreAccessor accessor) throws Exception {
        var options = new Options();
        var warehouse = directory.resolve("seed");
        options.setString("warehouse", warehouse.toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("db", false);
            catalog.createTable(NAME, Schema.newBuilder().column("id", DataTypes.INT())
                    .option("file.format", "parquet").build(), false);
            var builder = ((FileStoreTable) catalog.getTable(NAME)).newBatchWriteBuilder();
            try (var io = new IOManagerImpl(directory.resolve("spill").toString());
                    var writer = builder.newWrite(); var commit = builder.newCommit()) {
                writer.withIOManager(io);
                writer.write(GenericRow.of(17));
                writer.write(GenericRow.of(29));
                commit.commit(writer.prepareCommit());
            }
            var table = (FileStoreTable) catalog.getTable(NAME);
            var snapshot = table.latestSnapshot().orElseThrow();
            var uri = table.snapshotManager().tablePath().toUri();
            var root = uri.getScheme() == null ? Path.of(uri.getPath()) : Path.of(uri);
            var objects = new LinkedHashMap<String, ExactObjectRevision>();
            try (var files = Files.walk(root)) {
                for (var file : files.filter(Files::isRegularFile).sorted().toList()) {
                    if (file.getFileName().toString().startsWith(".")) continue;
                    String path = PREFIX + root.relativize(file).toString().replace('\\', '/');
                    try (var input = Files.newInputStream(file)) {
                        objects.put(path, accessor.putReservedRevision(location, path, input, Files.size(file),
                                "application/octet-stream"));
                    }
                }
            }
            return new Seed(snapshot.id(), snapshot.uuid(), PREFIX + "snapshot/snapshot-" + snapshot.id(),
                    PREFIX + "schema/schema-" + snapshot.schemaId(), Map.copyOf(objects));
        }
    }

    private Path measure(LocalRuntimeArtifacts artifacts, Seed seed, ObjectLocation location,
            ObjectStoreAccessor accessor) throws Exception {
        var selected = new ExternalTableMetadataFormat.Selection(ROOT, seed.uri(), seed.snapshot(),
                location.revisionScopeSha256(), seed.budget() / 2);
        var metadata = new LinkedHashMap<String, MetadataObject>();
        for (String path : List.of(seed.path(), seed.schema())) {
            var revision = seed.objects().get(path);
            var body = read(accessor, location, revision);
            String uri = ROOT + "/" + path;
            metadata.put(uri, new MetadataObject(new MetadataReceipt(uri, revision, Sha256Digests.sha256Hex(body)),
                    body));
        }
        try (var plugins = ConnectorPluginInventory.open(packagedParent(), ConnectorRole.COORDINATOR,
                artifacts.coordinatorPlugins(), ConnectorServiceContracts.INSTANCE);
                var lease = plugins.acquireService("paimon", ExternalTableMetadataFormat.class).orElseThrow()) {
            var artifact = lease.requireIsolatedArtifactIdentity();
            var measured = lease.call(format -> {
                try {
                    return format.observe(selected, (uri, limit) -> {
                        var object = metadata.get(uri);
                        if (object == null || object.receipt().revision().sizeBytes() > limit) {
                            throw new IOException("Unexpected Paimon metadata dependency");
                        }
                        return object;
                    });
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
            assertThat(measured.tableRoot()).isEqualTo(ROOT + "/events");
            assertThat(measured.versionIdentity()).isEqualTo(seed.uuid());
            assertThat(measured.receipts()).containsExactlyElementsOf(
                    metadata.values().stream().map(MetadataObject::receipt).toList());
            var observations = Files.write(directory.resolve("measured.json"), JsonMapperFactory.shared()
                    .writeValueAsBytes(Map.of("uuid", seed.uuid(), "schema", measured.schemaSha256(),
                            "snapshot", seed.snapshot(), "receipts", measured.receipts())));
            return Files.writeString(directory.resolve("paimon-oss-registration-report"), """
                    pangrova-external-metadata-artifact-acceptance-v1
                    cohort=PAIMON_OSS
                    plugin_artifact_sha256=%s
                    plugin_closure_sha256=%s
                    qualification_evidence_sha256=%s
                    """.formatted(artifact.serviceArtifactSha256(), artifact.loaderClosureSha256(),
                    LocalRuntimeArtifacts.hash(observations)));
        }
    }

    private static void exercise(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            ObjectLocation location, ObjectStoreAccessor accessor, Seed seed, String register, Path ca)
            throws Exception {
        wire.clearRequests();
        var first = processes.command(register, ResultProtocol.GRPC_TLS);
        var registered = registration(processes).orElseThrow();
        var payload = JsonMapperFactory.shared().readTree(registered);
        assertThat(payload.path("versionIdentity").asText()).isEqualTo(seed.uuid());
        assertThat(payload.path("version").asLong()).isEqualTo(seed.snapshot());
        assertThat(payload.path("receipts").size()).isEqualTo(2);
        assertMetadataOnly(wire, seed);
        processes.restartStageCoordinatorKeepingWorkers(() -> {});
        var original = seed.objects().get(seed.path());
        String objectPath = wire.currentObjects().stream().filter(item -> item.version().equals(original.versionId()))
                .findFirst().orElseThrow().path();
        // A newer version with identical bytes still cannot replace the issued immutable revision.
        var bytes = read(accessor, location, original);
        var changed = accessor.putReservedRevision(location, seed.path(), new java.io.ByteArrayInputStream(bytes),
                bytes.length, "application/octet-stream");
        assertThat(changed.versionId()).isNotEqualTo(original.versionId());
        wire.clearRequests();
        try (var missing = wire.withdraw(objectPath, original.versionId())) {
            reject(processes, register);
            assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
                assertThat(request.path()).isEqualTo(objectPath);
                assertThat(request.query()).isEqualTo("versionId=" + original.versionId());
            });
            assertThat(registration(processes).orElseThrow()).isEqualTo(registered);
        }
        wire.clearRequests();
        var replay = processes.command(register, ResultProtocol.GRPC_TLS);
        assertThat(registration(processes).orElseThrow()).isEqualTo(registered);
        assertMetadataOnly(wire, seed);
        assertThat(wire.requests()).noneMatch(request -> request.query() == null
                || request.query().equals("versionId=" + changed.versionId()));
        wire.clearRequests();
        String create = "CREATE TABLE " + TABLE + " (id BIGINT)";
        reject(processes, create);
        // Neither live Worker can use the registration grant as an exact data-read grant.
        processes.startSecondWorker();
        assertThat(processes.pid("local-worker-2")).isNotEqualTo(processes.pid("local-worker-1"));
        reject(processes, "SELECT id FROM " + TABLE);
        assertThat(wire.requests()).isEmpty();
        exerciseRead(processes, wire, location, accessor, seed, ca, registered);
        wire.clearRequests();
        var released = processes.command("UNREGISTER TABLE " + TABLE, ResultProtocol.GRPC_TLS);
        reject(processes, "SELECT id FROM " + TABLE);
        assertThat(registration(processes)).isEmpty();
        assertThat(wire.requests()).isEmpty();
        processes.command(create, ResultProtocol.GRPC_TLS);
        reject(processes, register);
        assertThat(registration(processes)).isEmpty();
        assertThat(wire.requests()).isEmpty();
        org.slf4j.LoggerFactory.getLogger(IndependentExternalPaimonRegistrationE2ETest.class).info(
                "event=paimon_external_registration register={} replay={} unregister={} snapshot={} uuid={} objects={}",
                first.queryId(), replay.queryId(), released.queryId(), seed.snapshot(), seed.uuid(),
                seed.objects().size());
    }

    private static void exerciseRead(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            ObjectLocation location, ObjectStoreAccessor accessor, Seed seed, Path ca, byte[] payload)
            throws Exception {
        var descriptor = new PostgresCatalogDeploymentRepository(processes.metadataDataSource())
                .getCatalogDescriptor(CATALOG).orElseThrow();
        var deployment = new org.pangrova.connector.api.metadata.SourceCatalogDeployment(
                CATALOG, descriptor.incarnationId(), descriptor.revision());
        var catalog = new org.pangrova.connector.api.metadata.SourceCatalogDeclaration(deployment,
                descriptor.provider(), descriptor.properties(), descriptor.allowedTenants(),
                descriptor.storageContract());
        var binding = org.pangrova.protocol.v2.CatalogExecutionBinding.newBuilder()
                .setConnectorProvider(descriptor.provider()).setCatalogName(CATALOG)
                .setCatalogRevision(deployment.revision()).setCatalogIncarnationId(deployment.incarnation())
                .setConfigurationFingerprint(
                        org.pangrova.protocol.catalog.CatalogDeploymentFingerprint.checksum(catalog))
                .build();
        var key = new org.pangrova.connector.api.metadata.SourceTableKey(ProcessSecurityAuthority.TENANT,
                new org.pangrova.connector.api.metadata.table.SchemaTableName("db", "events"));
        String registrationId;
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT registration_id FROM external_source_registrations
                        WHERE catalog_name=? AND tenant_id=? AND schema_name='db' AND table_name='events'
                        """)) {
            query.setString(1, CATALOG);
            query.setString(2, ProcessSecurityAuthority.TENANT);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                registrationId = rows.getString(1);
                assertThat(rows.next()).isFalse();
            }
        }
        var meta = new ArrayList<MetadataReceipt>();
        var data = new ArrayList<MetadataReceipt>();
        var paths = new ArrayList<>(List.of(seed.path(), seed.schema()));
        paths.addAll(seed.objects().keySet().stream()
                .filter(path -> path.startsWith(PREFIX + "manifest/") || path.endsWith(".parquet")).sorted().toList());
        for (var path : paths) {
            var revision = seed.objects().get(path);
            var receipt = new MetadataReceipt(ROOT + "/" + path, revision,
                    Sha256Digests.sha256Hex(read(accessor, location, revision)));
            (path.endsWith(".parquet") ? data : meta).add(receipt);
        }
        assertThat(data).hasSize(1);
        var inventory = new org.pangrova.connector.api.metadata.ExternalPaimonReadSnapshot.Inventory(
                deployment, key, Sha256Digests.sha256Hex(binding.toByteArray()), registrationId,
                Sha256Digests.sha256Hex(payload), ROOT, ROOT + "/events", seed.snapshot(), seed.uuid(),
                JsonMapperFactory.shared().readTree(payload).path("schemaSha256").asText(), meta, data);
        processes.restartForExternalPaimonRead(inventory, ca);
        var member = data.get(0);
        var original = member.revision();
        String path = wire.currentObjects().stream().filter(item -> item.version().equals(original.versionId()))
                .findFirst().orElseThrow().path();
        String local = member.uri().substring(ROOT.length() + 1);
        var changed = accessor.putReservedRevision(location, local, new java.io.ByteArrayInputStream(new byte[16]),
                16, "application/octet-stream");
        assertThat(changed.versionId()).isNotEqualTo(original.versionId());
        wire.clearRequests();
        String sql = "SELECT id FROM " + TABLE;
        var result = processes.query(sql, ResultProtocol.GRPC_TLS);
        assertThat(IndependentLocalProcesses.outputRows(result.output())).containsExactlyInAnyOrder(
                List.of("17"), List.of("29"));
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery(sql)) {
            var ids = new ArrayList<Integer>();
            while (rows.next()) ids.add(rows.getInt(1));
            assertThat(ids).containsExactlyInAnyOrder(17, 29);
        }
        assertThat(wire.requests()).filteredOn(request -> request.path().equals(path)).isNotEmpty()
                .allSatisfy(request -> {
                    assertThat(request.authorization()).isEqualTo("NATIVE_OSS_PRESIGNED");
                    assertThat(request.query()).isEqualTo("versionId=" + original.versionId());
                });
        wire.clearRequests();
        try (var missing = wire.withdraw(path, original.versionId())) {
            reject(processes, sql);
            assertThat(wire.requests()).filteredOn(request -> request.path().equals(path)).isNotEmpty()
                    .allSatisfy(request -> assertThat(request.query()).isEqualTo("versionId=" + original.versionId()));
        }
        assertThat(registration(processes).orElseThrow()).isEqualTo(payload);
    }

    private static void assertMetadataOnly(OssVersionedObjectFixture wire, Seed seed) {
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("HEAD", "GET");
            assertThat(request.path().endsWith("/" + seed.path()) || request.path().endsWith("/" + seed.schema()))
                    .isTrue();
        });
        for (String object : List.of(seed.path(), seed.schema())) {
            String version = seed.objects().get(object).versionId();
            assertThat(wire.requests().stream().filter(request -> request.method().equals("GET")
                    && request.path().endsWith("/" + object)).toList()).hasSize(2)
                    .allSatisfy(request -> assertThat(request.query()).isEqualTo("versionId=" + version));
        }
    }

    private static Optional<byte[]> registration(IndependentLocalProcesses processes) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var query = connection.prepareStatement("""
                        SELECT payload FROM external_source_registrations
                        WHERE catalog_name=? AND tenant_id=? AND schema_name='db' AND table_name='events'
                        """)) {
            query.setString(1, CATALOG);
            query.setString(2, ProcessSecurityAuthority.TENANT);
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var payload = row.getBytes(1);
                assertThat(row.next()).isFalse();
                return Optional.of(payload);
            }
        }
    }

    private static void reject(IndependentLocalProcesses processes, String sql) throws Exception {
        try (var connection = processes.openJdbc(); var statement = connection.createStatement()) {
            assertThatThrownBy(() -> statement.execute(sql)).isInstanceOf(SQLException.class);
        }
    }

    private void restoreWithSdk(ObjectLocation location, ObjectStoreAccessor accessor, Seed seed) throws Exception {
        var warehouse = Files.createDirectories(directory.resolve("restored"));
        var root = warehouse.resolve("db.db").resolve("events");
        for (var entry : seed.objects().entrySet()) {
            var target = root.resolve(entry.getKey().substring(PREFIX.length()));
            Files.createDirectories(target.getParent());
            Files.write(target, read(accessor, location, entry.getValue()));
        }
        var options = new Options();
        options.setString("warehouse", warehouse.toUri().toString());
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var table = (FileStoreTable) catalog.getTable(NAME);
            var snapshot = table.latestSnapshot().orElseThrow();
            assertThat(snapshot.id()).isEqualTo(seed.snapshot());
            assertThat(snapshot.uuid()).isEqualTo(seed.uuid());
            var builder = table.newReadBuilder();
            var ids = new ArrayList<Integer>();
            try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                while (rows.hasNext()) ids.add(rows.next().getInt(0));
            }
            assertThat(ids).containsExactlyInAnyOrder(17, 29);
        }
    }

    private static byte[] read(ObjectStoreAccessor accessor, ObjectLocation location, ExactObjectRevision revision)
            throws IOException {
        try (var input = accessor.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
            var bytes = input.readNBytes(Math.toIntExact(revision.sizeBytes() + 1));
            assertThat(bytes.length).isEqualTo(revision.sizeBytes());
            return bytes;
        }
    }

    private static ClassLoader packagedParent() {
        return new ClassLoader(IndependentExternalPaimonRegistrationE2ETest.class.getClassLoader()) {
            @Override public Enumeration<URL> getResources(String name) throws IOException {
                if (name.equals("META-INF/services/" + ConnectorFactory.class.getName())) {
                    return Collections.emptyEnumeration();
                }
                return super.getResources(name);
            }
        };
    }
}
