package org.pangrova.testing.integration.e2e.speculation;

import com.aliyun.sdk.service.oss2.credentials.StaticCredentialsProvider;
import com.aliyun.sdk.service.oss2.hash.CRC64;
import com.aliyun.sdk.service.oss2.utils.Md5Utils;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.persistence.catalog.postgresql.catalog.PostgresCatalogDeploymentRepository;
import org.pangrova.persistence.catalog.postgresql.source.JdbcPaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.file.OssVersionedObjectFixture;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Managed original writes over HTTPS. The independent Paimon reader never borrows a query role. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentManagedPaimonOssE2ETest extends ContainerTestBase {
    private static final SourceTableKey KEY = new SourceTableKey(
            ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
    private static final String WAREHOUSE = "oss://fixture-bucket/managed-paimon";

    @Test
    void signedManagedOssWritesReopenOriginalPaimonSnapshots(@TempDir Path root) throws Exception {
        try (var ca = new TestTlsAuthority(root);
                var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("managed-paimon", "localhost", false)), bytes -> {
                            var crc = new CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        }, Md5Utils::md5AsBase64);
                var stores = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                        TestHttpsEndpoint.trustContext(ca.root()));
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var trust = root.resolve("paimon-oss.jks");
            TestHttpsEndpoint.writeTrustStore(trust, ca.root(), "test-fixture".toCharArray());
            processes.configureOrdinaryOssCompactionTls(ca.root(), trust);
            processes.allowCatalog("lake", "db");
            processes.enableOrdinaryWriteReceipts();
            try {
                processes.startCoordinatorAndFirstWorker();
                var location = declareCatalog(processes, wire.endpoint());
                exercise(processes, wire, stores, root, location);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Managed OSS Paimon diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static ObjectLocation declareCatalog(IndependentLocalProcesses processes, String endpoint)
            throws Exception {
        processes.command("CREATE CATALOG lake WITH ('connector'='paimon','metastore'='pangrova',"
                + "'warehouse'='" + WAREHOUSE + "',"
                + "'native.storage.oss.endpoint'='" + endpoint + "','native.storage.oss.region'='cn-hangzhou',"
                + "'native.storage.oss.path-style-access'='true','native.storage.oss.tls-enabled'='true',"
                + "'native.storage.oss.access-key'='fixture','native.storage.oss.secret-key'='fixture')",
                ResultProtocol.GRPC_TLS);
        return ObjectLocation.forRoot("paimon-warehouse", StorageType.OSS, WAREHOUSE, endpoint, "cn-hangzhou",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
    }

    private static void exercise(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Path root, ObjectLocation location) throws Exception {
        var db = processes.metadataDataSource();
        var catalog = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake")
                .orElseThrow().sourceDeclaration();
        var serving = new JdbcPaimonServingCatalog(db, catalog.deployment());
        var refused = IndependentPaimonCompactionE2ETest.unqualifiedCreate(processes, root, "lake");
        assertThat(serving.initial(KEY)).isEmpty();
        assertThat(serving.select(KEY, OptionalLong.empty())).isEmpty();
        assertThat(wire.currentObjects()).isEmpty();
        processes.enrollPaimonCompaction("lake", refused);
        PaimonRetainedPublication first;
        PaimonRetainedPublication latest;
        OriginalData data;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute("CREATE TABLE lake.db.docs (id BIGINT, payload BIGINT,"
                    + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet',"
                    + "'manifest.merge-min-count'='1000','bucket'='1')");
            var initial = serving.initial(KEY).orElseThrow();
            assertThat(initial.root().scope().tableRoot()).startsWith(WAREHOUSE + "/");
            assertThat(serving.select(KEY, OptionalLong.empty())).isEmpty();
            sql.execute("INSERT INTO lake.db.docs VALUES (1,11),(2,22)");
            first = serving.select(KEY, OptionalLong.empty()).orElseThrow().publication();
            assertThat(first.root()).isEqualTo(initial.root());
            assertThat(first.snapshot()).isOne();
            data = verifyOriginal(serving, wire, stores, root, location, first, "1:11", "2:22");
            sql.execute("INSERT INTO lake.db.docs VALUES (1,33),(3,44)");
            latest = serving.select(KEY, OptionalLong.empty()).orElseThrow().publication();
        }
        assertThat(latest.root()).isEqualTo(first.root());
        assertThat(latest.snapshot()).isEqualTo(2L);
        assertThat(latest.revision()).isNotEqualTo(first.revision());
        assertThat(latest.membershipSha256()).isNotEqualTo(first.membershipSha256());
        verifyOriginal(serving, wire, stores, root, location, latest, "1:33", "2:22", "3:44");
        var puts = wire.requests().stream().filter(request -> "PUT".equals(request.method())).toList();
        assertThat(puts).isNotEmpty().allSatisfy(request -> {
            assertThat(request.path()).startsWith("/fixture-bucket/managed-paimon/");
            assertThat(request.authorization()).isEqualTo("JAVA_OSS_SDK");
        });
        assertThat(puts).extracting(OssVersionedObjectFixture.Request::path).doesNotHaveDuplicates();
        var replacement = stores.accessor(location.profile()).put(location, data.path(),
                new ByteArrayInputStream(new byte[]{1}), 1, null);
        assertThat(replacement.immutableVersionId()).isNotBlank().isNotEqualTo(data.version());
        wire.clearRequests();
        var historical = serving.select(KEY, OptionalLong.of(first.snapshot())).orElseThrow().publication();
        assertThat(historical).isEqualTo(first);
        verifyOriginal(serving, wire, stores, root, location, historical, "1:11", "2:22");
        assertThat(serving.select(KEY, OptionalLong.empty()).orElseThrow().publication()).isEqualTo(latest);
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("GET", "HEAD");
            assertThat(request.query()).startsWith("versionId=v");
        }).anySatisfy(request -> {
            assertThat(request.path()).isEqualTo("/fixture-bucket/" + location.key(data.path()));
            assertThat(request.method()).isEqualTo("GET");
            assertThat(request.query()).isEqualTo("versionId=" + data.version());
        });
    }

    private record OriginalData(String path, String version) {}

    private static OriginalData verifyOriginal(JdbcPaimonServingCatalog serving, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Path root, ObjectLocation location,
            PaimonRetainedPublication publication, String... expected) throws Exception {
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "managed-oss-oracle");
        var mirror = Files.createTempDirectory(root, "paimon-");
        var table = mirror.resolve("default.db/docs");
        var prefix = publication.root().scope().tableRoot() + "/";
        var accessor = stores.accessor(location.profile());
        serving.pin(publication, owner);
        try {
            var accepted = serving.acceptedRequest(publication, owner);
            assertThat(accepted.accepted()).isEqualTo(publication);
            var original = accepted.original();
            assertThat(original.parentSnapshot()).isEqualTo(publication.snapshot() - 1);
            var request = PaimonCatalogProposal.newRequestDigest().digest(original.requestWire());
            assertThat(java.util.HexFormat.of().formatHex(request)).isEqualTo(publication.requestSha256());
            var snapshot = JsonSerdeUtil.fromJson(new String(original.requestWire(), StandardCharsets.UTF_8),
                    CommitTableRequest.class).getSnapshot();
            assertThat(snapshot.id()).isEqualTo(publication.snapshot());
            assertThat(snapshot.schemaId()).isEqualTo(publication.root().schemaId());
            assertThat(snapshot.commitKind()).isEqualTo(Snapshot.CommitKind.APPEND);
            var receipts = serving.members(publication, owner, 0, 256);
            assertThat(receipts).isNotEmpty().hasSize(Math.toIntExact(publication.memberCount()));
            OriginalData data = null;
            for (var item : receipts) {
                assertThat(item.uri()).startsWith(prefix);
                assertThat(item.namespaceId()).isEqualTo(publication.root().scope().namespaceId());
                assertThat(item.bytes()).isBetween(1L, 1024L * 1024);
                var path = item.uri().substring(WAREHOUSE.length() + 1);
                var revision = location.exactRevision(path, item.version(), item.bytes());
                assertThat(wire.historicalObject("/fixture-bucket/" + revision.objectKey(), item.version()))
                        .contains(new OssVersionedObjectFixture.StoredObject(Math.toIntExact(item.bytes()),
                                item.sha256()));
                var file = table.resolve(item.uri().substring(prefix.length())).normalize();
                assertThat(file.startsWith(table)).isTrue();
                try (var input = accessor.openRevisionRange(location, revision, 0, revision.sizeBytes())) {
                    var bytes = input.readAllBytes();
                    assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(item.sha256());
                    Files.createDirectories(file.getParent());
                    Files.write(file, bytes);
                }
                if (path.endsWith(".parquet")) data = new OriginalData(path, item.version());
            }
            assertThat(data).isNotNull();
            Files.createDirectories(table.resolve("snapshot"));
            Files.writeString(table.resolve("snapshot/snapshot-" + snapshot.id()), JsonSerdeUtil.toJson(snapshot));
            var options = new Options();
            options.setString("warehouse", mirror.toUri().toString());
            try (var sdk = CatalogFactory.createCatalog(CatalogContext.create(options))) {
                var loaded = (FileStoreTable) sdk.getTable(Identifier.create("default", "docs"));
                assertThat(loaded.latestSnapshot().orElseThrow().id()).isEqualTo(snapshot.id());
                assertThat(loaded.primaryKeys()).containsExactly("id");
                var builder = loaded.newReadBuilder();
                var found = new ArrayList<String>();
                try (var rows = builder.newRead().createReader(builder.newScan().plan()).toCloseableIterator()) {
                    while (rows.hasNext()) {
                        var row = rows.next();
                        found.add(row.getLong(0) + ":" + row.getLong(1));
                    }
                }
                assertThat(found).containsExactlyInAnyOrder(expected);
            }
            serving.validate(publication, owner);
            org.slf4j.LoggerFactory.getLogger(IndependentManagedPaimonOssE2ETest.class).info(
                    "OSS Paimon revision={} snapshot={} membership={} request={} objects={}",
                    publication.revision(), publication.snapshot(), publication.membershipSha256(),
                    publication.requestSha256(), receipts.size());
            return data;
        } finally {
            serving.revoke(publication, owner);
        }
    }
}
