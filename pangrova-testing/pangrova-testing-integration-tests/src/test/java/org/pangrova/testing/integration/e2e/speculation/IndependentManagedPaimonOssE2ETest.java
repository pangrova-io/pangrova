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
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.oss.object.OssObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogStorageRoutingContract;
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
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Managed original writes over HTTPS. The independent Paimon reader never borrows a query role. */
@E2ETest
@Tag("native-runtime-owner")
public class IndependentManagedPaimonOssE2ETest extends ContainerTestBase {
    private static final SourceTableKey KEY = new SourceTableKey(
            ProcessSecurityAuthority.TENANT, new SchemaTableName("db", "docs"));
    private static final String WAREHOUSE = "oss://fixture-bucket/managed-paimon";
    private static final String CREATE_INDEXED = "CREATE TABLE lake.db.docs (id BIGINT, payload BIGINT)"
                    + " WITH ('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')";
    private static final String CREATE_PK = "CREATE TABLE lake.db.docs (id BIGINT, payload BIGINT,"
                    + " PRIMARY KEY (id) NOT ENFORCED) WITH ('file.format'='parquet',"
                    + "'manifest.merge-min-count'='1000','bucket'='1')";

    @Test
    void lostOriginalVersionMustNotBeAdoptedOrResent(@TempDir Path root) throws Exception {
        PaimonOriginalWorkerOssHistory.verify(root);
    }

    @Test
    void signedManagedOssWritesReopenOriginalPaimonSnapshots(@TempDir Path root) throws Exception {
        run(root, false, false);
    }

    @Test
    void managedOssBtreeUsesExactAppendFilesAndReleasesItsOriginalPin(@TempDir Path root) throws Exception {
        run(root, true, false);
    }

    /** Standalone qualification uses the same two independent packaged roles as the SQL client. */
    public static void qualifyScoped(Path coordinatorRoot, java.util.Optional<Path> requestedWorker, Path scratch)
            throws Exception {
        var roles = LocalRuntimeArtifacts.fromRequiredProperties();
        var coordinator = roles.coordinatorPlugins().orElseThrow().toRealPath();
        var worker = roles.workerPlugins().orElseThrow().toRealPath();
        assertThat(coordinator).isEqualTo(coordinatorRoot.toRealPath()).isNotEqualTo(worker);
        if (requestedWorker.isPresent()) assertThat(worker).isEqualTo(requestedWorker.get().toRealPath());
        verifyPrivateSdk(roles.coordinatorClasspath(), coordinator);
        verifyPrivateSdk(roles.workerClasspath(), worker);
        run(scratch, false, true);
    }

    private static void verifyPrivateSdk(String roleClasspath, Path plugins) throws Exception {
        String sdk = "org/apache/paimon/catalog/CatalogFactory.class";
        String connector = "org/pangrova/connector/paimon/PaimonConnectorFactory.class";
        for (String entry : roleClasspath.split(java.util.regex.Pattern.quote(java.io.File.pathSeparator))) {
            try (var archive = new java.util.zip.ZipFile(entry)) {
                assertThat(archive.getEntry(sdk)).as("host SDK in %s", entry).isNull();
                assertThat(archive.getEntry(connector)).as("host connector in %s", entry).isNull();
            }
        }
        var origins = new ArrayList<Path>();
        try (var paths = Files.list(plugins.resolve("paimon"))) {
            for (var module : paths.filter(path -> path.toString().endsWith(".jar")).toList()) {
                try (var archive = new java.util.zip.ZipFile(module.toFile())) {
                    if (archive.getEntry(sdk) != null) origins.add(module.toRealPath());
                }
            }
        }
        assertThat(origins).containsExactly(plugins.resolve("paimon/paimon-core-2.1.1.jar").toRealPath());
    }

    private static void run(Path root, boolean scalar, boolean restart) throws Exception {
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
            if (scalar) processes.configureScalarArtifacts(WAREHOUSE + "/indexes");
            processes.provisionPaimonFirstRead(PaimonQualificationCatalog.oss("lake", WAREHOUSE, wire.endpoint(), scalar),
                    scalar ? CREATE_INDEXED : CREATE_PK);
            try {
                processes.startCoordinatorAndFirstWorker();
                processes.verifyProvisionedPaimon();
                var location = location(wire.endpoint());
                if (scalar) verifyIndex(processes, wire, stores, root, location);
                else exercise(processes, wire, stores, root, location, restart);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Managed OSS Paimon diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    /** Original F20 OSS S3-equivalent partition matrix, with actual official SDK and exact version reads. */
    public static void originalPartitionCompaction(Path root,boolean two)throws Exception{
        try(var ca=new TestTlsAuthority(root);var wire=OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                ca.root(),ca.issue("partition-paimon","localhost",false)),bytes->{var crc=new CRC64();crc.update(bytes,0,bytes.length);return crc.getValue();},
                Md5Utils::md5AsBase64);var stores=new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture","fixture"),
                TestHttpsEndpoint.trustContext(ca.root()));var p=IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)){
            var trust=root.resolve("paimon-partition-oss.jks");TestHttpsEndpoint.writeTrustStore(trust,ca.root(),"test-fixture".toCharArray());
            p.configureOrdinaryOssCompactionTls(ca.root(),trust);p.allowCatalog("lake","db");p.enableOrdinaryWriteReceipts();
            ProcessPaimonPartitionCompaction.configure(p);
            p.provisionPaimonFirstRead(PaimonQualificationCatalog.oss("lake",WAREHOUSE,wire.endpoint(),false),ProcessPaimonPartitionCompaction.CREATE);
            p.startCoordinatorAndFirstWorker();p.verifyProvisionedPaimon();
            var report=IndependentPaimonCompactionE2ETest.unqualifiedCreate(p,root,"lake");p.enrollPaimonCompaction("lake",report);
            var source=p.paimon("lake");
            var location=ObjectLocation.forRoot("paimon-warehouse",StorageType.OSS,WAREHOUSE,wire.endpoint(),"cn-hangzhou",
                    Map.of("access-key-id","fixture","secret-access-key","fixture"),Map.of("path-style-access","true"));
            ProcessPaimonPartitionCompaction.run(p,two,new ProcessPaimonPartitionCompaction.Native(){
                public void read(PaimonRetainedPublication cut,Snapshot.CommitKind kind,List<String> expected,int groups)throws Exception{
                    verifyOriginal(source,wire,stores,root,location,cut,kind,
                            loaded->ProcessPaimonPartitionCompaction.verify(loaded,cut,kind,expected,groups));
                }
                public void replace(List<PaimonRetainedPublication> cuts)throws Exception{
                    var replaced=new java.util.HashSet<String>();
                    for(var cut:cuts)for(var item:source.original(cut).members()){
                        if(!replaced.add(item.uri()))continue;
                        var path=item.uri().substring(WAREHOUSE.length()+1);
                        var ack=stores.accessor(location.profile()).put(location,path,new ByteArrayInputStream(new byte[]{9}),1,null);
                        assertThat(ack.immutableVersionId()).isNotBlank().isNotEqualTo(item.version());
                    }
                    assertThat(replaced).isNotEmpty();
                }
            });
        }
    }

    private static ObjectLocation location(String endpoint) {
        return ObjectLocation.forRoot("paimon-warehouse", StorageType.OSS, WAREHOUSE, endpoint, "cn-hangzhou",
                Map.of("access-key-id", "fixture", "secret-access-key", "fixture"),
                Map.of("path-style-access", "true"));
    }

    private static void verifyIndex(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Path root, ObjectLocation source) throws Exception {
        var report = IndependentPaimonCompactionE2ETest.unqualifiedCreate(processes, root, "lake");
        assertThat(wire.currentObjects()).isEmpty();
        processes.enrollPaimonCompaction("lake", report);
        var serving = processes.paimon("lake");
        var options = CatalogStorageRoutingContract.originalOssEncryptionOptions(serving.declaration().properties());
        assertThat(options).containsEntry("sse-type", "AES256").containsEntry("path-style-access", "true");
        var indexes = ObjectLocation.forRoot("scalar-index", StorageType.OSS, WAREHOUSE + "/indexes",
                wire.endpoint(), "cn-hangzhou", Map.of(), options);
        var keys = new java.util.HashMap<String, List<Long>>();
        var payloads = new ArrayList<Long>();
        long probe = 9L;
        OriginalData replaced;
        PaimonScalarIndexAssertions.Publication accepted;
        PaimonRetainedPublication original;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute(CREATE_INDEXED);
            for (int start : List.of(1, 17)) {
                var values = new java.util.StringJoiner(",");
                for (int id = start; id < start + 16; id++) values.add("(" + id + "," + (id * 10) + ")");
                sql.execute("INSERT INTO lake.db.docs VALUES " + values);
            }
            original = serving.select(KEY, OptionalLong.empty()).orElseThrow().publication();
            assertThat(original.snapshot()).isEqualTo(2);
            var data = verifyOriginal(serving, wire, stores, root, source, original, Snapshot.CommitKind.APPEND,
                    table -> {
                        keys.putAll(PaimonScalarIndexAssertions.sdkKeys(table, original.snapshot()));
                        var builder = table.newReadBuilder();
                        var plan = builder.newScan().plan();
                        try (var rows = builder.newRead().createReader(plan).toCloseableIterator()) {
                            while (rows.hasNext()) {
                                var row = rows.next();
                                if (row.getLong(0) == probe) payloads.add(row.getLong(1));
                            }
                        }
                    });
            assertThat(payloads).containsExactly(90L);
            assertThat(data).hasSize(4);
            assertThat(keys.values().stream().flatMap(List::stream).sorted().toList())
                    .isEqualTo(java.util.stream.LongStream.rangeClosed(1, 32).boxed().toList());
            // Replace exactly the matching file, so a successful query must read the retained version.
            var matches = keys.entrySet().stream().filter(entry -> entry.getValue().contains(probe)).toList();
            assertThat(matches).hasSize(1);
            var uri = original.root().scope().tableRoot() + "/" + matches.get(0).getKey();
            replaced = data.stream().filter(file -> uri.equals(WAREHOUSE + "/" + file.path()))
                    .findFirst().orElseThrow();
            var replacement = stores.accessor(source.profile()).put(source, replaced.path(),
                    new ByteArrayInputStream(new byte[]{1}), 1, null);
            assertThat(replacement.immutableVersionId()).isNotBlank().isNotEqualTo(replaced.version());
            wire.clearRequests();
            sql.execute("CREATE INDEX idx_append_id ON lake.db.docs (id) USING BTREE FORCE");
            accepted = PaimonScalarIndexAssertions.awaitPublication(serving, original, indexes, keys);
            visible(sql, true);
            var build = List.copyOf(wire.requests());
            for (var file : data) {
                var path = "/fixture-bucket/" + source.key(file.path());
                assertThat(build).filteredOn(r -> path.equals(r.path())).isNotEmpty().allSatisfy(r -> {
                    assertThat(r.method()).isIn("HEAD", "GET");
                    assertThat(r.query()).isEqualTo("versionId=" + file.version());
                }).anyMatch(r -> r.method().equals("GET"));
            }
            for (var artifact : accepted.files().values()) {
                var path = "/fixture-bucket/" + artifact.revision().objectKey();
                assertThat(build).filteredOn(r -> r.method().equals("PUT") && path.equals(r.path())).hasSize(1);
            }
        }
        var pid = processes.coordinatorPid();
        processes.restartStageCoordinatorKeepingWorkers(() -> {});
        assertThat(processes.coordinatorPid()).isNotEqualTo(pid);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            visible(sql, true);
            assertThat(serving.select(KEY, OptionalLong.empty()).orElseThrow().publication()).isEqualTo(original);
            var reopened = PaimonScalarIndexAssertions.awaitPublication(serving, original, indexes, keys);
            assertThat(reopened).isEqualTo(accepted);
            for (var entry : reopened.files().entrySet()) {
                var artifact = entry.getValue();
                var revision = artifact.revision();
                assertThat(wire.historicalObject("/fixture-bucket/" + revision.objectKey(), revision.versionId()))
                        .contains(new OssVersionedObjectFixture.StoredObject(Math.toIntExact(revision.sizeBytes()),
                                artifact.checksum()));
                try (var input = stores.accessor(indexes.profile()).openRevisionRange(
                        indexes, revision, 0, revision.sizeBytes())) {
                    PaimonScalarIndexAssertions.verifyBtree(artifact, input.readAllBytes(), keys.get(entry.getKey()));
                }
            }
            var artifacts = reopened.files().values().stream().map(PaimonScalarIndexAssertions.Artifact::revision)
                    .toList();
            ScalarIndexReadAssertions.replaceIndexHeads(stores, indexes, artifacts);
            ScalarIndexReadAssertions.requireOssRead(processes, sql, wire, artifacts, source.key(replaced.path()),
                    replaced.version(), "payload", probe, payloads.get(0));
            sql.execute("DROP INDEX idx_append_id ON lake.db.docs");
            visible(sql, false);
        }
        PaimonScalarIndexAssertions.verifyReleased(serving, accepted);
        assertThat(processes.reports().forwardingFailures()).isEmpty();
    }

    private static void visible(java.sql.Statement sql, boolean ready) throws java.sql.SQLException {
        try (var rows = sql.executeQuery("SHOW INDEXES FROM lake.db.docs")) {
            int matches = 0;
            while (rows.next()) {
                if ("idx_append_id".equals(rows.getString("index_name"))
                        && !"DROPPED".equals(rows.getString("state"))) {
                    assertThat(rows.getString("state")).isEqualTo("READY");
                    matches++;
                }
            }
            assertThat(matches).isEqualTo(ready ? 1 : 0);
        }
    }

    private static void exercise(IndependentLocalProcesses processes, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Path root, ObjectLocation location, boolean restart) throws Exception {
        var refused = IndependentPaimonCompactionE2ETest.unqualifiedCreate(processes, root, "lake");
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var results = sql.executeQuery("SHOW TABLES IN lake.db")) {
            while (results.next()) assertThat(results.getString("table_name")).isNotEqualTo("docs");
        }
        assertThat(wire.currentObjects()).isEmpty();
        processes.enrollPaimonCompaction("lake", refused);
        var serving = processes.paimon("lake");
        PaimonRetainedPublication first;
        PaimonRetainedPublication latest;
        OriginalData data;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute(CREATE_PK);
            var initial = serving.initial(KEY).orElseThrow();
            assertThat(initial.root().scope().tableRoot()).startsWith(WAREHOUSE + "/");
            assertThat(serving.select(KEY, OptionalLong.empty())).isEmpty();
            sql.execute("INSERT INTO lake.db.docs VALUES (1,11),(2,22)");
            first = serving.select(KEY, OptionalLong.empty()).orElseThrow().publication();
            assertThat(first.root()).isEqualTo(initial.root());
            assertThat(first.snapshot()).isOne();
            var initialFiles = verifyOriginal(serving, wire, stores, root, location, first,
                    Snapshot.CommitKind.APPEND, "1:11", "2:22");
            assertThat(initialFiles).hasSize(1);
            data = initialFiles.get(0);
        }
        if (restart) {
            var previous = processes.coordinatorPid();
            processes.restartStageCoordinatorKeepingWorkers(() -> {});
            assertThat(processes.coordinatorPid()).isNotEqualTo(previous);
            assertThat(serving.select(KEY, OptionalLong.of(first.snapshot())).orElseThrow().publication())
                    .isEqualTo(first);
            verifyOriginal(serving, wire, stores, root, location, first, Snapshot.CommitKind.APPEND, "1:11", "2:22");
        }
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            sql.execute("INSERT INTO lake.db.docs VALUES (1,33),(3,44)");
            latest = serving.select(KEY, OptionalLong.empty()).orElseThrow().publication();
        }
        assertThat(latest.root()).isEqualTo(first.root());
        assertThat(latest.snapshot()).isEqualTo(2L);
        assertThat(latest.revision()).isNotEqualTo(first.revision());
        assertThat(latest.membershipSha256()).isNotEqualTo(first.membershipSha256());
        var inputs = verifyOriginal(serving, wire, stores, root, location, latest,
                Snapshot.CommitKind.APPEND, "1:33", "2:22", "3:44");
        assertThat(inputs).hasSize(2).contains(data).doesNotHaveDuplicates();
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
        verifyOriginal(serving, wire, stores, root, location, historical, Snapshot.CommitKind.APPEND, "1:11", "2:22");
        assertThat(serving.select(KEY, OptionalLong.empty()).orElseThrow().publication()).isEqualTo(latest);
        assertThat(wire.requests()).isNotEmpty().allSatisfy(request -> {
            assertThat(request.method()).isIn("GET", "HEAD");
            assertThat(request.query()).startsWith("versionId=v");
        }).anySatisfy(request -> {
            assertThat(request.path()).isEqualTo("/fixture-bucket/" + location.key(data.path()));
            assertThat(request.method()).isEqualTo("GET");
            assertThat(request.query()).isEqualTo("versionId=" + data.version());
        });
        // Compact after replacement so a latest-key read cannot reproduce the retained rows.
        wire.clearRequests();
        UUID run;
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var receipt = sql.executeQuery("COMPACT lake.db.docs")) {
            assertThat(receipt.next()).isTrue();
            run = UUID.fromString(receipt.getString("task_id"));
            assertThat(receipt.getLong("files_compacted")).isEqualTo(inputs.size());
            assertThat(receipt.getLong("files_produced")).isOne();
            assertThat(receipt.next()).isFalse();
        }
        var compacted = serving.select(KEY, OptionalLong.empty()).orElseThrow().publication();
        assertThat(compacted.snapshot()).isEqualTo(latest.snapshot() + 1);
        assertThat(compacted.revision()).isNotEqualTo(latest.revision());
        assertThat(compacted.membershipSha256()).isNotEqualTo(latest.membershipSha256());
        IndependentPaimonCompactionE2ETest.verifyPublication(serving, latest, compacted, run, 1);
        var requests = List.copyOf(wire.requests());
        for (var input : inputs) {
            assertThat(requests).anySatisfy(request -> {
                assertThat(request.method()).isEqualTo("GET");
                assertThat(request.path()).isEqualTo("/fixture-bucket/" + location.key(input.path()));
                assertThat(request.query()).isEqualTo("versionId=" + input.version());
            });
        }
        var outputs = verifyOriginal(serving, wire, stores, root, location, compacted,
                Snapshot.CommitKind.COMPACT, "1:33", "2:22", "3:44");
        assertThat(outputs).hasSize(1).doesNotContainAnyElementsOf(inputs);
        assertThat(requests.stream().filter(request -> request.method().equals("PUT")
                && request.path().equals("/fixture-bucket/" + location.key(outputs.get(0).path())))).hasSize(1);
        var retained = serving.select(KEY, OptionalLong.of(latest.snapshot())).orElseThrow().publication();
        assertThat(retained).isEqualTo(latest);
        assertThat(verifyOriginal(serving, wire, stores, root, location, retained,
                Snapshot.CommitKind.APPEND, "1:33", "2:22", "3:44")).containsExactlyInAnyOrderElementsOf(inputs);
    }

    private record OriginalData(String path, String version) {}

    private static List<OriginalData> verifyOriginal(ProcessPaimonCatalog serving, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Path root, ObjectLocation location,
            PaimonRetainedPublication publication, Snapshot.CommitKind kind, String... expected) throws Exception {
        return verifyOriginal(serving, wire, stores, root, location, publication, kind, loaded -> {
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
        });
    }

    @FunctionalInterface
    private interface TableOracle {
        void verify(FileStoreTable loaded) throws Exception;
    }

    private static List<OriginalData> verifyOriginal(ProcessPaimonCatalog serving, OssVersionedObjectFixture wire,
            OssObjectStoreAccessorProvider stores, Path root, ObjectLocation location,
            PaimonRetainedPublication publication, Snapshot.CommitKind kind, TableOracle oracle) throws Exception {
        var mirror = Files.createTempDirectory(root, "paimon-");
        var table = mirror.resolve("default.db/docs");
        var prefix = publication.root().scope().tableRoot() + "/";
        var accessor = stores.accessor(location.profile());
        var observed = serving.original(publication);
        try {
            var accepted = observed.request();
            assertThat(accepted.accepted()).isEqualTo(publication);
            var original = accepted.original();
            assertThat(original.parentSnapshot()).isEqualTo(publication.snapshot() - 1);
            var request = PaimonCatalogProposal.newRequestDigest().digest(original.requestWire());
            assertThat(java.util.HexFormat.of().formatHex(request)).isEqualTo(publication.requestSha256());
            var snapshot = JsonSerdeUtil.fromJson(new String(original.requestWire(), StandardCharsets.UTF_8),
                    CommitTableRequest.class).getSnapshot();
            assertThat(snapshot.id()).isEqualTo(publication.snapshot());
            assertThat(snapshot.schemaId()).isEqualTo(publication.root().schemaId());
            assertThat(snapshot.commitKind()).isEqualTo(kind);
            var receipts = observed.members();
            assertThat(receipts).isNotEmpty().hasSize(Math.toIntExact(publication.memberCount()));
            var data = new ArrayList<OriginalData>();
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
                if (path.endsWith(".parquet")) data.add(new OriginalData(path, item.version()));
            }
            assertThat(data).isNotEmpty();
            Files.createDirectories(table.resolve("snapshot"));
            Files.writeString(table.resolve("snapshot/snapshot-" + snapshot.id()), JsonSerdeUtil.toJson(snapshot));
            var options = new Options();
            options.setString("warehouse", mirror.toUri().toString());
            try (var sdk = CatalogFactory.createCatalog(CatalogContext.create(options))) {
                var loaded = (FileStoreTable) sdk.getTable(Identifier.create("default", "docs"));
                assertThat(loaded.latestSnapshot().orElseThrow().id()).isEqualTo(snapshot.id());
                oracle.verify(loaded);
            }
            org.slf4j.LoggerFactory.getLogger(IndependentManagedPaimonOssE2ETest.class).info(
                    "OSS Paimon revision={} snapshot={} membership={} request={} objects={}",
                    publication.revision(), publication.snapshot(), publication.membershipSha256(),
                    publication.requestSha256(), receipts.size());
            return data;
        } finally {
            assertThat(serving.original(publication)).isEqualTo(observed);
        }
    }
}
