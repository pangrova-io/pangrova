package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.testing.integration.e2e.ai.GeneratedSqlPublicationAssertions;
import org.pangrova.testing.integration.e2e.ai.SharedAiProvider;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.time.Duration;
import static org.awaitility.Awaitility.await;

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

    @Test
    void actualGeneratedIcebergOssSourcePublishesIndependentS3TypedDataset(@TempDir Path root) throws Exception {
        try (var provider = new SharedAiProvider(); var storage = IndependentStageStorage.retainedMedia();
                var ca = new TestTlsAuthority(root);
                var wire = OssVersionedObjectFixture.nativeOrdinary(TestHttpsEndpoint.serverContext(
                        ca.root(), ca.issue("managed-iceberg", "localhost", false)), bytes -> {
                            var crc = new CRC64();
                            crc.update(bytes, 0, bytes.length);
                            return crc.getValue();
                        }, Md5Utils::md5AsBase64);
                var stores = new OssObjectStoreAccessorProvider(new StaticCredentialsProvider("fixture", "fixture"),
                        TestHttpsEndpoint.trustContext(ca.root()));
                var processes = IndependentLocalProcesses.indexed(provider.prepare())) {
            String source = "lake.default.typed_vectors";
            String target = "typed_target";
            String outputRoot = "s3://" + storage.managedBucket() + "/warehouse/dataset-artifacts";
            var messages = List.of("Red apples", "Blue oceans", "Green forests");
            var expected = new java.util.TreeMap<Long, List<Integer>>();
            storage.trustGeneratedFixture(ca.root());
            processes.configureTypedOssTargetTrust(ca.root());
            processes.configureStageStorage(storage);
            processes.configureScalarArtifacts(outputRoot);
            processes.allowCatalog("lake", "default");
            processes.allowCatalog(target);
            processes.allowModel(SharedAiProvider.EMBEDDING_LOGICAL_MODEL);
            processes.enableOrdinaryWriteReceipts();
            try {
                processes.startCoordinatorAndFirstWorker();
                declareCatalog(processes, wire.endpoint(), false);
                IndependentTypedMaterializedDatasetE2ETest.createS3Catalog(
                        processes, storage, target, storage.managedBucket());
                processes.command("CREATE SCHEMA IF NOT EXISTS " + target + ".default", ResultProtocol.GRPC_TLS);
                var db = processes.metadataDataSource();
                var catalog = new PostgresCatalogDeploymentRepository(db).getCatalogDescriptor("lake")
                        .orElseThrow().sourceDeclaration();
                try (var sdk = new JdbcCatalog(ignored -> new InMemoryFileIO(), null, true)) {
                    sdk.initialize("lake", catalog.properties());
                    sdk.createNamespace(Namespace.of("default"));
                    assertThat(sdk.listTables(Namespace.of("default"))).isEmpty();
                }
                var signedWriter = Files.writeString(root.resolve("original-write.txt"),
                        catalog.deployment() + " empty managed namespace default");
                var candidateReport = Files.writeString(root.resolve("source-and-typed-candidate.txt"),
                        "fixture-only prospective role; actual bounded original source and output proof follows");
                Path local = Files.createDirectory(root.resolve("generated-local")).toRealPath();
                processes.enrollIcebergWritesWithTypedGeneratedOss("lake", signedWriter, local, candidateReport);
                var enrolled = processes.stageWorkerRegistration().workerExecutionIdentity();
                processes.query("CREATE EMBEDDING MODEL \"" + SharedAiProvider.EMBEDDING_LOGICAL_MODEL
                        + "\" (provider='openai-compatible', endpoint='" + provider.endpoint("/v1/embeddings")
                        + "', dimension=" + SharedAiProvider.EMBEDDING_DIMENSION + ", authentication='none', "
                        + "query_prefix='" + SharedAiProvider.QUERY_PREFIX + "', document_prefix='"
                        + SharedAiProvider.DOCUMENT_PREFIX + "', max_batch_size=8, max_requests_per_second=32)",
                        ResultProtocol.GRPC_TLS);
                processes.command("CREATE TABLE " + source + " (id BIGINT, content VARCHAR, embedding VECTOR("
                        + SharedAiProvider.EMBEDDING_DIMENSION + ") GENERATED ALWAYS AS (AI_EMBED('"
                        + SharedAiProvider.EMBEDDING_LOGICAL_MODEL + "', content)) EMBEDDING MODE ASYNC)",
                        ResultProtocol.GRPC_TLS);
                wire.clearRequests();
                for (int i = 0; i < messages.size(); i++) {
                    int rows = i + 1;
                    processes.command("INSERT INTO " + source + " (id,content) VALUES (" + rows + ",'"
                            + messages.get(i) + "')", ResultProtocol.GRPC_TLS);
                    await("exact original OSS generated source map").atMost(Duration.ofMinutes(2)).untilAsserted(() ->
                            assertThat(GeneratedSqlPublicationAssertions.requireColumnPublished(db, "lake",
                                    "typed_vectors", "embedding", rows).workerIncarnations())
                                    .containsExactly(enrolled.incarnationId()));
                    var bits = new ArrayList<Integer>();
                    for (float value : provider.directEmbedding(SharedAiProvider.DOCUMENT_PREFIX + messages.get(i))) {
                        bits.add(Float.floatToRawIntBits(value));
                    }
                    expected.put((long) rows, List.copyOf(bits));
                }
                var generated = GeneratedSqlPublicationAssertions.requireColumnPublished(db, "lake",
                        "typed_vectors", "embedding", messages.size());
                var physicalKey = new SourceTableKey(ProcessSecurityAuthority.TENANT,
                        new SchemaTableName("default", "typed_vectors"));
                var head = new JdbcIcebergOriginalWriteReads(db).parent(catalog.deployment(), physicalKey,
                        OptionalLong.of(Long.parseLong(generated.snapshot())));
                var selected = members(db, head).entrySet().stream().filter(entry -> entry.getKey().endsWith(".parquet"))
                        .map(Map.Entry::getValue).toList();
                assertThat(selected).hasSize(messages.size());
                var initialRequests = List.copyOf(wire.requests());
                for (var member : selected) {
                    assertExactNativeVersion(initialRequests, member.revision());
                }
                // The typed read must reopen original versions, not whichever bytes are at current keys.
                var route = IcebergReservedWritePlan.location(catalog, head.parent().identity().tableRoot());
                for (var member : selected) {
                    var original = member.revision();
                    assertThat(wire.historicalObject("/fixture-bucket/" + original.objectKey(), original.versionId()))
                            .contains(new OssVersionedObjectFixture.StoredObject(
                                    Math.toIntExact(original.sizeBytes()), member.sha256()));
                    var replaced = stores.accessor(route.profile()).put(route,
                            original.objectKey().substring(route.baseKey().length() + 1),
                            new ByteArrayInputStream(new byte[]{1, 2, 3}), 3, null);
                    assertThat(replaced.immutableVersionId()).isNotBlank().isNotEqualTo(original.versionId());
                }
                wire.clearRequests();
                long before = provider.requestCount("/v1/embeddings");
                var snapshots = Map.of(source, generated.snapshot());
                String query = "SELECT id,embedding FROM " + source;
                IndependentTypedMaterializedDatasetE2ETest.publish(processes, snapshots, query, 1, target);
                IndependentTypedMaterializedDatasetE2ETest.publish(processes, snapshots, query + " WHERE id=999",
                        2, target);
                var first = verifyTypedOssSourceOutput(processes, expected, target, generated.snapshot());
                requireTypedTerminalWorker(db, target, enrolled.incarnationId());
                var typedReads = List.copyOf(wire.requests());
                for (var member : selected) {
                    assertExactNativeVersion(typedReads, member.revision());
                }
                assertThat(typedReads).filteredOn(request -> "NATIVE_OSS_PRESIGNED".equals(request.authorization())
                        && request.path().endsWith(".parquet")).allSatisfy(request ->
                        assertThat(request.query()).isNotBlank().startsWith("versionId=v"));
                IndependentTypedMaterializedDatasetE2ETest.requireExactS3TypedOutputs(processes, storage, first,
                        target, "typed_materialized_public", storage.managedBucket(), true);
                processes.restartWorker(processes.stageWorkerRegistration().workerId());
                assertThat(verifyTypedOssSourceOutput(processes, expected, target, generated.snapshot())).isEqualTo(first);
                assertThat(provider.requestCount("/v1/embeddings")).isEqualTo(before);
                for (int version : List.of(1, 2)) {
                    processes.query("ALTER TRAINING DATASET " + target
                            + ".default.typed_materialized_public RETIRE VERSION " + version, ResultProtocol.GRPC_TLS);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Typed generated OSS diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void assertExactNativeVersion(List<OssVersionedObjectFixture.Request> requests,
            org.pangrova.common.file.ExactObjectRevision original) {
        assertThat(requests).anySatisfy(request -> {
            assertThat(request.authorization()).isEqualTo("NATIVE_OSS_PRESIGNED");
            assertThat(request.method()).isEqualTo("GET");
            assertThat(request.path()).isEqualTo("/fixture-bucket/" + original.objectKey());
            assertThat(request.query()).isEqualTo("versionId=" + original.versionId());
        });
    }

    private static String verifyTypedOssSourceOutput(IndependentLocalProcesses processes,
            Map<Long, List<Integer>> expected, String target, String snapshot) throws Exception {
        try (var client = processes.coordinatorClientBuilder().retryPolicy(
                org.pangrova.common.client.session.RetryPolicy.NONE).build()) {
            var datasets = client.trainingDatasets();
            var id = new DatasetVersionId(target, "default", "typed_materialized_public", 1);
            var emptyId = new DatasetVersionId(target, "default", "typed_materialized_public", 2);
            await("exact ordinary typed publications").atMost(Duration.ofMinutes(2)).untilAsserted(() -> {
                assertThat(datasets.versionStatus(id).state()).isEqualTo(DatasetVersionState.PUBLISHED);
                assertThat(datasets.versionStatus(emptyId).state()).isEqualTo(DatasetVersionState.PUBLISHED);
            });
            var status = datasets.versionStatus(id);
            var output = new ByteArrayOutputStream();
            var columns = List.of("id", "embedding");
            assertThat(datasets.exportLogicalRangeArrowIpc(new DatasetRangeRequest(status, 0, expected.size(), columns),
                    Channels.newChannel(output), Duration.ofSeconds(60))).isEqualTo(expected.size());
            var full = IndependentTypedMaterializedDatasetE2ETest.read(output.toByteArray(), columns, expected);
            assertThat(full.rows()).containsExactlyInAnyOrderElementsOf(expected.keySet());
            var empty = datasets.versionStatus(emptyId);
            assertThat(empty.rowCount()).isZero();
            var schema = IndependentTypedMaterializedDatasetE2ETest.read(
                    datasets.emptyArrowSchemaStream(empty), columns, expected);
            assertThat(schema.rows()).isEmpty();
            assertThat(schema.schema()).isEqualTo(full.schema());
            assertThat(status.sourceVersions()).containsExactly(
                    new org.pangrova.common.client.dataset.DatasetVersionStatus.SourceVersion(
                            "lake.default.typed_vectors", "ICEBERG", snapshot));
            return status.manifestSha256();
        }
    }

    private static void requireTypedTerminalWorker(DataSource database, String target, String incarnation)
            throws Exception {
        try (var c = database.getConnection(); var statement = c.prepareStatement("""
                SELECT p.report_bytes, p.report_sha256
                FROM training_dataset_lifecycle d
                JOIN artifact_build_pages p USING(tenant_id,job_id)
                WHERE d.tenant_id=? AND d.catalog_name=? AND d.dataset_name='typed_materialized_public'
                  AND d.version=1 AND d.state='PUBLISHED' AND p.page_kind='RELATIONAL_PARTITION'
                  AND p.state='SUCCEEDED'
                """)) {
            statement.setString(1, ProcessSecurityAuthority.TENANT);
            statement.setString(2, target);
            try (var rows = statement.executeQuery()) {
                int actual = 0;
                while (rows.next()) {
                    byte[] report = rows.getBytes(1);
                    assertThat(Sha256Digests.sha256Hex(report)).isEqualTo(rows.getString(2));
                    var parsed = org.pangrova.protocol.v2.TaskReport.parseFrom(report);
                    assertThat(parsed.getState()).isEqualTo(org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED);
                    assertThat(parsed.getAttempt().getWorkerExecutionIdentity().getIncarnationId())
                            .isEqualTo(incarnation);
                    assertThat(parsed.hasArtifactWork()).isTrue();
                    actual++;
                }
                assertThat(actual).isPositive();
            }
        }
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
