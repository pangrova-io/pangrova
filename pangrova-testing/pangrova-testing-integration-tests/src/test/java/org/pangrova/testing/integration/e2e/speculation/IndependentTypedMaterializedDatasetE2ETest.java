package org.pangrova.testing.integration.e2e.speculation;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.TrainingDatasetReadService;
import org.pangrova.protocol.v2.ArtifactObject;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain.MixedPublication;
import org.pangrova.testing.integration.e2e.ai.GeneratedSqlPublicationAssertions;
import org.pangrova.testing.integration.e2e.ai.SharedAiProvider;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/** Actual retained generated source, Native typed export and independent Worker Flight before signed public admission. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentTypedMaterializedDatasetE2ETest extends ContainerTestBase {
    private static final String CATALOG = "typed_source";
    private static final String TARGET = "typed_target";
    private static final String SOURCE = CATALOG + ".default.typed_vectors";
    private static final String PRIVATE = MaterializedDatasetQualificationMain.DATASET + "_typed_";
    private static final String PUBLIC = "typed_materialized_public";
    private static final int DIMENSION = SharedAiProvider.EMBEDDING_DIMENSION;
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final List<String> COLUMNS = List.of("id", "embedding");
    private static final Map<String, String> SCHEMA = Map.of("id", "BIGINT", "embedding", "VECTOR(" + DIMENSION + ")");
    private static final List<String> TEXT = List.of("Red apples", "Blue oceans", "Green forests");

    @Test
    void actualPrivateTypedOutputQualifiesAnIndependentFreshPublicVersion() throws Exception {
        qualifyTyped(null, false, null);
    }

    @Test
    void actualTypedDatasetUsesIndependentS3DestinationAndOriginalSource() throws Exception {
        qualifyTyped(null, true, null);
    }

    @Test
    void privateTypedS3OutputReadsOriginalVersionedOssGeneratedInput(@TempDir Path scratch) throws Exception {
        try (var oss = new GeneratedValuesOssObjects(scratch)) {
            qualifyTyped(oss, false, null);
        }
    }

    @Test
    void actualTypedDatasetUsesIndependentOssDestinationAndOriginalS3Source(@TempDir Path scratch)
            throws Exception {
        try (var target = new GeneratedValuesOssObjects(scratch)) {
            qualifyTyped(null, true, target);
        }
    }

    private static void qualifyTyped(GeneratedValuesOssObjects oss, boolean independentTarget,
            GeneratedValuesOssObjects ossTarget) throws Exception {
        try (var provider = new SharedAiProvider(); var storage = IndependentStageStorage.retainedMedia()) {
            try (var processes = IndependentLocalProcesses.indexed(provider.prepare())) {
                try {
                    processes.allowCatalog(CATALOG);
                    if (independentTarget) processes.allowCatalog(TARGET);
                    if (ossTarget != null) processes.configureTypedOssTargetTrust(ossTarget.ca());
                    if (oss == null) {
                        processes.configureStageStorage(storage);
                        processes.enableOrdinaryWriteReceipts();
                        IndependentAiProcessesE2ETest.startGeneratedTables(processes, provider);
                        processes.enrollOrdinaryWorkers();
                    } else {
                        processes.configureGeneratedValuesOss(storage, oss);
                        IndependentAiProcessesE2ETest.startGeneratedTablesWithConfiguredArtifactRoot(processes, provider);
                        processes.enrollGeneratedValuesOss(oss);
                    }
                    createS3SourceCatalog(processes, storage);
                    if (independentTarget) {
                        if (ossTarget == null) createS3Catalog(processes, storage, TARGET, storage.managedBucket());
                        else createOssTarget(processes, ossTarget);
                        processes.command("CREATE SCHEMA IF NOT EXISTS " + TARGET + ".default", FLIGHT);
                    }
                    processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", FLIGHT);
                    processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, content VARCHAR, embedding VECTOR("
                            + DIMENSION + ") GENERATED ALWAYS AS (AI_EMBED('" + SharedAiProvider.EMBEDDING_LOGICAL_MODEL
                            + "', content)) EMBEDDING MODE ASYNC)", FLIGHT);
                    var db = processes.metadataDataSource();
                    for (int i = 0; i < TEXT.size(); i++) {
                        int rows = i + 1;
                        processes.command("INSERT INTO " + SOURCE + " (id,content) VALUES (" + rows + ", '"
                                + TEXT.get(i) + "')", FLIGHT);
                        await("original generated artifact rows " + rows).atMost(Duration.ofMinutes(2)).untilAsserted(() ->
                                assertThat(GeneratedSqlPublicationAssertions.requireColumnPublished(db, CATALOG,
                                        "typed_vectors", "embedding", rows).workerIncarnations()).isNotEmpty());
                    }
                    var generation = GeneratedSqlPublicationAssertions.requireColumnPublished(db, CATALOG,
                            "typed_vectors", "embedding", TEXT.size());
                    var snapshots = Map.of(SOURCE, generation.snapshot());
                    var expected = observeSource(processes, provider, generation.snapshot());
                    long before = provider.requestCount("/v1/embeddings");
                    String outputRoot = "s3://" + storage.sourceBucket() + "/warehouse/dataset-artifacts";
                    Path directory;
                    if (oss == null) {
                        requireLocalPublishedArtifact(processes, generation.manifestDigest());
                        directory = processes.startTypedMaterializationProbe(snapshots, outputRoot);
                    } else {
                        replaceLatestOssInputPairs(processes, generation.manifestDigest(), oss);
                        directory = processes.startTypedOssInputMaterializationProbe(snapshots, outputRoot);
                        oss.clearRequestsAfterReplacement();
                    }
                    String query = "SELECT id, embedding FROM " + SOURCE;
                    var observation = observePrivateTyped(processes, directory, snapshots, query, expected);
                    var full = observation.full();
                    var range = observation.range();
                    var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                    String privateUrl = "/v1/training-datasets/" + CATALOG + "/default/" + PRIVATE + "rows/versions/1";
                    assertThat(api.request("GET", privateUrl, null).statusCode()).isBetween(400, 599);
                    assertThat(provider.requestCount("/v1/embeddings")).isEqualTo(before);
                    if (oss != null) {
                        oss.requireOriginalNativeReads();
                        var original = JsonMapperFactory.shared().readValue(directory.resolve("rows/published.json").toFile(),
                                MixedPublication.class);
                        assertThat(original.manifest()).isEqualTo(full.manifest());
                        requireExactS3TypedOutputs(processes, storage, original, storage.sourceBucket(), false);
                        // A private observation cannot issue a public typed Dataset role.
                        assertThatThrownBy(() -> publish(processes, snapshots, query, 1))
                                .hasMessageContaining("VECTOR requires");
                        retirePrivate(processes);
                        assertThat(processes.reports().forwardingFailures()).isEmpty();
                        return;
                    }
                    Path report = directory.resolve("typed-acceptance.json");
                    MaterializedDatasetQualificationMain.write(report, Map.of("source", snapshots,
                            "generatedManifest", generation.manifestDigest(), "typedManifest", full.manifest(),
                            "fullArrowSha256", full.arrowSha256(), "rangeArrowSha256", range.arrowSha256(),
                            "emptyArrowSha256", observation.emptyArrowSha256(), "rows", full.rows(),
                            "schema", full.schema().toJson()));
                    String destination = independentTarget ? TARGET : CATALOG;
                    if (independentTarget) {
                        // The test signer only enables the candidate, not a production attestation.
                        // The output bytes and original source proof below determine the actual result.
                        if (ossTarget == null) {
                            processes.restartWithIndependentTypedS3TargetFixture(report,
                                    "s3://" + storage.managedBucket() + "/warehouse/dataset-artifacts");
                        } else {
                            processes.restartWithIndependentTypedOssTargetFixture(report, ossTarget.root());
                        }
                        assertThatThrownBy(() -> publish(processes, snapshots, query, 1))
                                .hasMessageContaining("independently qualified release");
                    } else {
                        processes.restartWithTypedMaterializedAcceptance(report);
                    }
                    assertThat(new IndependentDatasetSnapshotE2ETest.Api(processes).request("GET", privateUrl, null)
                            .statusCode()).isBetween(400, 599);
                    publish(processes, snapshots, query, 1, destination);
                    publish(processes, snapshots, query + " WHERE id=999", 2, destination);
                    var publicManifest = verifyPublic(processes, expected, full, destination, generation.snapshot());
                    if (independentTarget) {
                        if (ossTarget == null) {
                            requireExactS3TypedOutputs(processes, storage, publicManifest,
                                    destination, PUBLIC, storage.managedBucket(), true);
                        } else {
                            requireExactOssTypedOutput(processes, publicManifest, ossTarget);
                            ossTarget.clearRequestsAfterReplacement();
                            processes.restartWorker("local-worker-1");
                        }
                        assertThat(verifyPublic(processes, expected, full, destination, generation.snapshot()))
                                .isEqualTo(publicManifest);
                        if (ossTarget != null) ossTarget.requireOriginalNativeReads();
                    }
                    assertThat(provider.requestCount("/v1/embeddings")).isEqualTo(before);
                    retirePrivate(processes);
                    for (int version : List.of(1, 2)) {
                        processes.query("ALTER TRAINING DATASET " + destination + ".default." + PUBLIC
                                + " RETIRE VERSION " + version, FLIGHT);
                    }
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException("Typed Dataset diagnostics at "
                            + processes.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    private record TypedObservation(Observation full, Observation range, String emptyArrowSha256) {}

    private static TypedObservation observePrivateTyped(IndependentLocalProcesses processes, Path directory,
            Map<String, String> snapshots, String query, Map<Long, List<Integer>> expected) throws Exception {
        var actor = processes.authenticatedFixtureActor();
        MaterializedDatasetQualificationMain.write(directory.resolve("rows/typed.json"),
                new MaterializedDatasetQualificationMain.TypedInput(actor, ProcessSecurityAuthority.TENANT,
                        snapshots, query, SCHEMA, COLUMNS, TEXT.size()));
        var full = consume(processes, directory.resolve("rows"), "full", COLUMNS, expected);
        var range = consume(processes, directory.resolve("rows"), "range", List.of("embedding", "id"), expected);
        assertThat(range.rows()).containsExactlyElementsOf(full.rows().subList(1, full.rows().size() - 1));
        assertThat(range.manifest()).isEqualTo(full.manifest());
        MaterializedDatasetQualificationMain.write(directory.resolve("empty/typed.json"),
                new MaterializedDatasetQualificationMain.TypedInput(actor, ProcessSecurityAuthority.TENANT,
                        snapshots, query + " WHERE id=999", SCHEMA, COLUMNS, 0));
        Path empty = directory.resolve("empty/empty.json");
        await("actual zero-row typed schema").atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                .until(() -> Files.isRegularFile(empty));
        var emptyReceipt = JsonMapperFactory.shared().readValue(empty.toFile(),
                TrainingDatasetLifecycleStore.PublishedArrowSchema.class);
        byte[] emptyIpc = Base64.getDecoder().decode(emptyReceipt.ipcBase64());
        assertThat(Sha256Digests.sha256Hex(emptyIpc)).isEqualTo(emptyReceipt.ipcSha256());
        var emptyObserved = read(emptyIpc, COLUMNS, expected);
        assertThat(emptyObserved.rows()).isEmpty();
        assertThat(emptyObserved.schema()).isEqualTo(full.schema());
        Files.createFile(directory.resolve("empty/empty.consumed"));
        await("private typed observations completed").atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                .until(() -> Files.isRegularFile(directory.resolve("complete")));
        return new TypedObservation(full, range, emptyReceipt.ipcSha256());
    }

    private static void retirePrivate(IndependentLocalProcesses processes) throws Exception {
        for (String name : List.of(PRIVATE + "rows", PRIVATE + "empty")) {
            processes.query("ALTER TRAINING DATASET " + CATALOG + ".default." + name + " RETIRE VERSION 1", FLIGHT);
        }
    }

    private static void createS3SourceCatalog(IndependentLocalProcesses processes, IndependentStageStorage storage)
            throws Exception {
        createS3Catalog(processes, storage, CATALOG, storage.sourceBucket());
    }

    static void createS3Catalog(IndependentLocalProcesses processes, IndependentStageStorage storage,
            String name, String bucket) throws Exception {
        var credential = storage.credentials().resolveCredentials();
        processes.command("CREATE CATALOG " + name + " WITH ('connector'='iceberg','type'='jdbc',"
                + "'uri'='" + processes.hostJdbcUrl().replace("'", "''") + "','jdbc.user'='pangrova',"
                + "'jdbc.password'='pangrova_test','jdbc.schema-version'='V1',"
                + "'warehouse'='s3://" + bucket + "/warehouse',"
                + "'native.storage.s3.endpoint'='" + storage.directEndpoint() + "',"
                + "'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                + "'native.storage.s3.tls-enabled'='true','native.storage.s3.access-key'='"
                + credential.accessKeyId() + "','native.storage.s3.secret-key'='" + credential.secretAccessKey() + "')",
                FLIGHT);
    }

    private static void createOssTarget(IndependentLocalProcesses processes, GeneratedValuesOssObjects target)
            throws Exception {
        processes.command("CREATE CATALOG " + TARGET + " WITH ('connector'='lance',"
                + "'warehouse'='oss://" + java.net.URI.create(target.root()).getHost() + "/warehouse',"
                + "'native.storage.oss.endpoint'='" + target.endpoint() + "',"
                + "'native.storage.oss.region'='cn-hangzhou','native.storage.oss.path-style-access'='true',"
                + "'native.storage.oss.tls-enabled'='true','native.storage.oss.access-key'='"
                + GeneratedValuesOssObjects.WRITE + "','native.storage.oss.secret-key'='"
                + GeneratedValuesOssObjects.WRITE_SECRET + "')", FLIGHT);
    }

    private static void requireExactOssTypedOutput(IndependentLocalProcesses processes, String manifest,
            GeneratedValuesOssObjects target) throws Exception {
        var selected = publicReceipt(processes, TARGET, PUBLIC, manifest);
        for (var object : tabularOutputs(processes, selected, ExactObjectRevisionRef.Provider.PROVIDER_OSS)) {
            var revision = object.getExactRevision();
            assertThat(object.getOpaqueUri()).startsWith(target.root() + "/v2/tenants/");
            assertThat(object.getS3VersionId()).isEmpty();
            target.readOriginalThenReplaceLatest(object.getOpaqueUri(), object.getSizeBytes(), checksum(object),
                    "OSS", revision.getObjectKey(), revision.getVersionId());
        }
    }

    private static MixedPublication publicReceipt(IndependentLocalProcesses processes, String catalog, String dataset,
            String manifest) throws Exception {
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var status = client.trainingDatasets().versionStatus(new DatasetVersionId(catalog, "default", dataset, 1));
            assertThat(status.state()).isEqualTo(DatasetVersionState.PUBLISHED);
            assertThat(status.manifestSha256()).isEqualTo(manifest);
            return new MixedPublication(status.manifestSha256(), status.rowCount(), status.jobId(), status.generation());
        }
    }

    private static List<ArtifactObject> tabularOutputs(IndependentLocalProcesses processes, MixedPublication original,
            ExactObjectRevisionRef.Provider provider) throws Exception {
        var authority = processes.stageAuthority();
        var objects = new ArrayList<ArtifactObject>();
        for (var page : authority.meta().generationReports(authority.coordinator(), original.job())) {
            var work = IndependentMaterializedDatasetE2ETest.nativeReport(page, original.job()).getArtifactWork();
            assertThat(work.getStagingGeneration()).isEqualTo(original.generation());
            for (var object : work.getOutputsList()) {
                if (!object.getObjectRole().equals("TABULAR_DATA")) continue;
                assertThat(object.hasExactRevision()).isTrue();
                var revision = object.getExactRevision();
                assertThat(revision.getProvider()).isEqualTo(provider);
                assertThat(revision.getScopeSha256().size()).isEqualTo(32);
                assertThat(revision.hasSizeBytes()).isTrue();
                assertThat(revision.getSizeBytes()).isEqualTo(object.getSizeBytes());
                assertThat(revision.getVersionId()).isNotBlank().isNotEqualTo("null");
                assertThat(checksum(object)).hasSize(64);
                objects.add(object);
            }
        }
        assertThat(objects).isNotEmpty();
        assertThat(objects).extracting(ArtifactObject::getExactRevision).doesNotHaveDuplicates();
        assertThat(objects.stream().mapToLong(ArtifactObject::getRowCount).sum()).isEqualTo(original.rows());
        assertThat(original.rows()).isEqualTo(TEXT.size());
        return List.copyOf(objects);
    }

    private static String checksum(ArtifactObject object) {
        assertThat(object.getChecksum().getAlgorithm()).isEqualTo(Checksum.Algorithm.ALGORITHM_SHA256);
        return HexFormat.of().formatHex(object.getChecksum().getDigest().toByteArray());
    }

    private static void requireLocalPublishedArtifact(IndependentLocalProcesses processes, String manifest)
            throws Exception {
        try (var connection = processes.metadataDataSource().getConnection(); var query = connection.prepareStatement("""
                SELECT j.staging_uri FROM generated_value_generation_manifests m JOIN artifact_build_jobs j
                    ON j.tenant_id=m.tenant_id AND j.artifact_id=m.artifact_id
                    AND j.staging_generation=m.generation AND j.source_snapshot=m.source_snapshot
                WHERE m.manifest_sha256=? AND j.state='PUBLISHED'
                """)) {
            query.setString(1, manifest);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                var uri = java.net.URI.create(rows.getString(1));
                var local = uri.getScheme() == null ? Path.of(rows.getString(1)) : Path.of(uri);
                assertThat(local.toRealPath()).startsWith(processes.warehouse().resolve("dataset-artifacts").toRealPath());
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void replaceLatestOssInputPairs(IndependentLocalProcesses processes, String manifest,
            GeneratedValuesOssObjects oss) throws Exception {
        var pairs = new TreeMap<String, java.util.Set<String>>();
        try (var connection = processes.metadataDataSource().getConnection(); var query = connection.prepareStatement("""
                SELECT j.staging_uri,o.source_object_id,o.object_role,o.opaque_uri,o.size_bytes,o.checksum_sha256,
                       o.exact_revision_provider,o.exact_revision_key,o.exact_revision_version
                FROM generated_value_generation_manifests m JOIN artifact_build_jobs j
                    ON j.tenant_id=m.tenant_id AND j.artifact_id=m.artifact_id
                    AND j.staging_generation=m.generation AND j.source_snapshot=m.source_snapshot
                JOIN artifact_build_outputs o ON o.tenant_id=j.tenant_id AND o.job_id=j.job_id
                WHERE m.manifest_sha256=? AND m.format_major=3 AND j.state='PUBLISHED'
                """)) {
            query.setString(1, manifest);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    assertThat(rows.getString(1)).startsWith(oss.root() + "/");
                    var roles = pairs.computeIfAbsent(rows.getString(2), ignored -> new java.util.HashSet<>());
                    assertThat(roles.add(rows.getString(3))).isTrue();
                    oss.readOriginalThenReplaceLatest(rows.getString(4), rows.getLong(5), rows.getString(6),
                            rows.getString(7), rows.getString(8), rows.getString(9));
                }
            }
        }
        assertThat(pairs).hasSize(TEXT.size());
        assertThat(pairs.values()).allSatisfy(roles ->
                assertThat(roles).containsExactlyInAnyOrder("GENERATED_VALUES", "ROW_LOCATORS"));
    }

    /** Independently verify the separate original S3 output receipts, not the OSS input provider. */
    static void requireExactS3TypedOutputs(IndependentLocalProcesses processes,
            IndependentStageStorage storage, String manifest, String catalog, String dataset, String bucket, boolean replaceLatest)
            throws Exception {
        requireExactS3TypedOutputs(processes, storage, publicReceipt(processes, catalog, dataset, manifest), bucket,
                replaceLatest);
    }

    private static void requireExactS3TypedOutputs(IndependentLocalProcesses processes, IndependentStageStorage storage,
            MixedPublication original, String bucket, boolean replaceLatest) throws Exception {
        for (var object : tabularOutputs(processes, original, ExactObjectRevisionRef.Provider.PROVIDER_S3)) {
            var revision = object.getExactRevision();
            var uri = java.net.URI.create(object.getOpaqueUri());
            assertThat(uri.getScheme()).isEqualTo("s3");
            assertThat(uri.getHost()).isEqualTo(bucket);
            assertThat(uri.getPath()).startsWith("/warehouse/dataset-artifacts/");
            assertThat(uri.getPath().substring(1)).isEqualTo(revision.getObjectKey());
            assertThat(object.getS3VersionId()).isEqualTo(revision.getVersionId());
            long size = object.getSizeBytes();
            assertThat(size).isBetween(1L, 4L * 1024 * 1024);
            var actual = storage.objects().getObjectAsBytes(request -> request.bucket(bucket)
                    .key(revision.getObjectKey()).versionId(revision.getVersionId()));
            assertThat(actual.response().versionId()).isEqualTo(revision.getVersionId());
            assertThat(actual.asByteArray()).hasSize(Math.toIntExact(size));
            assertThat(Sha256Digests.sha256Hex(actual.asByteArray())).isEqualTo(checksum(object));
            if (replaceLatest) {
                var replaced = storage.objects().putObject(request -> request.bucket(bucket)
                        .key(revision.getObjectKey()), software.amazon.awssdk.core.sync.RequestBody.fromBytes(new byte[]{1, 2}));
                assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(revision.getVersionId());
                var historical = storage.objects().getObjectAsBytes(request -> request.bucket(bucket)
                        .key(revision.getObjectKey()).versionId(revision.getVersionId()));
                assertThat(historical.asByteArray()).isEqualTo(actual.asByteArray());
            }
        }
    }

    private static String verifyPublic(IndependentLocalProcesses processes, Map<Long, List<Integer>> expected,
            Observation full, String destination, String originalSnapshot) throws Exception {
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var datasets = client.trainingDatasets();
            var id = new DatasetVersionId(destination, "default", PUBLIC, 1);
            var emptyId = new DatasetVersionId(destination, "default", PUBLIC, 2);
            await("fresh ordinary signed typed outputs").atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                    .untilAsserted(() -> {
                        assertThat(datasets.versionStatus(id).state()).isEqualTo(DatasetVersionState.PUBLISHED);
                        assertThat(datasets.versionStatus(emptyId).state()).isEqualTo(DatasetVersionState.PUBLISHED);
                    });
            var status = datasets.versionStatus(id);
            var output = new ByteArrayOutputStream();
            assertThat(datasets.exportLogicalRangeArrowIpc(new DatasetRangeRequest(status, 0,
                    TEXT.size(), COLUMNS), Channels.newChannel(output), Duration.ofSeconds(60)))
                    .isEqualTo(TEXT.size());
            var fresh = read(output.toByteArray(), COLUMNS, expected);
            assertThat(fresh.rows()).containsExactlyInAnyOrderElementsOf(full.rows());
            assertThat(fresh.schema()).isEqualTo(full.schema());
            var reopenedEmpty = datasets.versionStatus(emptyId);
            assertThat(reopenedEmpty.rowCount()).isZero();
            var freshEmpty = read(datasets.emptyArrowSchemaStream(reopenedEmpty), COLUMNS, expected);
            assertThat(freshEmpty.rows()).isEmpty();
            assertThat(freshEmpty.schema()).isEqualTo(full.schema());
            assertThat(status.sourceVersions()).containsExactly(new org.pangrova.common.client.dataset.DatasetVersionStatus.SourceVersion(
                    SOURCE, "ICEBERG", originalSnapshot));
            return status.manifestSha256();
        }
    }

    private static Map<Long, List<Integer>> observeSource(IndependentLocalProcesses processes, SharedAiProvider provider,
            String snapshot) throws Exception {
        var observed = new TreeMap<Long, List<Integer>>();
        try (var connection = processes.openJdbc(); var statement = connection.createStatement();
                var rows = statement.executeQuery("SELECT id,embedding FROM " + SOURCE + " FOR VERSION AS OF "
                        + snapshot + " ORDER BY id")) {
            for (int i = 0; i < TEXT.size(); i++) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(1)).isEqualTo(i + 1L);
                float[] independent = provider.directEmbedding(SharedAiProvider.DOCUMENT_PREFIX + TEXT.get(i));
                var vector = rows.getArray(2);
                try {
                    var array = vector.getArray();
                    assertThat(java.lang.reflect.Array.getLength(array)).isEqualTo(DIMENSION);
                    var bits = new ArrayList<Integer>();
                    for (int j = 0; j < DIMENSION; j++) {
                        float value = ((Number) java.lang.reflect.Array.get(array, j)).floatValue();
                        assertThat(value).isFinite().isCloseTo(independent[j], org.assertj.core.data.Offset.offset(0.00001f));
                        bits.add(Float.floatToRawIntBits(value));
                    }
                    observed.put(i + 1L, List.copyOf(bits));
                } finally {
                    vector.free();
                }
            }
            assertThat(rows.next()).isFalse();
        }
        return Map.copyOf(observed);
    }

    record Observation(String manifest, String arrowSha256, Schema schema, List<Long> rows) {}

    private static Observation consume(IndependentLocalProcesses processes, Path directory, String kind,
            List<String> columns, Map<Long, List<Integer>> expected) throws Exception {
        Path receipt = directory.resolve(kind + ".json");
        await("actual typed Flight " + kind).atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                .until(() -> Files.isRegularFile(receipt));
        var opened = JsonMapperFactory.shared().readValue(receipt.toFile(), TrainingDatasetReadService.OpenedRange.class);
        var bytes = new ByteArrayOutputStream();
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            assertThat(client.exportArrowIpc(opened.resultEndpoint(), opened.expiresAtEpochMs(),
                    Channels.newChannel(bytes))).isEqualTo(opened.range().stop() - opened.range().start());
        }
        var observed = read(bytes.toByteArray(), columns, expected);
        Files.createFile(directory.resolve(kind + ".consumed"));
        await("actual typed drain " + kind).atMost(MaterializedDatasetQualificationMain.TIMEOUT)
                .until(() -> Files.isRegularFile(directory.resolve(kind + ".drained")));
        return new Observation(opened.range().manifestSha256(), observed.arrowSha256(), observed.schema(), observed.rows());
    }

    static Observation read(byte[] bytes, List<String> columns, Map<Long, List<Integer>> expected) throws Exception {
        try (var allocator = new RootAllocator(8 * 1024 * 1024);
                var arrow = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
            var schema = arrow.getVectorSchemaRoot().getSchema();
            assertThat(schema.getFields()).extracting(field -> field.getName()).isEqualTo(columns);
            var vector = schema.findField("embedding");
            assertThat(vector.getType()).isEqualTo(ArrowType.List.INSTANCE);
            assertThat(vector.getMetadata()).containsEntry("ARROW:extension:name", "pangrova.vector")
                    .containsEntry("ARROW:extension:metadata", Integer.toString(DIMENSION));
            assertThat(vector.getChildren()).singleElement().satisfies(child -> {
                assertThat(child.getType()).isEqualTo(new ArrowType.FloatingPoint(
                        org.apache.arrow.vector.types.FloatingPointPrecision.SINGLE));
                assertThat(child.isNullable()).isFalse();
            });
            var ids = new ArrayList<Long>();
            while (arrow.loadNextBatch()) {
                var root = arrow.getVectorSchemaRoot();
                for (int i = 0; i < root.getRowCount(); i++) {
                    long id = ((Number) root.getVector("id").getObject(i)).longValue();
                    assertThat(expected).containsKey(id);
                    assertThat(ids).doesNotContain(id);
                    ids.add(id);
                    var actual = (List<?>) root.getVector("embedding").getObject(i);
                    assertThat(actual).hasSize(DIMENSION);
                    assertThat(actual.stream().map(value -> Float.floatToRawIntBits(((Number) value).floatValue())).toList())
                            .containsExactlyElementsOf(expected.get(id));
                }
            }
            return new Observation("", Sha256Digests.sha256Hex(bytes), schema, List.copyOf(ids));
        }
    }

    private static void publish(IndependentLocalProcesses processes, Map<String, String> snapshots, String query,
            int version) throws Exception {
        publish(processes, snapshots, query, version, CATALOG);
    }

    static void publish(IndependentLocalProcesses processes, Map<String, String> snapshots, String query,
            int version, String destination) throws Exception {
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of("source_snapshots", snapshots,
                "source_query", query, "schema", SCHEMA, "lineage", snapshots.keySet(),
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(10)).toEpochMilli(),
                "read_strategy", "MATERIALIZED"));
        processes.query("CREATE TRAINING DATASET " + destination + ".default." + PUBLIC + " VERSION " + version
                + " AS '" + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + destination + ".default." + PUBLIC + " PUBLISH VERSION " + version, FLIGHT);
    }
}
