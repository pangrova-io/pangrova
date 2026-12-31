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
                    if (ossTarget != null) processes.configureTypedOssWriter(ossTarget);
                    if (oss == null) {
                        processes.configureStageStorage(storage);
                        processes.enableOrdinaryWriteReceipts();
                        processes.configureLocalMaterializedArtifactRoot();
                        IndependentAiProcessesE2ETest.startGeneratedModel(processes, provider);
                    } else {
                        processes.configureGeneratedValuesOss(storage, oss);
                        IndependentAiProcessesE2ETest.startGeneratedModel(processes, provider);
                    }
                    ManagedDatasetCatalogFixture.declare(processes, storage, "spec_catalog", storage.sourceBucket(), "session");
                    createS3SourceCatalog(processes, storage);
                    processes.enrollManagedDatasetSource(storage, CATALOG);
                    if (oss != null) processes.enrollGeneratedValuesOss(oss);
                    if (independentTarget) {
                        if (ossTarget == null) createS3Catalog(processes, storage, TARGET, storage.managedBucket());
                        else createOssTarget(processes, ossTarget);
                        processes.command("CREATE SCHEMA IF NOT EXISTS " + TARGET + ".default", FLIGHT);
                    }
                    processes.command("CREATE SCHEMA IF NOT EXISTS " + CATALOG + ".default", FLIGHT);
                    processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, content VARCHAR, embedding VECTOR("
                            + DIMENSION + ") GENERATED ALWAYS AS (AI_EMBED('" + SharedAiProvider.EMBEDDING_LOGICAL_MODEL
                            + "', content)) EMBEDDING MODE ASYNC)", FLIGHT);
                    var originals = new ArrayList<IndependentGeneratedAppend>();
                    for (int i = 0; i < TEXT.size(); i++) {
                        int rows = i + 1;
                        var append = processes.command("INSERT INTO " + SOURCE + " (id,content) VALUES (" + rows + ", '"
                                + TEXT.get(i) + "')", FLIGHT);
                        originals.add(await("original generated INSERT " + append.queryId()).atMost(Duration.ofMinutes(2))
                                .ignoreException(AssertionError.class).until(() -> IndependentGeneratedAppend.observe(
                                        processes, append.queryId(), CATALOG, "default", "typed_vectors", "embedding", rows),
                                        java.util.Objects::nonNull));
                    }
                    var originalGeneration = originals.get(originals.size() - 1);
                    var generation = originalGeneration.receipt();
                    var snapshots = Map.of(SOURCE, generation.snapshot());
                    var expected = observeSource(processes, provider, generation.snapshot());
                    long before = provider.requestCount("/v1/embeddings");
                    String outputRoot = "s3://" + storage.sourceBucket() + "/warehouse/dataset-artifacts";
                    Path directory;
                    if (oss == null) {
                        requireLocalPublishedArtifact(processes, originalGeneration);
                        directory = processes.startTypedMaterializationProbe(snapshots, outputRoot);
                    } else {
                        replaceLatestOssInputPairs(originalGeneration, oss);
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
                        requireExactS3TypedOutputs(processes, storage, original, storage.sourceBucket(), false)
                                .requireExactRows(expected, full.rows());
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
                    var published = verifyPublic(processes, expected, full, destination, generation.snapshot());
                    var publicManifest = published.manifest();
                    if (independentTarget) {
                        if (ossTarget == null) {
                            requireExactS3TypedOutputs(processes, storage,
                                    publicReceipt(processes, destination, PUBLIC, publicManifest), storage.managedBucket(), true)
                                    .requireExactRows(expected, published.rows());
                        } else {
                            requireExactOssTypedOutput(processes, publicManifest, ossTarget)
                                    .requireExactRows(expected, published.rows());
                            ossTarget.clearRequestsAfterReplacement();
                            processes.restartWorker("local-worker-1");
                        }
                        var reopened = verifyPublic(processes, expected, full, destination, generation.snapshot());
                        assertThat(reopened.manifest()).isEqualTo(publicManifest);
                        assertThat(reopened.rows()).containsExactlyElementsOf(published.rows());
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
        ManagedDatasetCatalogFixture.declare(processes, storage, name, bucket, "warehouse");
    }

    private static void createOssTarget(IndependentLocalProcesses processes, GeneratedValuesOssObjects target)
            throws Exception {
        processes.command("CREATE CATALOG " + TARGET + " WITH ('connector'='lance',"
                + "'warehouse'='oss://" + java.net.URI.create(target.root()).getHost() + "/warehouse',"
                + "'native.storage.oss.endpoint'='" + target.endpoint() + "',"
                + "'native.storage.oss.region'='cn-hangzhou','native.storage.oss.path-style-access'='true',"
                + "'native.storage.oss.tls-enabled'='true','native.storage.oss.access-key'='${ENV:PANGROVA_TEST_DATASET_OSS_ACCESS}',"
                + "'native.storage.oss.secret-key'='${ENV:PANGROVA_TEST_DATASET_OSS_SECRET}')", FLIGHT);
    }

    private static OriginalTypedExportRows requireExactOssTypedOutput(IndependentLocalProcesses processes, String manifest,
            GeneratedValuesOssObjects target) throws Exception {
        var selected = publicReceipt(processes, TARGET, PUBLIC, manifest);
        var rows = new OriginalTypedExportRows(DIMENSION);
        for (var object : tabularOutputs(processes, selected, ExactObjectRevisionRef.Provider.PROVIDER_OSS)) {
            var revision = object.getExactRevision();
            assertThat(object.getOpaqueUri()).startsWith(target.root() + "/v2/tenants/");
            assertThat(object.getS3VersionId()).isEmpty();
            var original = target.readOriginalThenReplaceLatest(object.getOpaqueUri(), object.getSizeBytes(),
                    checksum(object), "OSS", revision.getObjectKey(), revision.getVersionId());
            rows.add(object, original);
        }
        rows.requireRowCount(selected.rows());
        return rows;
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

    private static void requireLocalPublishedArtifact(IndependentLocalProcesses processes,
            IndependentGeneratedAppend generated) throws Exception {
        var uri = java.net.URI.create(generated.stagingUri());
        var local = uri.getScheme() == null ? Path.of(generated.stagingUri()) : Path.of(uri);
        var root = local.toRealPath();
        assertThat(root).startsWith(processes.warehouse().resolve("dataset-artifacts").toRealPath());
        for (var output : generated.objects()) {
            var physical = java.net.URI.create(output.getOpaqueUri());
            var path = (physical.getScheme() == null ? Path.of(output.getOpaqueUri()) : Path.of(physical)).toRealPath();
            assertThat(path).startsWith(root);
            assertThat(output.getSizeBytes()).isBetween(1L, 4L * 1024 * 1024);
            assertThat(Files.size(path)).isEqualTo(output.getSizeBytes());
            try (var input = Files.newInputStream(path)) {
                var bytes = input.readNBytes(Math.toIntExact(output.getSizeBytes()) + 1);
                assertThat(bytes).hasSize(Math.toIntExact(output.getSizeBytes()));
                assertThat(Sha256Digests.sha256Hex(bytes)).isEqualTo(checksum(output));
            }
        }
    }

    private static void replaceLatestOssInputPairs(IndependentGeneratedAppend generated,
            GeneratedValuesOssObjects oss) throws Exception {
        assertThat(generated.stagingUri()).startsWith(oss.root() + "/");
        assertThat(generated.formatMajor()).isEqualTo(3);
        var pairs = new TreeMap<String, java.util.Set<String>>();
        for (var object : generated.objects()) {
            var roles = pairs.computeIfAbsent(object.getSourceObjectId(), ignored -> new java.util.HashSet<>());
            assertThat(roles.add(object.getObjectRole())).isTrue();
            assertThat(object.hasExactRevision()).isTrue();
            var revision = object.getExactRevision();
            assertThat(revision.getProvider()).isEqualTo(ExactObjectRevisionRef.Provider.PROVIDER_OSS);
            assertThat(revision.getScopeSha256().size()).isEqualTo(32);
            assertThat(revision.getSizeBytes()).isEqualTo(object.getSizeBytes());
            oss.readOriginalThenReplaceLatest(object.getOpaqueUri(), object.getSizeBytes(), checksum(object), "OSS",
                    revision.getObjectKey(), revision.getVersionId());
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

    private static OriginalTypedExportRows requireExactS3TypedOutputs(IndependentLocalProcesses processes,
            IndependentStageStorage storage, MixedPublication original, String bucket, boolean replaceLatest) throws Exception {
        var rows = new OriginalTypedExportRows(DIMENSION);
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
            var originalBytes = actual.asByteArray();
            assertThat(originalBytes).hasSize(Math.toIntExact(size));
            assertThat(Sha256Digests.sha256Hex(originalBytes)).isEqualTo(checksum(object));
            rows.add(object, originalBytes);
            if (replaceLatest) {
                var replaced = storage.objects().putObject(request -> request.bucket(bucket)
                        .key(revision.getObjectKey()), software.amazon.awssdk.core.sync.RequestBody.fromBytes(new byte[]{1, 2}));
                assertThat(replaced.versionId()).isNotBlank().isNotEqualTo(revision.getVersionId());
                var historical = storage.objects().getObjectAsBytes(request -> request.bucket(bucket)
                        .key(revision.getObjectKey()).versionId(revision.getVersionId()));
                assertThat(historical.asByteArray()).isEqualTo(originalBytes);
            }
        }
        rows.requireRowCount(original.rows());
        return rows;
    }

    private static Observation verifyPublic(IndependentLocalProcesses processes, Map<Long, List<Integer>> expected,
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
            return new Observation(status.manifestSha256(), fresh.arrowSha256(), fresh.schema(), fresh.rows());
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
            assertThat(schema.findField("id").getType()).as("Original SQL BIGINT id")
                    .isEqualTo(new ArrowType.Int(64, true));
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
                    var id = (Long) root.getVector("id").getObject(i);
                    assertThat(id).as("Non-null BIGINT id").isNotNull();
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
