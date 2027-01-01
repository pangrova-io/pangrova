package org.pangrova.testing.integration.e2e.speculation;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Isolated;
import org.pangrova.common.client.dataset.DatasetRangeRequest;
import org.pangrova.common.client.dataset.DatasetVersionId;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.client.session.RetryPolicy;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.DatasetVersionState;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.filesystem.api.profile.StorageProfile;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.worker.function.NativeFunctionConfig;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** Ordinary SQL and Flight with one retained source and a versioned, independently inspected destination. */
@E2ETest
@Isolated
class IndependentMultipartExportE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String SOURCE = "lake.db.docs";
    private static final int ROWS = 1_060_000;

    @Test
    void exportedVersionMatchesOriginalJournalAndPublicRead(@TempDir Path spool) throws Exception {
        try (var storage = new IndependentStageStorage();
                var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            try {
                processes.allowCatalog("lake", "db");
                processes.configureMultipartExport(storage);
                processes.startCoordinatorAndFirstWorker();
                processes.createSourceCatalog();
                long snapshot = source(processes, storage);
                processes.enrollSingletonExportProbe(snapshot);
                var definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                        "source_snapshots", Map.of(SOURCE, Long.toString(snapshot)),
                        "source_query", "SELECT id FROM " + SOURCE,
                        "schema", Map.of("id", "BIGINT"), "lineage", List.of(SOURCE),
                        "retention_until_epoch_ms", Instant.now().plusSeconds(900).toEpochMilli(),
                        "read_strategy", "MATERIALIZED"));
                var evidence = publish(processes, storage, definition, "multipart_probe");
                var source = System.getProperty("pangrova.e2e.dataset.test-source");
                if (source != null) {
                    Path report = spool.resolve("verified-export.json");
                    JsonMapperFactory.shared().writeValue(report.toFile(), evidence);
                    processes.enrollVerifiedSingletonExport(source, report);
                    // A definition is unique within a dataset. Replay the identical snapshot under a fresh name.
                    var replay = publish(processes, storage, definition, "multipart_export");
                    assertThat(replay.get("job")).isNotEqualTo(evidence.get("job"));
                    assertThat(replay.get("version")).isNotEqualTo(evidence.get("version"));
                    assertThat(replay.get("sha256")).isEqualTo(evidence.get("sha256"));
                    assertThat(replay.get("snapshot")).isEqualTo(evidence.get("snapshot"));
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Multipart diagnostics at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static long source(IndependentLocalProcesses processes, IndependentStageStorage storage)
            throws Exception {
        var endpoint = storage.sourceProfile().endpoint();
        var profile = new StorageProfile("dataset_export", StorageType.S3, storage.sourceBucket(), "warehouse",
                endpoint, "us-east-1", Map.of(), Map.of("path-style-access", "true",
                        StorageProfile.ARTIFACT_WRITE_MODE, StorageProfile.VERIFIED_MULTIPART,
                        StorageProfile.SSE_TYPE, "AES256", StorageProfile.EXPECTED_BUCKET_OWNER, "123456789012"));
        var revision = processes.stageAuthority().profile(profile, "spec_process_operator");
        var keys = storage.credentials().resolveCredentials();
        processes.command("CREATE CATALOG lake WITH ('connector'='iceberg','type'='meta','warehouse'='s3://"
                + storage.sourceBucket() + "/warehouse','native.storage.s3.endpoint'='" + endpoint + "',"
                + "'native.storage.s3.region'='us-east-1','native.storage.s3.path-style-access'='true',"
                + "'native.storage.s3.tls-enabled'='true','native.storage.s3.access-key'='" + keys.accessKeyId()
                + "','native.storage.s3.secret-key'='" + keys.secretAccessKey() + "',"
                + "'pangrova.artifact.storage-profile.name'='" + profile.name() + "',"
                + "'pangrova.artifact.storage-profile.incarnation-id'='" + revision.incarnationId() + "',"
                + "'pangrova.artifact.storage-profile.revision'='" + revision.revision() + "')", FLIGHT);
        return IndependentPhysicalDatasetE2ETest.publishSequenceForSql(processes, storage.objects(), ROWS);
    }

    private record Version(String key, String id, long size) {}

    private static List<Version> exports(IndependentStageStorage storage) {
        var versions = new java.util.ArrayList<Version>();
        for (var page : storage.objects().listObjectVersionsPaginator(r -> r.bucket(storage.sourceBucket()))) {
            for (var item : page.versions()) {
                if (item.size() > (8L << 20)) versions.add(new Version(item.key(), item.versionId(), item.size()));
            }
        }
        return versions;
    }

    private static Map<String, Object> publish(IndependentLocalProcesses processes,
            IndependentStageStorage storage, String definition, String name) throws Exception {
        var before = exports(storage);
        String dataset = "spec_catalog.default." + name;
        processes.query("CREATE TRAINING DATASET " + dataset + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + dataset + " PUBLISH VERSION 1", FLIGHT);
        var id = new DatasetVersionId("spec_catalog", "default", name, 1);
        String digest;
        String retainedVersion;
        try (var client = processes.coordinatorClientBuilder().retryPolicy(RetryPolicy.NONE).build()) {
            var datasets = client.trainingDatasets();
            await("multipart adoption").pollInterval(Duration.ofMillis(500)).atMost(Duration.ofSeconds(120))
                    .until(() -> {
                        var state = datasets.versionStatus(id).state();
                        if (state == DatasetVersionState.FAILED) throw new IllegalStateException("Export failed");
                        return state == DatasetVersionState.PUBLISHED;
                    });
            var version = datasets.versionStatus(id);
            assertThat(version.rowCount()).isEqualTo((long) ROWS);
            var candidates = exports(storage);
            candidates.removeAll(before);
            assertThat(candidates).hasSize(1);
            var target = candidates.get(0);
            retainedVersion = target.id();
            assertThat(retainedVersion).isNotBlank().isNotEqualTo("null");
            var head = storage.objects().headObject(r -> r.bucket(storage.sourceBucket())
                    .key(target.key()).versionId(target.id()).partNumber(1));
            assertThat(head.partsCount()).isEqualTo(2);
            assertThat(head.versionId()).isEqualTo(target.id());
            var object = storage.objects().getObjectAsBytes(r -> r.bucket(storage.sourceBucket())
                    .key(target.key()).versionId(target.id()));
            assertThat(object.response().versionId()).isEqualTo(target.id());
            var bytes = object.asByteArray();
            assertThat((long) bytes.length).isEqualTo(target.size()).isGreaterThan(8L << 20);
            digest = Sha256Digests.sha256Hex(bytes);
            var parts = new ByteArrayOutputStream(bytes.length);
            for (int number : List.of(1, 2)) {
                var part = storage.objects().getObjectAsBytes(r -> r.bucket(storage.sourceBucket())
                        .key(target.key()).versionId(target.id()).partNumber(number));
                assertThat(part.response().versionId()).isEqualTo(target.id());
                assertThat(part.response().partsCount()).isEqualTo(2);
                parts.writeBytes(part.asByteArray());
            }
            assertThat(Sha256Digests.sha256Hex(parts.toByteArray())).isEqualTo(digest);
            var result = new ByteArrayOutputStream();
            var range = new DatasetRangeRequest(version, ROWS - 10, ROWS, List.of("id"));
            assertThat(datasets.exportLogicalRangeArrowIpc(range, Channels.newChannel(result),
                    Duration.ofSeconds(60))).isEqualTo(10);
            try (var allocator = new RootAllocator(32L << 20);
                    var reader = new ArrowStreamReader(new ByteArrayInputStream(result.toByteArray()), allocator)) {
                long expected = ROWS - 10;
                while (reader.loadNextBatch()) {
                    var ids = (BigIntVector) reader.getVectorSchemaRoot().getVector("id");
                    for (int i = 0; i < ids.getValueCount(); i++) assertThat(ids.get(i)).isEqualTo(expected++);
                }
                assertThat(expected).isEqualTo(ROWS);
            }
            return Map.of("job", version.jobId(), "manifest", version.manifestSha256(),
                    "snapshot", version.sourceVersions().get(0).snapshot(), "version", retainedVersion,
                    "sha256", digest, "rows", ROWS, "rangeSha256", Sha256Digests.sha256Hex(result.toByteArray()));
        }
    }
}
