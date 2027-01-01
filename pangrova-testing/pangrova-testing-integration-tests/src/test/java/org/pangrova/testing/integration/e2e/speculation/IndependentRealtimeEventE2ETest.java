package org.pangrova.testing.integration.e2e.speculation;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.client.http.DatasetClient;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.utility.DockerImageName;
import org.pangrova.testing.testkit.MinioContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import java.io.ByteArrayInputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.io.IOException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.pangrova.common.client.enums.ResultProtocol.GRPC_TLS;

/** Actual HTTP Worker staging and official MemWAL terminal observation in a versioned warehouse. */
@E2ETest
class IndependentRealtimeEventE2ETest extends ContainerTestBase {
    private static final String BUCKET = "fixture-bucket";
    static final String TOPIC = "observed-events";
    private static final String TABLE = "events_catalog.default.orders";

    private static final String RECORD = """
            {"schema":{"type":"struct","fields":[
              {"type":"struct","field":"before","optional":true,"fields":[
                {"type":"int64","field":"id","optional":false},{"type":"string","field":"payload","optional":true}]},
              {"type":"struct","field":"after","optional":true,"fields":[
                {"type":"int64","field":"id","optional":false},{"type":"string","field":"payload","optional":true}]},
              {"type":"string","field":"op","optional":false},
              {"type":"struct","field":"source","fields":[{"type":"string","field":"table"}]}]},
             "payload":{"op":"c","before":null,"after":{"id":42,"payload":"original event"},"source":{"table":"orders"}}}
            """;

    @Test
    void publishesTheAdmittedKafkaRecordBeforeAcknowledgingItsOffset(
            @org.junit.jupiter.api.io.TempDir Path directory) throws Exception {
        runFromOriginalCommit(directory, Scenario.RETAINED_HISTORY);
    }

    @Test
    void mergesOneCommittedShardIntoAnIndependentlyReopenedBase(
            @org.junit.jupiter.api.io.TempDir Path directory) throws Exception {
        runFromOriginalCommit(directory, Scenario.MERGE_BASE);
    }

    @Test
    void aSingleOwnerAcceptsAndFinishesTheBackgroundMergeOnce(
            @org.junit.jupiter.api.io.TempDir Path directory) throws Exception {
        runFromOriginalCommit(directory, Scenario.BACKGROUND_MERGE);
    }

    private enum Scenario { RETAINED_HISTORY, MERGE_BASE, BACKGROUND_MERGE }

    private void runFromOriginalCommit(Path directory, Scenario scenario) throws Exception {
        try (var kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));
                var objects = MinioContainer.create().withExposedPorts(9000)
                        .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                        .withCommand("server", "/data")) {
            kafka.start();
            objects.start();
            String broker = kafka.getBootstrapServers();
            var endpoint = URI.create("http://" + objects.getHost() + ":" + objects.getMappedPort(9000));
            var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin", "minioadmin"));
            try (var s3 = S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                        .addPlugin(software.amazon.awssdk.services.s3.LegacyMd5Plugin.create())
                        .region(Region.US_EAST_1).credentialsProvider(credentials).build();
                    var processes = IndependentLocalProcesses.realtimeEvents(broker);
                    var admin = AdminClient.create(Map.of("bootstrap.servers", broker))) {
                s3.createBucket(request -> request.bucket(BUCKET).objectLockEnabledForBucket(true));
                s3.putBucketVersioning(request -> request.bucket(BUCKET)
                        .versioningConfiguration(version -> version.status(BucketVersioningStatus.ENABLED)));
                admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get(30, TimeUnit.SECONDS);
                try {
                    processes.allowCatalog("events_catalog", "default");
                    processes.enableOrdinaryWriteReceipts();
                    processes.startCoordinatorAndFirstWorker();
                    processes.startSecondWorker();
                    qualifyConditionalCreation(s3);
                    processes.enrollRealtimeEventWorkers(endpoint);
                    String createId = createEvents(processes, endpoint);
                    ingest(processes, broker);
                    await("original Worker publication and the matching source offset")
                            .atMost(Duration.ofSeconds(90)).untilAsserted(() -> verifyReceipt(processes, 1));
                    var original = verifyReceipt(processes, 1);
                    var wal = verifyOriginalEvent(s3, original);
                    processes.useVerifiedRealtimeResults(createId, original.fingerprint(), original.shard(),
                            original.version(), original.writerEpoch(), original.request(), wal.sha256());
                    processes.restartStageCoordinatorKeepingWorkers(() -> retainOriginalVersions(s3));
                    await("successor resolves the exact retired publication without replaying the event")
                            .atMost(Duration.ofSeconds(120)).untilAsserted(() ->
                                    assertThat(verifyReceipt(processes, 1)).isEqualTo(original));
                    assertThat(verifyOriginalEvent(s3, original)).isEqualTo(wal);
                    await("incompatible target is fenced before allocation").atMost(Duration.ofSeconds(45))
                            .untilAsserted(() -> verifyRejectedStream(processes));
                    var unpinned = processes.executeSql("SELECT event_id FROM " + TABLE, GRPC_TLS);
                    assertThat(unpinned.exitCode()).isNotZero();
                    assertThat(unpinned.errors() + unpinned.output()).contains("immutable retained shard selection");
                    verifyFrozenHistory(processes, s3, original, wal, broker, directory, scenario);
                    if (scenario != Scenario.RETAINED_HISTORY) return;
                    sendRecord(broker, RECORD.replace("original event", "x".repeat(131072)), 3);
                    await("over-budget event fences its revision without a fourth commit")
                            .atMost(Duration.ofSeconds(90)).untilAsserted(() ->
                                    verifyStreamFence(processes, 3));
                    verifyFencedCapacity(processes);
                } catch (Exception | Error failure) {
                    failure.addSuppressed(new IllegalStateException(
                            "Realtime event diagnostics at " + processes.retainDiagnostics()));
                    throw failure;
                }
            }
        }
    }

    private static void verifyFencedCapacity(IndependentLocalProcesses processes) throws Exception {
        try (var client = processes.coordinatorClientBuilder().build()) {
            verifyCapacity(client, "FAILED", "INACTIVE");
        }
    }

    private static List<Map<String, String>> retainOriginalVersions(S3Client s3) {
        var versions = new java.util.ArrayList<Map<String, String>>();
        var through = java.time.Instant.now().plus(Duration.ofHours(1));
        for (var version : s3.listObjectVersionsPaginator(r -> r.bucket(BUCKET)).versions()) {
            s3.putObjectRetention(r -> r.bucket(BUCKET).key(version.key()).versionId(version.versionId())
                    .retention(lock -> lock.mode("COMPLIANCE").retainUntilDate(through)));
            var bytes = s3.getObjectAsBytes(r -> r.bucket(BUCKET).key(version.key()).versionId(version.versionId()));
            var response = bytes.response();
            assertThat(response.versionId()).isEqualTo(version.versionId());
            assertThat(response.objectLockModeAsString()).isEqualTo("COMPLIANCE");
            assertThat(response.objectLockRetainUntilDate()).isAfter(through.minusSeconds(1));
            versions.add(Map.of("version", version.versionId(), "key", version.key(),
                    "sha256", org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes.asByteArray()),
                    "retainedUntil", response.objectLockRetainUntilDate().toString()));
        }
        assertThat(versions).isNotEmpty();
        return List.copyOf(versions);
    }

    /** A newer unretained object at the same key must never replace the sealed initialization sidecar. */
    private static void replaceTransactionHead(IndependentLocalProcesses processes, S3Client s3) throws IOException {
        var base = processes.eventHead(TABLE);
        assertThat(base.getRows()).isZero();
        assertThat(base.hasMergedData()).isFalse();
        replaceVersion(s3, base.getTransaction());
    }

    static void replaceVersion(S3Client s3, org.pangrova.protocol.meta.v1.LanceClosedDataFile file) {
        String version = file.getVersionId();
        String key = file.getObjectKey();
        assertThat(s3.headObject(r -> r.bucket(BUCKET).key(key)).versionId()).isEqualTo(version);
        var other = s3.putObject(r -> r.bucket(BUCKET).key(key),
                software.amazon.awssdk.core.sync.RequestBody.fromString("outside retained event base"));
        assertThat(other.versionId()).isNotBlank().isNotEqualTo(version);
        var current = s3.headObject(r -> r.bucket(BUCKET).key(key));
        assertThat(current.versionId()).isEqualTo(other.versionId());
        assertThat(current.objectLockRetainUntilDate()).isNull();
        assertThat(s3.headObject(r -> r.bucket(BUCKET).key(key).versionId(version))
                .objectLockRetainUntilDate()).isAfter(java.time.Instant.now());
    }

    private static void verifyFrozenHistory(IndependentLocalProcesses processes, S3Client s3, Receipt original,
            OriginalWal wal, String broker, Path directory, Scenario scenario) throws Exception {
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        var path = "/v1/training-datasets/events_catalog/default/orders_frozen/versions/1/retained-history";
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var definition = Map.of("source_snapshots", Map.of(TABLE, "2"),
                "source_query", "SELECT event_id, source_record_sha256 FROM " + TABLE,
                "schema", Map.of("event_id", "VARCHAR", "source_record_sha256", "VARCHAR"),
                "lineage", List.of(TABLE), "read_strategy", "SNAPSHOT",
                "retention_until_epoch_ms", java.time.Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli());
        var body = mapper.createObjectNode().put("originalCommitExecutionId", original.execution());
        body.set("definition", mapper.valueToTree(definition));
        assertThat(api.request("POST", path, body).statusCode()).isEqualTo(404);
        processes.enrollRetainedEventWorkers(original.execution(), wal.sha256(), retainOriginalVersions(s3));
        replaceTransactionHead(processes, s3);
        var id = new org.pangrova.common.client.dataset.DatasetVersionId("events_catalog", "default", "orders_frozen", 1);
        var timeout = Duration.ofSeconds(90);
        try (var client = processes.coordinatorClientBuilder().build()) {
            var datasets = client.trainingDatasets();
            var source = datasets.retainedHistorySource("orders_stream");
            assertThat(source.originalCommitExecutionId()).isEqualTo(original.execution());
            assertThat(source.baseSnapshotId()).isEqualTo(2);
            assertThat(source.catalog() + "." + source.schema() + "." + source.table()).isEqualTo(TABLE);
            var progress = new DatasetClient.HistoryProgress(source, 1, 1,
                    original.bytes(),
                    2, 0, null);
            assertThat(datasets.retainedHistoryProgress("orders_stream")).isEqualTo(progress);
            var discovered = processes.cliReceipt(List.of("--dataset-action", "history-source",
                    "--dataset-stream", "orders_stream"), false);
            assertThat(discovered.path("originalCommitExecutionId").asText()).isEqualTo(original.execution());
            var version = datasets.enrollRetainedHistory(id, source.originalCommitExecutionId(), definition, timeout);
            assertThat(version.columns()).containsExactly("event_id", "source_record_sha256");
            assertThat(datasets.enrollRetainedHistory(id, source.originalCommitExecutionId(), definition, timeout))
                    .isEqualTo(version);
            assertThat(api.request("POST", path + "/head/orders_stream", body).statusCode()).isEqualTo(400);
            assertThat(original(processes, original.execution())).isEqualTo(original);
            if (scenario != Scenario.RETAINED_HISTORY) {
                var bad = mapper.createObjectNode().put("manifestSha256", version.manifestSha256())
                        .put("baseVersion", 2);
                assertThat(api.request("POST", path + "/merge-base", bad).statusCode()).isEqualTo(400);
                String execution = mergeBase(client, version, timeout, scenario, processes, directory, body);
                var base = processes.eventHead(TABLE);
                RealtimeBaseOracle.verify(s3, base, directory,
                        execution, wal.eventId(), original.shard());
                var accepted = new DatasetClient.HistoryProgress(source, 1, 1, progress.committedBytes(), 3, 1, 3L);
                assertThat(datasets.retainedHistoryProgress("orders_stream")).isEqualTo(accepted);
                var bytes = new java.io.ByteArrayOutputStream();
                var historical = datasets.exportHistoryStageArrowIpc(version, java.util.Optional.empty(),
                        java.nio.channels.Channels.newChannel(bytes), timeout);
                assertThat(historical.rowCount()).isOne();
                assertThat(historical.indexProgress().baseVersion()).isEqualTo(2);
                verifyFrozenRows(bytes.toByteArray(), wal.eventId());
                retainOriginalVersions(s3);
                for (var file : List.of(base.getManifest(), base.getTransaction(), base.getMergedData())) {
                    replaceVersion(s3, file);
                }
                String record = RECORD.replace("original event", "after base publication");
                sendRecord(broker, record, 1);
                await("the merged generation commits the next event and advances its Kafka offset")
                        .atMost(timeout).untilAsserted(() ->
                                verifyMergedBatch(processes, original));
                var batch = verifyMergedBatch(processes, original);
                assertThat(verifyReceipt(processes, 2)).isEqualTo(original);
                verifyCapacity(client, "RUNNING", "AVAILABLE");
                retainOriginalVersions(s3);
                var latest = datasets.retainedHistorySource("orders_stream");
                assertThat(latest.originalCommitExecutionId()).isEqualTo(batch.execution());
                assertThat(latest.baseSnapshotId()).isEqualTo(3);
                var next = new DatasetClient.HistoryProgress(latest, 1, 1,
                        batch.bytes(),
                        3, 1, null);
                assertThat(datasets.retainedHistoryProgress("orders_stream")).isEqualTo(next);
                var cli = processes.cliReceipt(List.of("--dataset-action", "history-progress",
                        "--dataset-stream", "orders_stream"), false);
                assertThat(mapper.treeToValue(cli, DatasetClient.HistoryProgress.class)).isEqualTo(next);
                var enrolled = processes.stream("orders_stream").orElseThrow().enrollment().orElseThrow();
                var digest = partitionDigest("pangrova.realtime-event.v1",
                        enrolled.getProvider(), enrolled.getIncarnation());
                digest.update(ByteBuffer.allocate(Long.BYTES + Integer.BYTES).putLong(1L).putInt(0).array());
                verifyCommittedHead(datasets, latest, definition, HexFormat.of().formatHex(digest.digest()),
                        record, timeout, processes, directory, historical.indexProgress());
                assertThat(original(processes, batch.execution())).isEqualTo(batch);
                bytes.reset();
                try (var connection = processes.openJdbc()) {
                    var jdbc = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).trainingDatasets();
                    assertThat(jdbc.retainedHistoryProgress("orders_stream")).isEqualTo(next);
                    var reopened = jdbc.enrollRetainedHistory(id, original.execution(), definition, timeout);
                    assertThat(reopened).isEqualTo(version);
                    assertThat(jdbc.exportHistoryStageArrowIpc(reopened, java.util.Optional.empty(),
                            java.nio.channels.Channels.newChannel(bytes), timeout)).isEqualTo(historical);
                    verifyFrozenRows(bytes.toByteArray(), wal.eventId());
                }
                if (scenario == Scenario.MERGE_BASE) {
                    processes.revokeTenantMembership();
                    requireHistoryDenied(api, datasets, version, latest, timeout);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                return;
            }
            var draft = new java.io.ByteArrayOutputStream();
            var candidate = datasets.exportHistoryStageArrowIpc(version, java.util.Optional.empty(),
                    java.nio.channels.Channels.newChannel(draft), timeout);
            assertThat(candidate.rowCount()).isOne();
            var frozen = candidate.indexProgress();
            assertThat(frozen.baseVersion()).isEqualTo(source.baseSnapshotId());
            assertThat(frozen.shardVersion()).isEqualTo(original.version());
            assertThat(frozen.writerEpoch()).isEqualTo(original.writerEpoch());
            assertThat(frozen.indexedSstables()).isOne();
            assertThat(candidate.checkpoint().planSha256()).matches("[0-9a-f]{64}");
            assertThat(candidate.checkpoint().exhausted()).isTrue();
            assertThat(candidate.checkpoint().confirmedPosition()).isEqualTo(-1);
            verifyFrozenRows(draft.toByteArray(), wal.eventId());
            assertThat(datasets.nextHistoryStage(version, candidate.checkpoint(), timeout)).isEmpty();
            String python = System.getProperty("pangrova.e2e.dataset.python");
            if (python != null) {
                processes.verifyInstalledHistoryClient(java.nio.file.Path.of(python), id.name(),
                        mapper.writeValueAsString(definition), original.execution(), wal.eventId(),
                        org.pangrova.common.crypto.Sha256Digests.sha256Hex(RECORD.getBytes(StandardCharsets.UTF_8)),
                        version.manifestSha256(), candidate.checkpoint().planSha256(),
                        candidate.checkpoint().memberId());
            }
            sendRecord(broker, null, 1);
            await("control-only Kafka tombstone commits and advances ACK without a physical stage")
                    .atMost(Duration.ofSeconds(90)).untilAsserted(() -> controlReceipt(processes));
            var control = controlReceipt(processes);
            assertThat(datasets.retainedHistorySource("orders_stream")).isEqualTo(source);
            var interval = mapper.createObjectNode().put("firstExecutionId", original.execution())
                    .put("lastExecutionId", control);
            String rangePath = "/v1/training-datasets/retained-history/sources/orders_stream/range";
            assertThat(api.request("POST", rangePath, interval).statusCode()).isEqualTo(404);
            verifyBackpressure(processes, client, broker, original);
            await("the same stream commits the next batch without changing the original training version")
                    .atMost(Duration.ofSeconds(90)).untilAsserted(() -> verifySuccessor(processes, original));
            verifyCapacity(client, "RUNNING", "AVAILABLE");
            try (var connection = processes.openJdbc()) {
                var jdbc = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).trainingDatasets();
                var reopened = jdbc.enrollRetainedHistory(id, original.execution(), definition, timeout);
                assertThat(reopened).isEqualTo(version);
                var copy = new java.io.ByteArrayOutputStream();
                var read = jdbc.exportHistoryStageArrowIpc(reopened, java.util.Optional.empty(),
                        java.nio.channels.Channels.newChannel(copy), timeout);
                assertThat(read).isEqualTo(candidate);
                assertThat(jdbc.nextHistoryStage(reopened, read.checkpoint(), timeout)).isEmpty();
                verifyFrozenRows(copy.toByteArray(), wal.eventId());
            }
            verifyHistoryCli(processes, directory, mapper.writeValueAsBytes(body), version.manifestSha256(),
                    candidate.checkpoint(), frozen, wal.eventId());
            var latest = datasets.retainedHistorySource("orders_stream");
            assertThat(latest.originalCommitExecutionId()).isEqualTo(verifySuccessor(processes, original));
            interval.put("firstExecutionId", control).put("lastExecutionId", latest.originalCommitExecutionId());
            assertThat(api.request("POST", rangePath, interval).statusCode()).isEqualTo(404);
            retainOriginalVersions(s3);
            assertThat(latest.baseSnapshotId()).isEqualTo(frozen.baseVersion());
            verifyCommittedHead(datasets, latest, definition, wal.successorId(), RECORD.replace("original event",
                    "later event"), timeout, processes, directory, frozen);
            verifyCommittedRange(processes, datasets, source, latest, definition, wal, directory);
            var replay = new org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint(
                    candidate.checkpoint().planSha256(), candidate.checkpoint().memberId(), -1, false);
            draft.reset();
            assertThat(datasets.exportHistoryStageArrowIpc(version, java.util.Optional.of(replay),
                    java.nio.channels.Channels.newChannel(draft), timeout)).isEqualTo(candidate);
            verifyFrozenRows(draft.toByteArray(), wal.eventId());
            org.slf4j.LoggerFactory.getLogger(IndependentRealtimeEventE2ETest.class)
                    .info("Frozen event execution={} wal={} manifest={} plan={} member={}", original.execution(),
                            wal.sha256(), version.manifestSha256(), replay.planSha256(), replay.memberId());
        }
    }

    private static void requireHistoryDenied(IndependentDatasetSnapshotE2ETest.Api api, DatasetClient datasets,
            DatasetClient.RetainedHistory version, DatasetClient.HistorySource latest, Duration timeout)
            throws Exception {
        String path = "/v1/training-datasets/retained-history/sources/orders_stream";
        var bounds = org.pangrova.common.json.JsonMapperFactory.shared().createObjectNode()
                .put("lastExecutionId", latest.originalCommitExecutionId());
        for (var rejection : List.of(api.request("GET", path, null), api.request("GET", path + "/progress", null),
                api.request("POST", path + "/range", bounds))) {
            assertThat(rejection.statusCode()).as(rejection.body()).isEqualTo(403);
            assertThat(rejection.body()).doesNotContain(latest.originalCommitExecutionId(),
                    "committedRows", "committedBytes", "baseRowCount");
        }
        var denied = new java.io.ByteArrayOutputStream();
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> datasets.exportHistoryStageArrowIpc(
                version, java.util.Optional.empty(), java.nio.channels.Channels.newChannel(denied), timeout))
                .isInstanceOf(org.pangrova.common.client.exception.PangrovaClientException.class);
        assertThat(denied.size()).isZero();
    }

    private static String mergeBase(org.pangrova.client.http.PangrovaRestClient client,
            DatasetClient.RetainedHistory version, Duration timeout, Scenario scenario,
            IndependentLocalProcesses processes, Path directory, com.fasterxml.jackson.databind.JsonNode body)
            throws Exception {
        var datasets = client.trainingDatasets();
        if (scenario == Scenario.MERGE_BASE) {
            var merged = datasets.mergeRetainedHistoryBase(version, timeout);
            assertThat(merged.baseVersion()).isEqualTo(2);
            assertThat(merged.publishedVersion()).isEqualTo(3);
            assertThat(merged.rows()).isOne();
            return merged.executionId();
        }
        String key = UUID.randomUUID().toString();
        var receipt = submitBackgroundMerge(processes, directory, body, version, key, timeout);
        var operation = client.resumeQuery(receipt);
        long deadline = Math.addExact(System.currentTimeMillis(), timeout.toMillis());
        var result = operation.awaitStatus(org.pangrova.common.enums.QueryWaitTarget.DRAINED, deadline);
        while (!Boolean.TRUE.equals(result.drained()) && System.currentTimeMillis() < deadline) {
            result = operation.awaitStatus(org.pangrova.common.enums.QueryWaitTarget.DRAINED, deadline);
        }
        assertThat(result.queryId()).isEqualTo(receipt.queryId());
        assertThat(result.state()).isEqualTo("FINISHED");
        assertThat(result.drained()).isTrue();
        var replay = datasets.submitRetainedHistoryBaseMerge(version, key, timeout);
        assertThat(replay.queryId()).isEqualTo(receipt.queryId());
        assertThat(replay.ownerEndpoint().routeTicket().equals(receipt.ownerEndpoint().routeTicket())).isTrue();
        return receipt.queryId();
    }

    private static org.pangrova.common.client.query.SubmitQueryResponse submitBackgroundMerge(
            IndependentLocalProcesses processes, Path directory, com.fasterxml.jackson.databind.JsonNode body,
            DatasetClient.RetainedHistory version, String key, Duration timeout) throws Exception {
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var request = Files.write(directory.resolve("merge-enrollment.json"), mapper.writeValueAsBytes(body));
        var history = processes.cliReceiptOutput(List.of("--dataset-action", "history-enroll",
                "--dataset-catalog", "events_catalog", "--dataset-schema", "default",
                "--dataset-name", "orders_frozen", "--dataset-version", "1",
                "--dataset-history-request", request.toString()), false);
        assertThat(mapper.readValue(Files.readAllBytes(history), DatasetClient.RetainedHistory.class)).isEqualTo(version);
        var file = directory.resolve("background-owner.json");
        try {
            var accepted = processes.cliReceipt(List.of("--query-job-action", "submit-history-merge",
                    "--query-job-receipt", file.toString(), "--idempotency-key", key,
                    "--dataset-history-request", history.toString(), "--query-job-timeout", "90s"), false);
            var saved = mapper.readTree(Files.readAllBytes(file));
            var receipt = mapper.treeToValue(saved.get("submission"),
                    org.pangrova.common.client.query.SubmitQueryResponse.class);
            assertThat(accepted.size()).isEqualTo(4);
            assertThat(accepted.path("accepted").asBoolean()).isTrue();
            assertThat(accepted.path("query_id").asText()).isEqualTo(receipt.queryId());
            assertThat(accepted.path("state").asText()).isEqualTo("QUEUED");
            assertThat(accepted.path("result_disposition").asText()).isEqualTo("PENDING");
            var drained = processes.cliReceipt(List.of("--query-job-action", "await",
                    "--query-job-receipt", file.toString(), "--query-job-target", "drained",
                    "--query-job-timeout", "90s"), false);
            assertThat(drained.path("query_id").asText()).isEqualTo(receipt.queryId());
            assertThat(drained.path("state").asText()).isEqualTo("FINISHED");
            assertThat(drained.path("drained").asBoolean()).isTrue();
            assertThat(drained.toString().contains(receipt.ownerEndpoint().routeTicket())).isFalse();
            assertThat(drained.toString().contains(key)).isFalse();
            try (var connection = processes.openJdbc()) {
                var jdbc = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
                var result = new org.pangrova.client.http.QueryObservation(timeout).await(jdbc.resumeQuery(receipt),
                        org.pangrova.common.enums.QueryWaitTarget.DRAINED);
                assertThat(result.queryId()).isEqualTo(receipt.queryId());
                assertThat(result.state()).isEqualTo("FINISHED");
                assertThat(result.drained()).isTrue();
            }
            return receipt;
        } finally {
            Files.deleteIfExists(file);
            Files.deleteIfExists(file.resolveSibling(file.getFileName() + ".lock"));
        }
    }

    private static void verifyHistoryCli(IndependentLocalProcesses processes, Path directory, byte[] request,
            String manifest, org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint completed,
            org.pangrova.client.http.DatasetClient.HistoryIndexProgress frozen, String eventId)
            throws Exception {
        var file = Files.write(directory.resolve("enrollment.json"), request);
        var options = new java.util.ArrayList<>(List.of("--dataset-catalog", "events_catalog", "--dataset-schema",
                "default", "--dataset-name", "orders_frozen", "--dataset-version", "1",
                "--dataset-history-request", file.toString(), "--dataset-action", "history-enroll"));
        var publication = processes.cliReceipt(options, false);
        assertThat(publication.path("manifestSha256").asText()).isEqualTo(manifest);
        options.set(options.size() - 1, "history-export");
        var output = directory.resolve("frozen.arrow");
        var start = new org.pangrova.common.client.dataset.DatasetPhysicalCheckpoint(
                completed.planSha256(), completed.memberId(), -1, false);
        options.addAll(List.of("--dataset-output", output.toString(), "--dataset-checkpoint", start.token()));
        var receipt = processes.cliReceipt(options, true);
        var bytes = Files.readAllBytes(output);
        assertThat(receipt.path("manifestSha256").asText()).isEqualTo(manifest);
        assertThat(receipt.path("completedCheckpoint").asText()).isEqualTo(completed.token());
        assertThat(org.pangrova.common.json.JsonMapperFactory.shared()
                .treeToValue(receipt.path("indexProgress"), frozen.getClass())).isEqualTo(frozen);
        assertThat(receipt.path("complete").asBoolean()).isTrue();
        assertThat(receipt.path("observedRows").asLong()).isOne();
        assertThat(receipt.path("bytes").asLong()).isEqualTo(bytes.length);
        assertThat(receipt.path("sha256").asText())
                .isEqualTo(org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes));
        verifyFrozenRows(bytes, eventId);
    }

    private static void verifyCommittedHead(org.pangrova.client.http.DatasetClient datasets,
            org.pangrova.client.http.DatasetClient.HistorySource latest, Map<String, ?> definition,
            String eventId, String record, Duration timeout, IndependentLocalProcesses processes, Path directory,
            org.pangrova.client.http.DatasetClient.HistoryIndexProgress frozen) throws Exception {
        var projection = new java.util.HashMap<>(definition);
        projection.remove("source_snapshots");
        String name = latest.baseSnapshotId() == 3 ? "orders_merged" : "orders_head";
        var id = new org.pangrova.common.client.dataset.DatasetVersionId("events_catalog", "default", name, 1);
        var head = datasets.pinRealtimeHead(id, "orders_stream", projection, timeout);
        assertThat(head.source()).isEqualTo(latest);
        assertThat(datasets.pinRealtimeHead(id, "orders_stream", projection, timeout)).isEqualTo(head);
        var request = org.pangrova.common.json.JsonMapperFactory.shared().writeValueAsBytes(
                Map.of("definition", projection));
        var file = Files.write(directory.resolve("head.json"), request);
        var cli = processes.cliReceipt(List.of("--dataset-action", "history-head", "--dataset-stream", "orders_stream",
                "--dataset-catalog", "events_catalog", "--dataset-schema", "default", "--dataset-name", name,
                "--dataset-version", "1", "--dataset-history-request", file.toString()), false);
        assertThat(cli.path("source").path("originalCommitExecutionId").asText())
                .isEqualTo(latest.originalCommitExecutionId());
        assertThat(cli.path("history").path("manifestSha256").asText()).isEqualTo(head.history().manifestSha256());
        var draft = new java.io.ByteArrayOutputStream();
        var result = datasets.exportHistoryStageArrowIpc(head.history(), java.util.Optional.empty(),
                java.nio.channels.Channels.newChannel(draft), timeout);
        assertThat(result.rowCount()).isOne();
        var progress = result.indexProgress();
        assertThat(progress.shardScopeSha256()).isEqualTo(frozen.shardScopeSha256());
        assertThat(progress.baseVersion()).isEqualTo(latest.baseSnapshotId());
        assertThat(progress.shardVersion()).isGreaterThan(frozen.shardVersion());
        assertThat(progress.indexedSstables()).isEqualTo(frozen.indexedSstables() + 1);
        assertThat(progress.physicalCohortSha256()).isNotEqualTo(frozen.physicalCohortSha256());
        assertThat(datasets.nextHistoryStage(head.history(), result.checkpoint(), timeout)).isEmpty();
        verifyEventRows(draft.toByteArray(), eventId, record);
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) {
            processes.verifyInstalledHistoryClient(Path.of(python), id.name(),
                    org.pangrova.common.json.JsonMapperFactory.shared().writeValueAsString(projection),
                    latest.originalCommitExecutionId(), eventId,
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(record.getBytes(StandardCharsets.UTF_8)),
                    head.history().manifestSha256(), result.checkpoint().planSha256(), result.checkpoint().memberId());
        }
        org.slf4j.LoggerFactory.getLogger(IndependentRealtimeEventE2ETest.class)
                .info("Realtime head execution={} event={} manifest={} plan={} member={}",
                        latest.originalCommitExecutionId(), eventId, head.history().manifestSha256(),
                        result.checkpoint().planSha256(), result.checkpoint().memberId());
    }

    private static void verifyCommittedRange(IndependentLocalProcesses processes,
            org.pangrova.client.http.DatasetClient datasets, org.pangrova.client.http.DatasetClient.HistorySource first,
            org.pangrova.client.http.DatasetClient.HistorySource last, Map<String, ?> definition,
            OriginalWal wal, Path directory) throws Exception {
        String start = first.originalCommitExecutionId();
        String end = last.originalCommitExecutionId();
        var timeout = Duration.ofSeconds(90);
        assertThat(datasets.retainedHistoryRange("orders_stream", java.util.Optional.empty(), end, timeout))
                .containsExactly(first, last);
        assertThat(datasets.retainedHistoryRange("orders_stream", java.util.Optional.of(start), start, timeout))
                .containsExactly(first);
        try (var connection = processes.openJdbc()) {
            var jdbc = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).trainingDatasets();
            assertThat(jdbc.retainedHistoryRange("orders_stream", java.util.Optional.of(start), end, timeout))
                    .containsExactly(first, last);
        }
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var request = mapper.createObjectNode().put("firstExecutionId", start).put("lastExecutionId", end);
        var file = Files.write(directory.resolve("range.json"), mapper.writeValueAsBytes(request));
        var cli = processes.cliReceipt(List.of("--dataset-action", "history-range", "--dataset-stream", "orders_stream",
                "--dataset-history-request", file.toString()), false);
        assertThat(cli.isArray()).isTrue();
        assertThat(cli.size()).isEqualTo(2);
        assertThat(cli.get(0).path("originalCommitExecutionId").asText()).isEqualTo(start);
        assertThat(cli.get(1).path("originalCommitExecutionId").asText()).isEqualTo(end);
        var projection = new java.util.HashMap<>(definition);
        projection.remove("source_snapshots");
        verifyRangeExports(processes, datasets, projection, wal, directory, start, end);
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        var path = "/v1/training-datasets/retained-history/sources/orders_stream/range";
        assertThat(api.request("POST", path, request.put("firstExecutionId", end).put("lastExecutionId", start))
                .statusCode()).isEqualTo(404);
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) {
            var later = RECORD.replace("original event", "later event");
            processes.verifyInstalledHistoryRange(Path.of(python), mapper.writeValueAsString(projection), start, end,
                    wal.eventId(), org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                            RECORD.getBytes(StandardCharsets.UTF_8)),
                    wal.successorId(), org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                            later.getBytes(StandardCharsets.UTF_8)));
        }
    }

    private static void verifyRangeExports(IndependentLocalProcesses processes,
            org.pangrova.client.http.DatasetClient datasets, Map<String, ?> projection, OriginalWal wal, Path directory,
            String first, String last) throws Exception {
        var id = new org.pangrova.common.client.dataset.DatasetVersionId("events_catalog", "default", "orders_range", 1);
        var draft = new java.io.ByteArrayOutputStream();
        var timeout = Duration.ofSeconds(120);
        var selected = datasets.exportHistoryRangeArrowIpc(id, "orders_stream", java.util.Optional.of(first), last,
                projection, java.nio.channels.Channels.newChannel(draft), timeout);
        assertThat(selected).extracting(batch -> batch.source().originalCommitExecutionId()).containsExactly(first, last);
        assertThat(selected).extracting(batch -> batch.history().id().version()).containsExactly(1L, 2L);
        assertThat(selected).allSatisfy(batch -> {
            assertThat(batch.rowCount()).isOne();
            assertThat(batch.stageCount()).isOne();
            assertThat(batch.lastCheckpoint().exhausted()).isTrue();
        });
        var bytes = draft.toByteArray();
        verifyRangeRows(bytes, wal);
        try (var connection = processes.openJdbc()) {
            var jdbc = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class).trainingDatasets();
            draft.reset();
            var replay = jdbc.exportHistoryRangeArrowIpc(id, "orders_stream", java.util.Optional.empty(), last,
                    projection, java.nio.channels.Channels.newChannel(draft), timeout);
            assertThat(replay).isEqualTo(selected);
            verifyRangeRows(draft.toByteArray(), wal);
        }
        var mapper = org.pangrova.common.json.JsonMapperFactory.shared();
        var json = mapper.writeValueAsBytes(Map.of(
                "firstExecutionId", first, "lastExecutionId", last, "definition", projection));
        var request = Files.write(directory.resolve("materialize.json"), json);
        var output = directory.resolve("committed-range.arrow");
        var cli = processes.cliReceipt(List.of("--dataset-action", "history-materialize", "--dataset-stream",
                "orders_stream", "--dataset-catalog", id.catalog(), "--dataset-schema", id.schema(),
                "--dataset-name", id.name(), "--dataset-version", "1", "--dataset-history-request",
                request.toString(), "--dataset-output", output.toString()), true);
        assertThat(cli.path("batches")).isEqualTo(mapper.readTree(mapper.writeValueAsBytes(selected)));
        var file = Files.readAllBytes(output);
        assertThat(cli.path("bytes").asLong()).isEqualTo(file.length);
        assertThat(cli.path("sha256").asText()).isEqualTo(org.pangrova.common.crypto.Sha256Digests.sha256Hex(file));
        verifyRangeRows(file, wal);
    }

    private static void verifyRangeRows(byte[] bytes, OriginalWal wal) throws Exception {
        try (var allocator = new RootAllocator(8L * 1024 * 1024);
                var reader = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
            var ids = new java.util.ArrayList<String>();
            var digests = new java.util.ArrayList<String>();
            while (reader.loadNextBatch()) {
                var root = reader.getVectorSchemaRoot();
                for (int i = 0; i < root.getRowCount(); i++) {
                    ids.add(root.getVector("event_id").getObject(i).toString());
                    digests.add(root.getVector("source_record_sha256").getObject(i).toString());
                }
            }
            assertThat(ids).containsExactly(wal.eventId(), wal.successorId());
            var later = RECORD.replace("original event", "later event");
            assertThat(digests).containsExactly(
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(RECORD.getBytes(StandardCharsets.UTF_8)),
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(later.getBytes(StandardCharsets.UTF_8)));
        }
    }

    private static void verifyFrozenRows(byte[] ipc, String eventId) throws Exception {
        verifyEventRows(ipc, eventId, RECORD);
    }

    private static void verifyEventRows(byte[] ipc, String eventId, String record) throws Exception {
        try (var allocator = new RootAllocator(8L * 1024 * 1024);
                var reader = new ArrowStreamReader(new ByteArrayInputStream(ipc), allocator)) {
            assertThat(reader.loadNextBatch()).isTrue();
            var root = reader.getVectorSchemaRoot();
            assertThat(root.getRowCount()).isOne();
            assertThat(root.getVector("event_id").getObject(0).toString()).isEqualTo(eventId);
            assertThat(root.getVector("source_record_sha256").getObject(0).toString()).isEqualTo(
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(record.getBytes(StandardCharsets.UTF_8)));
            assertThat(reader.loadNextBatch()).isFalse();
        }
    }

    /** Qualify only this fixture endpoint before giving the private initializer its conditional client. */
    private static void qualifyConditionalCreation(S3Client s3) {
        var key = "qualification/" + UUID.randomUUID();
        var request = software.amazon.awssdk.services.s3.model.PutObjectRequest.builder()
                .bucket(BUCKET).key(key).ifNoneMatch("*").build();
        String version = s3.putObject(request, software.amazon.awssdk.core.sync.RequestBody.fromString("first"))
                .versionId();
        assertThat(version).isNotBlank().isNotEqualTo("null");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> s3.putObject(
                request, software.amazon.awssdk.core.sync.RequestBody.fromString("conflict")))
                .isInstanceOfSatisfying(software.amazon.awssdk.services.s3.model.S3Exception.class,
                        failure -> assertThat(failure.statusCode()).isEqualTo(412));
        assertThat(s3.getObjectAsBytes(get -> get.bucket(BUCKET).key(key).versionId(version)).asUtf8String())
                .isEqualTo("first");
    }

    private static String createEvents(IndependentLocalProcesses processes, URI endpoint) throws Exception {
        processes.command("CREATE CATALOG events_catalog WITH ('connector'='lance',"
                + "'warehouse'='s3://" + BUCKET + "/warehouse',"
                + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')", GRPC_TLS);
        processes.command("CREATE SCHEMA IF NOT EXISTS events_catalog.default", GRPC_TLS);
        String columns = RealtimeCdcEventSchema.columns().stream()
                .map(c -> "\"" + c.name() + "\" " + c.type().name() + (c.nullable() ? "" : " NOT NULL"))
                .collect(Collectors.joining(", "));
        var create = processes.command("CREATE TABLE " + TABLE + " (" + columns + ", PRIMARY KEY (event_id))"
                + " WITH ('cdc.target.kind'='EVENT_TABLE')", GRPC_TLS);
        var head = processes.eventHead(TABLE);
        assertThat(head.getTableUuid().size()).isEqualTo(16);
        assertThat(head.getMembership().size()).isEqualTo(32);
        assertThat(head.getRows()).isZero();
        assertThat(head.hasManifest() && head.hasTransaction()).isTrue();
        assertThat(head.hasMergedData()).isFalse();
        return create.queryId();
    }

    private static void ingest(IndependentLocalProcesses processes, String broker) throws Exception {
        processes.query("CREATE STREAM wrong_target FROM KAFKA ('bootstrap.servers'='" + broker
                + "', 'topic'='" + TOPIC + "', 'group.id'='wrong-target-test') FORMAT 'debezium-json' INTO "
                + TABLE + " WITH ('cdc.write.privileges'='INSERT')", GRPC_TLS);
        processes.query("CREATE STREAM orders_stream FROM KAFKA ('bootstrap.servers'='" + broker
                + "', 'topic'='" + TOPIC + "', 'group.id'='realtime-event-test') FORMAT 'debezium-json' INTO "
                + TABLE + " WITH ('cdc.write.privileges'='INSERT','cdc.target.kind'='EVENT_TABLE')", GRPC_TLS);
        sendRecord(broker, RECORD, 0);
    }

    private static void sendRecord(String broker, String payload, long offset) throws Exception {
        try (var producer = new KafkaProducer<String, String>(Map.of("bootstrap.servers", broker,
                "key.serializer", StringSerializer.class.getName(), "value.serializer", StringSerializer.class.getName()))) {
            String key = payload == null ? "{\"id\":42}" : null;
            var record = producer.send(new ProducerRecord<>(TOPIC, key, payload)).get(30, TimeUnit.SECONDS);
            assertThat(record.offset()).isEqualTo(offset);
        }
    }

    private static void verifyCapacity(org.pangrova.client.http.PangrovaRestClient client,
            String state, String expected) {
        try (var stream = client.catalogMetadata().describeStream("orders_stream", Duration.ofSeconds(15))) {
            assertThat(stream.next()).isTrue();
            assertThat(stream.row().value("state")).isEqualTo(state);
            assertThat(stream.row().value("target_kind")).isEqualTo("EVENT_TABLE");
            assertThat(stream.row().value("event_worker_capacity")).isEqualTo(expected);
            assertThat(stream.next()).isFalse();
            assertThat(stream.awaitDrained().drained()).isTrue();
        }
    }

    private static void verifyBackpressure(IndependentLocalProcesses processes,
            org.pangrova.client.http.PangrovaRestClient client, String broker, Receipt original) throws Exception {
        verifyCapacity(client, "RUNNING", "AVAILABLE");
        processes.reports().setMembershipUnavailable(true);
        try {
            await("the scheduler loses both fresh Worker heartbeats").atMost(Duration.ofSeconds(40))
                    .pollInterval(Duration.ofSeconds(1))
                    .untilAsserted(() -> verifyCapacity(client, "RUNNING", "BACKPRESSURED"));
            sendRecord(broker, RECORD.replace("original event", "later event"), 2);
            // Cross a full maintenance interval while the broker holds an unacknowledged successor.
            await("the source offset and publication count stay fixed under pressure")
                    .during(Duration.ofSeconds(6)).atMost(Duration.ofSeconds(12))
                    .pollInterval(Duration.ofSeconds(1)).untilAsserted(() -> {
                        assertThat(verifyReceipt(processes, 2)).isEqualTo(original);
                    });
            verifyCapacity(client, "RUNNING", "BACKPRESSURED");
        } finally {
            processes.reports().setMembershipUnavailable(false);
        }
    }

    private static String controlReceipt(IndependentLocalProcesses processes) throws Exception {
        var stream = committed(processes, 2);
        var control = stream.latest();
        assertThat(control.getEvent().getCommittedRows()).isZero();
        assertThat(control.getEvent().getCommittedBytes()).isZero();
        assertThat(control.getEvent().getCommittedStages()).isZero();
        assertThat(control.getEvent().getPreviousEvent()).isEqualTo(stream.history().orElseThrow()
                .getRows(1).getFingerprint());
        var original = stream.original("orders_stream", control);
        var range = original.eventTimeEvidence().orElseThrow().ranges().get(0);
        assertThat(range.controlRecords()).isOne();
        assertThat(range.decodedEnvelopes()).isZero();
        assertThat(processes.streamThrough("orders_stream", control.getQueryId()).history()
                .orElseThrow().getRows(0).getEvent().getTerminalsList()).isEmpty();
        return control.getQueryId();
    }

    private static Receipt verifyMergedBatch(IndependentLocalProcesses processes, Receipt initial) throws Exception {
        return verifyNext(processes, initial, 2, 3);
    }

    private static String verifySuccessor(IndependentLocalProcesses processes, Receipt initial) throws Exception {
        return verifyNext(processes, initial, 3, 2).execution();
    }

    private static Receipt verifyNext(IndependentLocalProcesses processes, Receipt initial,
            long offset, long version) throws Exception {
        var stream = committed(processes, offset);
        var row = stream.latest();
        var event = row.getEvent();
        assertThat(event.getSourceVersion()).isEqualTo(version);
        assertThat(HexFormat.of().formatHex(event.getPreviousEvent().toByteArray())).isEqualTo(initial.fingerprint());
        var receipt = original(processes, row.getQueryId());
        assertThat(receipt.shard()).isEqualTo(initial.shard());
        assertThat(receipt.version()).isGreaterThan(initial.version());
        assertThat(receipt.fingerprint()).isNotEqualTo(initial.fingerprint());
        return receipt;
    }

    private static void verifyRejectedStream(IndependentLocalProcesses processes) throws Exception {
        var stream = processes.stream("wrong_target");
        assertThat(stream).isPresent();
        assertThat(stream.orElseThrow().history()).isEmpty();
        assertThat(stream.orElseThrow().progress()).isEmpty();
        try (var client = processes.coordinatorClientBuilder().build();
                var description = client.catalogMetadata().describeStream("wrong_target", Duration.ofSeconds(15))) {
            assertThat(description.next()).isTrue();
            assertThat(description.row().value("state")).isEqualTo("FAILED");
            assertThat(description.next()).isFalse();
        }
    }

    private static void verifyStreamFence(IndependentLocalProcesses processes, long offset) throws Exception {
        var stream = committed(processes, offset);
        assertThat(stream.history().orElseThrow().getTotal()).isEqualTo(offset);
        verifyFencedCapacity(processes);
    }

    private static ProcessStream committed(IndependentLocalProcesses processes, long offset) throws Exception {
        var selected = processes.stream("orders_stream");
        assertThat(selected).isPresent();
        var stream = selected.orElseThrow();
        assertThat(stream.table()).isEqualTo(TABLE);
        assertThat(stream.progress()).isPresent();
        var progress = stream.progress().orElseThrow();
        assertThat(progress.getPointsCount()).isOne();
        var point = progress.getPoints(0);
        assertThat(point.getTopic()).isEqualTo(TOPIC);
        assertThat(point.getPartition()).isZero();
        assertThat(point.getNext()).isEqualTo(offset);
        var history = stream.history().orElseThrow();
        assertThat(history.getTotal()).isEqualTo(offset);
        assertThat(history.hasBase()).isTrue();
        var latest = stream.latest();
        assertThat(latest.hasEvent()).isTrue();
        assertThat(latest.getEvent().getTerminalsCount()).isZero();
        var source = stream.original("orders_stream", latest);
        assertThat(source.ranges()).hasSize(1);
        var range = source.ranges().get(0);
        assertThat(range.topic()).isEqualTo(TOPIC);
        assertThat(range.partition()).isZero();
        assertThat(range.startOffset()).isEqualTo(offset - 1);
        assertThat(range.endOffset()).isEqualTo(offset);
        var enrollment = stream.enrollment().orElseThrow();
        var physical = source.physicalSource().orElseThrow();
        assertThat(physical.provider()).isEqualTo(enrollment.getProvider());
        assertThat(physical.incarnation()).isEqualTo(enrollment.getIncarnation());
        assertThat(progress.getTableUuid()).isEqualTo(processes.eventHead(TABLE).getTableUuid());
        return stream;
    }

    private static Receipt verifyReceipt(IndependentLocalProcesses processes, long offset) throws Exception {
        var stream = committed(processes, offset);
        var first = stream.history().orElseThrow().getRows(Math.toIntExact(offset - 1));
        assertThat(first.getOrdinal()).isOne();
        assertThat(first.getEvent().getSourceVersion()).isEqualTo(2);
        assertThat(first.getEvent().hasPreviousEvent()).isFalse();
        var original = original(processes, first.getQueryId());
        assertThat(original.fingerprint()).isEqualTo(ProcessStream.fingerprint(first));
        return original;
    }

    record Receipt(String fingerprint, String shard, long version, long writerEpoch, String request,
            String execution, long bytes) {}

    private static Receipt original(IndependentLocalProcesses processes, String execution) throws Exception {
        var stream = processes.streamThrough("orders_stream", execution);
        var original = stream.history().orElseThrow().getRows(0);
        assertThat(original.getQueryId()).isEqualTo(execution);
        var event = original.getEvent();
        assertThat(event.getCommittedRows()).isOne();
        assertThat(event.getCommittedBytes()).isPositive();
        assertThat(event.getTerminalsCount()).isOne();
        var terminal = event.getTerminals(0);
        assertThat(terminal.getRows()).isOne();
        assertThat(terminal.getVersion()).isPositive();
        assertThat(terminal.getWriterEpoch()).isPositive();
        var hex = HexFormat.of();
        return new Receipt(ProcessStream.fingerprint(original), hex.formatHex(terminal.getShardId().toByteArray()),
                terminal.getVersion(), terminal.getWriterEpoch(),
                hex.formatHex(terminal.getNativeRequestSha256().toByteArray()), execution, event.getCommittedBytes());
    }

    private record OriginalWal(String sha256, String eventId, String successorId) {}

    private static OriginalWal verifyOriginalEvent(S3Client s3, Receipt receipt) throws Exception {
        var identity = ByteBuffer.wrap(HexFormat.of().parseHex(receipt.shard()));
        String shard = new UUID(identity.getLong(), identity.getLong()).toString();
        var keys = s3.listObjectsV2Paginator(request -> request.bucket(BUCKET)).contents().stream()
                .map(software.amazon.awssdk.services.s3.model.S3Object::key).toList();
        String bits = Long.toBinaryString(Long.reverse(receipt.version()));
        String manifest = "/" + shard + "/manifest/" + "0".repeat(Long.SIZE - bits.length()) + bits + ".binpb";
        assertThat(keys).filteredOn(key -> key.endsWith(manifest)).hasSize(1);
        var wal = keys.stream().filter(key -> key.contains("/" + shard + "/wal/") && key.endsWith(".arrow")).toList();
        assertThat(wal).as("Original shard WAL among %s", keys).hasSize(1);
        String eventId;
        String successorId;
        byte[] ipc = s3.getObjectAsBytes(r -> r.bucket(BUCKET).key(wal.get(0))).asByteArray();
        try (var allocator = new RootAllocator(8L * 1024 * 1024);
                var reader = new ArrowStreamReader(new ByteArrayInputStream(ipc), allocator)) {
            assertThat(reader.loadNextBatch()).isTrue();
            var root = reader.getVectorSchemaRoot();
            assertThat(root.getRowCount()).isOne();
            assertThat(root.getSchema().getCustomMetadata()).containsEntry("writer_epoch",
                    Long.toString(receipt.writerEpoch()));
            String provider = root.getVector("source_provider").getObject(0).toString();
            String source = root.getVector("source_incarnation").getObject(0).toString();
            var event = partitionDigest("pangrova.realtime-event.v1", provider, source);
            event.update(new byte[Long.BYTES + Integer.BYTES]);
            eventId = HexFormat.of().formatHex(event.digest());
            var successor = partitionDigest("pangrova.realtime-event.v1", provider, source);
            successor.update(ByteBuffer.allocate(Long.BYTES + Integer.BYTES).putLong(2L).putInt(0).array());
            successorId = HexFormat.of().formatHex(successor.digest());
            assertThat(root.getVector("event_id").getObject(0).toString()).isEqualTo(eventId);
            byte[] digest = partitionDigest("pangrova.realtime-shard.v1", provider, source).digest();
            digest[6] = (byte) ((digest[6] & 0x0f) | 0x80);
            digest[8] = (byte) ((digest[8] & 0x3f) | 0x80);
            var bytes = ByteBuffer.wrap(digest);
            assertThat(shard).isEqualTo(new UUID(bytes.getLong(), bytes.getLong()).toString());
            assertThat(root.getVector("decode_ordinal").getObject(0)).isEqualTo(0);
            assertThat(root.getVector("before_image").isNull(0)).isTrue();
            byte[] after = (byte[]) root.getVector("after_image").getObject(0);
            try (var image = new ArrowStreamReader(new ByteArrayInputStream(after), allocator)) {
                assertThat(image.loadNextBatch()).isTrue();
                var row = image.getVectorSchemaRoot();
                assertThat(row.getRowCount()).isOne();
                assertThat(row.getVector("id").getObject(0)).isEqualTo(42L);
                assertThat(row.getVector("payload").getObject(0).toString()).isEqualTo("original event");
                assertThat(image.loadNextBatch()).isFalse();
            }
            assertThat(root.getVector("source_table").getObject(0).toString()).isEqualTo("orders");
            assertThat(root.getVector("topic").getObject(0).toString()).isEqualTo(TOPIC);
            assertThat(root.getVector("partition").getObject(0)).isEqualTo(0);
            assertThat(root.getVector("offset").getObject(0)).isEqualTo(0L);
            assertThat(root.getVector("operation").getObject(0).toString()).isEqualTo("INSERT");
            assertThat(root.getVector("source_record_sha256").getObject(0).toString()).isEqualTo(
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(RECORD.getBytes(StandardCharsets.UTF_8)));
            assertThat(reader.loadNextBatch()).isFalse();
        }
        return new OriginalWal(org.pangrova.common.crypto.Sha256Digests.sha256Hex(ipc), eventId, successorId);
    }

    static MessageDigest partitionDigest(String domain, String provider, String incarnation)
            throws java.security.NoSuchAlgorithmException {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        digest.update(domain.getBytes(StandardCharsets.UTF_8));
        for (String field : List.of(provider, incarnation, TOPIC)) {
            byte[] value = field.getBytes(StandardCharsets.UTF_8);
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.length).array());
            digest.update(value);
        }
        digest.update(new byte[Integer.BYTES]);
        return digest;
    }
}
