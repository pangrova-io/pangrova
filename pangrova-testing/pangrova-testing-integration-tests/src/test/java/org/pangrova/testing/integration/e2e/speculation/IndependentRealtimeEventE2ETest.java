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
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.metadata.security.MetadataTableControlPolicyProjections;
import org.pangrova.persistence.ai.postgresql.embedding.JdbcCurrentModelAuthority;
import org.pangrova.persistence.catalog.postgresql.source.JdbcManagedSourceCatalog;
import org.pangrova.persistence.query.postgresql.coordination.JdbcExecutionTransactionFence;
import org.pangrova.persistence.workflow.postgresql.security.PostgresTableControlWriteAuthority;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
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
import java.sql.SQLException;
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
                    processes.enrollRealtimeEventWorkers();
                    String createId = createEvents(processes, endpoint);
                    CdcJournalCompletionFault.rejectJournalCompletion(processes);
                    ingest(processes, broker);
                    await("terminal shard before source acknowledgement").atMost(Duration.ofSeconds(90))
                            .untilAsserted(() -> verifyReceipt(processes, "PENDING", 0));
                    var original = verifyReceipt(processes, "PENDING", 0);
                    var wal = verifyOriginalEvent(s3, original);
                    processes.useVerifiedRealtimeResults(createId, original.fingerprint(), original.shard(),
                            original.version(), original.writerEpoch(), original.request(), wal.sha256());
                    // Drain membership traffic during the forced outage and require both original
                    // Worker incarnations to acknowledge the successor Coordinator before recovery.
                    processes.restartStageCoordinatorKeepingWorkers(() ->
                            CdcJournalCompletionFault.dropCompletionTrigger(processes));
                    await("successor confirms the original frozen shard and acknowledges one offset")
                            .atMost(Duration.ofSeconds(120)).untilAsserted(() ->
                                    assertThat(verifyReceipt(processes, "COMMITTED", 1)).isEqualTo(original));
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
                                    verifyStreamFence(processes, "staging budget", 3, 3));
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
    private static void replaceTransactionHead(IndependentLocalProcesses processes, S3Client s3) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT m.transaction_object_key,m.transaction_version_id
                        FROM managed_source_mutation_preparations m
                        JOIN managed_source_mutation_intents i ON i.execution_id=m.execution_id
                        WHERE i.operation='INITIALIZE_REALTIME_EVENT' AND i.catalog_name='events_catalog'
                            AND i.schema_name='default' AND i.table_name='orders'
                        """);
                var rows = statement.executeQuery()) {
            assertThat(rows.next()).isTrue();
            String key = rows.getString(1);
            String version = rows.getString(2);
            assertThat(rows.next()).isFalse();
            assertThat(key).contains("/_transactions/1-").endsWith(".txn");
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
    }

    /** Reopen the actual original catalog page using the existing Dataset hold after the sidecar head changed. */
    private static void verifyOriginalCatalogPage(IndependentLocalProcesses processes, Receipt original)
            throws Exception {
        var db = processes.metadataDataSource();
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT r.tenant_id,r.cdc_stream_id,r.cdc_source_epoch,r.cdc_source_provider,r.cdc_source_incarnation,
                       h.owner_namespace,h.owner_generation,h.owner_attempt,m.request_bytes,m.transaction_version_id,
                       s.object_version,r.realtime_merge_base,p.manifest_sha256,p.schema_sha256
                FROM write_commit_receipts r
                JOIN managed_source_retained_snapshot_pins h ON h.fingerprint=r.realtime_merge_base
                    AND h.tenant_id=r.tenant_id AND h.released_at IS NULL
                JOIN managed_source_publications p ON p.fingerprint=h.fingerprint
                JOIN managed_source_mutation_preparations m ON m.fingerprint=h.fingerprint
                JOIN write_commit_reserved_objects s ON s.execution_id=r.query_id AND s.realtime_event_slot IS NOT NULL
                WHERE r.commit_fingerprint=? AND r.query_id=? AND r.state='COMMITTED'
                    AND h.owner_namespace LIKE 'training-dataset:%' AND h.published_version=2
                """)) {
            query.setString(1, original.fingerprint());
            query.setString(2, original.execution());
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                var binding = PrepareRealtimeEventInitializationRequest.parseFrom(row.getBytes("request_bytes"))
                        .getCatalog();
                var deployment = new SourceCatalogDeployment(binding.getCatalogName(),
                        binding.getCatalogIncarnationId(), binding.getCatalogRevision());
                var key = new SourceTableKey(row.getString("tenant_id"), new SchemaTableName("default", "orders"));
                var pin = new SnapshotPinOwner(row.getString("owner_namespace"), row.getInt("owner_generation"),
                        row.getString("owner_attempt")).requireTrainingDataset();
                var catalog = new JdbcManagedSourceCatalog(db, deployment,
                        ignored -> { throw new AssertionError("History read requested a mutation lease"); },
                        new JdbcExecutionTransactionFence(), new JdbcCurrentModelAuthority(),
                        new PostgresTableControlWriteAuthority(new MetadataTableControlPolicyProjections()));
                var identity = new SourceRetentionIdentity(2, row.getString("realtime_merge_base"),
                        HexFormat.of().formatHex(row.getBytes("manifest_sha256")),
                        HexFormat.of().formatHex(row.getBytes("schema_sha256")));
                var base = catalog.validateRetainedSnapshot(key, identity, pin).reference();
                assertThat(base.membershipId()).isEqualTo(row.getString("realtime_merge_base"));
                var retained = new RealtimeEventHistoryAuthority.Selection(key, base, pin, original.fingerprint(),
                        row.getString("cdc_stream_id"), row.getString("cdc_source_epoch"),
                        new CdcSourceIncarnation(row.getString("cdc_source_provider"),
                                row.getString("cdc_source_incarnation")));
                var page = catalog.readRetainedEventStagePage(retained, "", 2);
                page.requireSelection(retained, "", 2, NativeDatasetReadReceiptPort.ReadPlanningLimits.standard());
                assertThat(page.nextStageSha256()).isEmpty();
                assertThat(page.transaction().revision().versionId())
                        .isEqualTo(row.getString("transaction_version_id"));
                assertThat(page.stages()).hasSize(1);
                var stage = page.stages().get(0);
                assertThat(stage.shardVersion()).isEqualTo(original.version());
                assertThat(stage.writerEpoch()).isEqualTo(original.writerEpoch());
                assertThat(stage.original().versionId()).isEqualTo(row.getString("object_version"));
                var wire = NativeRealtimeHistoryReadCodec.stage(retained, stage, binding);
                var observed = NativeRealtimeHistoryReadCodec.requireStage(wire, binding);
                assertThat(observed.membershipId()).isEqualTo(base.membershipId());
                assertThat(wire.getShardVersion()).isEqualTo(stage.shardVersion());
                assertThat(wire.getWriterEpoch()).isEqualTo(stage.writerEpoch());
                assertThat(wire.getStagedFragment().getRevision().getVersionId())
                        .isEqualTo(stage.original().versionId());
                assertThat(row.next()).isFalse();
            }
        }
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
                    RealtimeBaseOracle.stagedBytes(s3, processes.metadataDataSource(), original.execution()),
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
            verifyOriginalCatalogPage(processes, original);
            if (scenario != Scenario.RETAINED_HISTORY) {
                var bad = mapper.createObjectNode().put("manifestSha256", version.manifestSha256())
                        .put("baseVersion", 2);
                assertThat(api.request("POST", path + "/merge-base", bad).statusCode()).isEqualTo(400);
                String execution = mergeBase(client, version, timeout, scenario, processes, directory, body);
                RealtimeBaseOracle.verify(s3, processes.metadataDataSource(), directory,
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
                RealtimeBaseOracle.replaceMergedHeads(s3, processes.metadataDataSource(), execution);
                String record = RECORD.replace("original event", "after base publication");
                sendRecord(broker, record, 1);
                await("the merged generation commits the next event and advances its Kafka offset")
                        .atMost(timeout).untilAsserted(() ->
                                RealtimeBaseOracle.verifyMergedBatch(processes, original, execution));
                var batch = RealtimeBaseOracle.verifyMergedBatch(processes, original, execution);
                assertThat(verifyReceipt(processes, "COMMITTED", 2)).isEqualTo(original);
                verifyCapacity(client, "RUNNING", "AVAILABLE");
                retainOriginalVersions(s3);
                var latest = datasets.retainedHistorySource("orders_stream");
                assertThat(latest.originalCommitExecutionId()).isEqualTo(batch.execution());
                assertThat(latest.baseSnapshotId()).isEqualTo(3);
                var next = new DatasetClient.HistoryProgress(latest, 1, 1,
                        RealtimeBaseOracle.stagedBytes(s3, processes.metadataDataSource(), batch.execution()),
                        3, 1, null);
                assertThat(datasets.retainedHistoryProgress("orders_stream")).isEqualTo(next);
                var cli = processes.cliReceipt(List.of("--dataset-action", "history-progress",
                        "--dataset-stream", "orders_stream"), false);
                assertThat(mapper.treeToValue(cli, DatasetClient.HistoryProgress.class)).isEqualTo(next);
                verifyCommittedHead(datasets, latest, definition, batch.eventId(), record, timeout,
                        processes, directory, historical.indexProgress());
                RealtimeBaseOracle.verifyMergedPage(processes, batch);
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
                    verifyHistoryPolicies(processes, api, datasets, version, next, timeout, wal.eventId());
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                return;
            }
            var committedPage = interruptFirstPublication(processes, api, path, version.manifestSha256());
            var draft = new java.io.ByteArrayOutputStream();
            var candidate = datasets.exportHistoryStageArrowIpc(version, java.util.Optional.empty(),
                    java.nio.channels.Channels.newChannel(draft), timeout);
            assertThat(candidate.rowCount()).isOne();
            var frozen = candidate.indexProgress();
            assertThat(frozen.baseVersion()).isEqualTo(source.baseSnapshotId());
            assertThat(frozen.shardVersion()).isEqualTo(original.version());
            assertThat(frozen.writerEpoch()).isEqualTo(original.writerEpoch());
            assertThat(frozen.indexedSstables()).isOne();
            assertThat(physicalPage(processes, version.manifestSha256(), "SEALED")).isEqualTo(committedPage);
            assertThat(candidate.checkpoint().planSha256()).isEqualTo(committedPage.plan());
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
            CdcJournalCompletionFault.holdSuccessor(processes);
            try (var reader = processes.metadataDataSource().getConnection()) {
                reader.setAutoCommit(false);
                try (var gate = reader.createStatement()) {
                    gate.execute("SELECT pg_advisory_xact_lock(161, 66)");
                    verifyBackpressure(processes, client, broker, original);
                    await("pending successor before journal completion").atMost(Duration.ofSeconds(90))
                            .until(() -> CdcJournalCompletionFault.successorAwaitingCommit(reader));
                    assertThat(datasets.retainedHistorySource("orders_stream")).isEqualTo(source);
                    assertThat(datasets.retainedHistoryProgress("orders_stream")).isEqualTo(progress);
                    assertThat(datasets.retainedHistoryRange("orders_stream", java.util.Optional.empty(),
                            source.originalCommitExecutionId(), timeout)).containsExactly(source);
                    assertThat(CdcJournalCompletionFault.successorAwaitingCommit(reader)).isTrue();
                } finally {
                    reader.rollback();
                }
            }
            await("the same stream commits the next batch without changing the original training version")
                    .atMost(Duration.ofSeconds(90)).untilAsserted(() -> verifySuccessor(processes, original));
            CdcJournalCompletionFault.dropCompletionTrigger(processes);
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

    private static void verifyHistoryPolicies(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, DatasetClient datasets, DatasetClient.RetainedHistory version,
            DatasetClient.HistoryProgress latest, Duration timeout, String eventId) throws Exception {
        var db = processes.metadataDataSource();
        var table = new org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore(db)
                .find("events_catalog", "default", "orders").orElseThrow().tableId();
        var filters = new org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore(db);
        var masks = new org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore(db);
        filters.savePolicy(new org.pangrova.security.api.rowfilter.RowPolicy(0, "hide_events", "events_catalog",
                "default", "orders", "FALSE", List.of(), true, 1, table));
        var policy = filters.getPolicies(table).stream().filter(item -> item.policyName().equals("hide_events"))
                .findFirst().orElseThrow();
        try {
            requireHistoryDenied(api, datasets, version, latest.source(), timeout);
        } finally {
            filters.deletePolicy(policy.policyId());
        }
        masks.saveColumnMask(new org.pangrova.security.api.mask.ColumnMask(0, "mask_events", "events_catalog",
                "default", "orders", "event_id", "'masked'", List.of(), List.of(), true, table));
        var mask = masks.getTableMasks("events_catalog", "default", "orders").stream()
                .filter(item -> item.maskName().equals("mask_events")).findFirst().orElseThrow();
        try {
            requireHistoryDenied(api, datasets, version, latest.source(), timeout);
        } finally {
            masks.deleteMask(mask.maskId());
        }
        assertThat(datasets.retainedHistoryProgress("orders_stream")).isEqualTo(latest);
        var restored = new java.io.ByteArrayOutputStream();
        var original = datasets.exportHistoryStageArrowIpc(version, java.util.Optional.empty(),
                java.nio.channels.Channels.newChannel(restored), timeout);
        assertThat(original.indexProgress().baseVersion()).isEqualTo(2);
        verifyFrozenRows(restored.toByteArray(), eventId);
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

    private record CommittedPage(String plan, String digest, String transaction) {}

    /** Fail just the visibility transaction in the isolated database, leaving the real page committed. */
    private static CommittedPage interruptFirstPublication(IndependentLocalProcesses processes,
            IndependentDatasetSnapshotE2ETest.Api api, String path, String manifest) throws Exception {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.createStatement()) {
            statement.execute("""
                    CREATE FUNCTION interrupt_history_seal() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN
                        RAISE EXCEPTION 'Injected failure after history page commit';
                    END; $$
                    """);
            statement.execute("""
                    CREATE TRIGGER interrupt_history_seal BEFORE UPDATE ON dataset_physical_split_manifests
                    FOR EACH ROW WHEN (OLD.dataset_name='orders_frozen' AND OLD.publication_state='PREPARING'
                        AND NEW.publication_state='SEALED') EXECUTE FUNCTION interrupt_history_seal()
                    """);
            try {
                var request = org.pangrova.common.json.JsonMapperFactory.shared().createObjectNode()
                        .put("manifestSha256", manifest).putNull("checkpointToken");
                var failed = api.request("POST", path + "/open-stage", request);
                assertThat(failed.statusCode()).as(failed.body()).isIn(409, 500);
            } finally {
                statement.execute("DROP TRIGGER interrupt_history_seal ON dataset_physical_split_manifests");
                statement.execute("DROP FUNCTION interrupt_history_seal()");
            }
            var page = physicalPage(processes, manifest, "PREPARING");
            // Advance only the abandoned lease. No progress, payload or publication state is injected.
            try (var expire = connection.prepareStatement("""
                    UPDATE dataset_physical_manifest_intakes SET lease_until=clock_timestamp()-interval '1 second'
                    WHERE dataset_name='orders_frozen' AND logical_manifest_sha256=? AND frozen AND NOT reclaiming
                        AND prepared_page_count=1 AND prepared_member_count=member_count
                    """)) {
                expire.setString(1, manifest);
                assertThat(expire.executeUpdate()).isOne();
            }
            org.slf4j.LoggerFactory.getLogger(IndependentRealtimeEventE2ETest.class)
                    .info("Interrupted history seal plan={} page={} xmin={}", page.plan(), page.digest(),
                            page.transaction());
            return page;
        }
    }

    private static CommittedPage physicalPage(IndependentLocalProcesses processes, String manifest, String state)
            throws java.sql.SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT p.plan_sha256,p.page_sha256,p.xmin::text,m.publication_state
                        FROM dataset_physical_split_pages p JOIN dataset_physical_split_manifests m
                        USING (tenant_id,catalog_name,schema_name,dataset_name,version,plan_sha256)
                        WHERE dataset_name='orders_frozen' AND logical_manifest_sha256=?
                        """)) {
            statement.setString(1, manifest);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(4)).isEqualTo(state);
                var page = new CommittedPage(rows.getString(1), rows.getString(2), rows.getString(3));
                assertThat(rows.next()).isFalse();
                return page;
            }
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
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT b.fingerprint, p.fingerprint, p.inherited_membership, p.base_version,
                               p.published_version, b.row_count, p.row_count, p.state
                        FROM managed_source_publications b
                        JOIN managed_source_publications p ON p.execution_id=b.execution_id
                        WHERE b.execution_id=? AND NOT b.realtime_initialization AND p.realtime_initialization
                          AND b.state='ACCEPTED' AND b.published_version=1 AND b.table_id=p.table_id
                          AND b.catalog_name='events_catalog' AND b.table_name='orders'
                        """)) {
            statement.setString(1, create.queryId());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(rows.getString(3)).isNotEqualTo(rows.getString(2));
                assertThat(rows.getLong(4)).isOne();
                assertThat(rows.getLong(5)).isEqualTo(2);
                assertThat(rows.getLong(6)).isZero();
                assertThat(rows.getLong(7)).isZero();
                assertThat(rows.getString(8)).isEqualTo("ACCEPTED");
                assertThat(rows.next()).isFalse();
            }
        }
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
                        assertThat(verifyReceipt(processes, "COMMITTED", 2)).isEqualTo(original);
                        try (var connection = processes.metadataDataSource().getConnection();
                                var statement = connection.createStatement();
                                var rows = statement.executeQuery(
                                        "SELECT count(*) FROM write_commit_receipts WHERE cdc_stream_id='orders_stream'")) {
                            assertThat(rows.next()).isTrue();
                            assertThat(rows.getLong(1)).isEqualTo(2);
                        }
                    });
            verifyCapacity(client, "RUNNING", "BACKPRESSURED");
        } finally {
            processes.reports().setMembershipUnavailable(false);
        }
    }

    private static String controlReceipt(IndependentLocalProcesses processes) throws Exception {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT r.query_id, o.committed_offset, r.cdc_event_time_evidence->'ranges'->0 AS evidence,
                               (SELECT count(*) FROM write_commit_reserved_objects s WHERE s.execution_id=r.query_id
                                AND s.realtime_event_slot IS NOT NULL),
                               r.realtime_merge_base, r.realtime_merge_predecessor
                        FROM write_commit_receipts r JOIN ingestion_stream_offsets o ON o.stream_name=r.cdc_stream_id
                        WHERE r.state='COMMITTED' AND r.cdc_stream_id='orders_stream' AND r.cdc_write
                          AND o.topic=? AND o.partition_id=0 AND (r.cdc_offset_ranges->0->>'startOffset')::bigint=1
                          AND (r.cdc_offset_ranges->0->>'endOffset')::bigint=2
                        """)) {
            statement.setString(1, TOPIC);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getLong(2)).isEqualTo(2);
                var evidence = org.pangrova.common.json.JsonMapperFactory.shared().readTree(rows.getString(3));
                assertThat(evidence.path("controlRecords").asLong(-1)).isOne();
                assertThat(evidence.path("decodedEnvelopes").asLong(-1)).isZero();
                assertThat(rows.getLong(4)).isZero();
                assertThat(rows.getString(5)).isNull();
                assertThat(rows.getString(6)).isNull();
                String id = rows.getString(1);
                assertThat(rows.next()).isFalse();
                return id;
            }
        }
    }

    private static String verifySuccessor(IndependentLocalProcesses processes, Receipt original)
            throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT s.realtime_event_terminal->>'shardId', o.committed_offset, r.query_id,
                               r.realtime_merge_predecessor, r.realtime_merge_base, first.realtime_merge_base,
                               r.realtime_merge_rows, r.realtime_merge_stages, r.realtime_merge_bytes, s.bytes
                        FROM write_commit_receipts r
                        JOIN write_commit_receipts first ON first.commit_fingerprint=r.realtime_merge_predecessor
                        JOIN write_commit_reserved_objects s ON s.execution_id=r.query_id
                        JOIN ingestion_stream_offsets o ON o.stream_name=r.cdc_stream_id
                        WHERE r.query_id<>? AND r.state='COMMITTED' AND r.cdc_stream_id='orders_stream'
                          AND o.topic=? AND o.partition_id=0 AND s.state='VERIFIED'
                          AND s.realtime_event_terminal->>'commitFingerprint'=r.commit_fingerprint
                        """)) {
            statement.setString(1, original.execution());
            statement.setString(2, TOPIC);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo(original.shard());
                assertThat(rows.getLong(2)).isEqualTo(3);
                assertThat(rows.getString(4)).isEqualTo(original.fingerprint());
                assertThat(rows.getString(5)).isNotNull().isEqualTo(rows.getString(6));
                assertThat(rows.getLong(7)).isOne();
                assertThat(rows.getLong(8)).isOne();
                assertThat(rows.getLong(9)).isEqualTo(rows.getLong(10));
                String execution = rows.getString(3);
                assertThat(rows.next()).isFalse();
                return execution;
            }
        }
    }

    private static void verifyStreamFence(IndependentLocalProcesses processes, String reason, long expectedOffset,
            long expectedReceipts) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT s.lifecycle_state, s.epoch, s.error_message, o.committed_offset,
                               (SELECT COUNT(*) FROM write_commit_receipts r WHERE r.cdc_stream_id=s.stream_name)
                        FROM ingestion_stream_state s JOIN ingestion_stream_offsets o USING (stream_name)
                        WHERE s.stream_name='orders_stream' AND o.topic=? AND o.partition_id=0
                        """)) {
            statement.setString(1, TOPIC);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).isEqualTo("FAILED");
                assertThat(rows.getLong(2)).isOne();
                assertThat(rows.getString(3)).contains(reason);
                assertThat(rows.getLong(4)).isEqualTo(expectedOffset);
                assertThat(rows.getLong(5)).isEqualTo(expectedReceipts);
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void verifyRejectedStream(IndependentLocalProcesses processes) throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT lifecycle_state, epoch, error_message
                        FROM ingestion_stream_state s WHERE stream_name='wrong_target'
                          AND NOT EXISTS (SELECT 1 FROM ingestion_stream_offsets o
                              WHERE o.stream_name=s.stream_name AND o.committed_offset>0)
                          AND NOT EXISTS (SELECT 1 FROM write_commit_receipts r
                              WHERE r.cdc_stream_id=s.stream_name)
                        """);
                var rows = statement.executeQuery()) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getString(1)).isEqualTo("FAILED");
            assertThat(rows.getLong(2)).isOne();
            assertThat(rows.getString(3)).contains("different CDC target kinds");
            assertThat(rows.next()).isFalse();
        }
    }

    record Receipt(String fingerprint, String shard, long version, long writerEpoch, String request,
            String execution) {}

    private static Receipt verifyReceipt(IndependentLocalProcesses processes, String state, long offset)
            throws SQLException {
        try (var connection = processes.metadataDataSource().getConnection();
                var statement = connection.prepareStatement("""
                        SELECT r.commit_fingerprint, o.committed_offset, s.realtime_event_terminal->>'matchedRows',
                               s.realtime_event_terminal->>'shardVersion', s.realtime_event_terminal->>'shardId',
                               s.realtime_event_terminal->'observation'->>'nativeRequestSha256',
                               s.realtime_event_terminal->>'writerEpoch', r.query_id, r.base_snapshot_id
                        FROM write_commit_receipts r
                        JOIN write_commit_reserved_objects s ON s.execution_id=r.query_id
                        CROSS JOIN LATERAL jsonb_array_elements(r.cdc_offset_ranges) part
                        JOIN ingestion_stream_offsets o ON o.topic=part->>'topic'
                          AND o.partition_id=(part->>'partition')::integer
                        WHERE r.cdc_write AND r.cdc_stream_id='orders_stream' AND r.state=?
                          AND o.stream_name=r.cdc_stream_id AND o.topic=? AND o.partition_id=0
                          AND (part->>'endOffset')::bigint=1 AND s.state='VERIFIED'
                          AND s.realtime_event_terminal->>'commitFingerprint'=r.commit_fingerprint
                        """)) {
            statement.setString(1, state);
            statement.setString(2, TOPIC);
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).matches("[0-9a-f]{64}");
                assertThat(rows.getLong(2)).isEqualTo(offset);
                assertThat(rows.getLong(3)).isOne();
                assertThat(rows.getLong(4)).isPositive();
                assertThat(rows.getString(5)).matches("[0-9a-f]{32}");
                assertThat(rows.getString(6)).matches("[0-9a-f]{64}");
                assertThat(rows.getLong(7)).isPositive();
                var receipt = new Receipt(rows.getString(1), rows.getString(5), rows.getLong(4),
                        rows.getLong(7), rows.getString(6), rows.getString(8));
                assertThat(rows.getLong(9)).isEqualTo(2);
                assertThat(rows.next()).isFalse();
                return receipt;
            }
        }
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
