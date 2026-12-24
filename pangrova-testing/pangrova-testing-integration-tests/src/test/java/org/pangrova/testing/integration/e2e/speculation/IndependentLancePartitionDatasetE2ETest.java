package org.pangrova.testing.integration.e2e.speculation;

import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import javax.sql.DataSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.feature.DatasetPhysicalSplitPlan;
import org.pangrova.protocol.catalog.LanceCompactionFinalCommand;
import org.pangrova.protocol.catalog.NativeDatasetReadPlanCodec;
import org.pangrova.protocol.catalog.NativeDatasetReadReceiptCodec;
import org.pangrova.protocol.catalog.NativeScalarIndexReadCodec;
import org.pangrova.protocol.catalog.enums.NativeScalarIndexReadProfile;
import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.protocol.substrait.SubstraitPlanCodec;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MinioContainer;
import org.pangrova.worker.function.NativeFunctionConfig;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers.PHYSICAL_ROW_POSITION_COLUMN;

/** Independent real managed Lance SDK, versioned S3-compatible storage, Native Worker and Flight qualification. */
@E2ETest
@Tag("native-runtime-owner")
class IndependentLancePartitionDatasetE2ETest extends ContainerTestBase {
    private static final ResultProtocol FLIGHT = ResultProtocol.GRPC_TLS;
    private static final String CATALOG = "lance_physical";
    private static final String SOURCE = CATALOG + ".default.records";
    private static final String DATASET = "spec_catalog.default.partition_dataset";
    private static final String API = "/v1/training-datasets/spec_catalog/default/partition_dataset/versions/1";
    private static final String MEMBER = API + "/qualification/physical-member";
    private static final String PAGE = API + "/qualification/physical-page";
    private static final List<String> FULL_COLUMNS = List.of("payload", "id", "score");
    private static final List<String> SELECTED_COLUMNS = List.of("id");

    @Test
    void retainedManifestPartitionPagesReplayAndDrainAcrossIndependentProcesses() throws Exception {
        var firstTarget = new AtomicReference<URI>();
        var secondTarget = new AtomicReference<URI>();
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var firstWorker = new ProcessWorkerHttpRelay(firstTarget::get);
             var secondWorker = new ProcessWorkerHttpRelay(secondTarget::get);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var relays = List.of(firstWorker, secondWorker);
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enablePhysicalDatasetQualification();
                var observeReads = new java.util.concurrent.atomic.AtomicBoolean();
                processes.reports().mapWorkerHttpPorts(worker -> {
                    if (!observeReads.get()) return worker.httpPort();
                    boolean initial = worker.workerId().equals("local-worker-1");
                    (initial ? firstTarget : secondTarget).set(
                            URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                    return (initial ? firstWorker : secondWorker).port();
                });
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (4, 40, 400), (5, 50, 500), (6, -1, 600)", FLIGHT);
                long snapshot = acceptedVersion(processes.metadataDataSource());
                assertThat(snapshot).isPositive();
                processes.command("INSERT INTO " + SOURCE + " VALUES (99, 990, 9900)", FLIGHT);
                observeReads.set(true);
                processes.restartWorker("local-worker-1");
                publish(processes, snapshot);
                var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
                var metadata = api.get(API);
                assertThat(metadata.path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                String manifest = metadata.path("manifestSha256").asText();
                // This deployment enables only private physical tests; it must not expose a public Blob window.
                var publicBlob = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", manifest)
                        .put("column", "payload").put("rowId", 0).put("offset", 0).put("length", 0);
                var unavailable = api.request("POST", API + "/blob-window", publicBlob);
                assertThat(unavailable.statusCode()).isEqualTo(404);
                assertThat(unavailable.body()).contains("Public Dataset Blob window is unavailable");
                var initial = IndependentPhysicalDatasetE2ETest.discover(api, MEMBER, manifest, null);
                var baseline = IndependentPhysicalDatasetE2ETest.readAndObservePage(
                        processes, api, PAGE, manifest, initial, 1, FULL_COLUMNS, true);
                var projected = IndependentPhysicalDatasetE2ETest.readAndObservePage(
                        processes, api, PAGE, manifest, initial, 1, SELECTED_COLUMNS, true);
                var first = projected.checkpoint();
                var initialRows = projected.ids();
                assertThat(initialRows).hasSize(1);
                assertThat(first.exhausted()).isFalse();
                assertThat(first).isEqualTo(baseline.checkpoint());
                long id = initialRows.get(0);
                assertThat(baseline.rows()).containsExactly(List.of(id * 100, id, id * 10));
                var fullTask = observedPartition(relays, baseline.readId(),
                        List.of("id", "score", "payload", PHYSICAL_ROW_POSITION_COLUMN));
                var projectedTask = observedPartition(relays, projected.readId(),
                        List.of("id", "score", PHYSICAL_ROW_POSITION_COLUMN));
                assertSamePartition(fullTask, projectedTask);
                // A transport close is separate from the application's confirmed cursor.
                closeUnconsumed(processes, api, manifest, initial);
                processes.restartQueryCoordinator();
                processes.startSecondWorker();
                var reopened = new IndependentDatasetSnapshotE2ETest.Api(processes);
                // The independently started second Worker must reopen the exact retained source alone.
                processes.stopAndRestartFirstWorker(() -> {
                    assertThat(IndependentPhysicalDatasetE2ETest.discover(reopened, MEMBER, manifest, null))
                            .isEqualTo(initial);
                    var replay = IndependentPhysicalDatasetE2ETest.readAndObservePage(
                            processes, reopened, PAGE, manifest, initial, 1, SELECTED_COLUMNS, true);
                    assertThat(replay.checkpoint()).isEqualTo(first);
                    assertThat(replay.ids()).isEqualTo(initialRows);
                    assertSamePartition(projectedTask, observedPartition(relays, replay.readId(),
                            List.of("id", "score", PHYSICAL_ROW_POSITION_COLUMN)));
                    var rows = new ArrayList<>(initialRows);
                    drainRemaining(processes, reopened, manifest, first, rows);
                    assertThat(rows).containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L);
                    assertThat(reopened.get(API).path("readCapability").asText()).isEqualTo("SNAPSHOT_SQL");
                });
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance partition diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void formatBtreePublishesOnlyAfterIndependentWorkerObservation(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        verifyIndexedPublication(oracle, false);
    }

    @Test
    void formatBtreeSurvivesIndependentNativeCompactionAndServesSql(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        verifyIndexedPublication(oracle, true);
    }

    @Test
    void threeSdkAssignedBtreeSegmentsServeOnlyTheirOriginalExactCoverage(
            @org.junit.jupiter.api.io.TempDir Path oracle) throws Exception {
        verifyThreeSdkSegments(oracle, false);
    }

    @Test
    void threeSdkSegmentsCompactIntoOneCheckedIndexAndRetainTheOriginalRows(
            @org.junit.jupiter.api.io.TempDir Path oracle) throws Exception {
        verifyThreeSdkSegments(oracle, true);
    }

    private static void verifyThreeSdkSegments(Path oracle, boolean compact) throws Exception {
        var target = new AtomicReference<URI>();
        var peerTarget = new AtomicReference<URI>();
        var observe = new java.util.concurrent.atomic.AtomicBoolean();
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var reader = new ProcessWorkerHttpRelay(target::get);
             var peer = new ProcessWorkerHttpRelay(peerTarget::get);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try (var s3 = client(endpoint)) {
                processes.allowCatalog(CATALOG, "default");
                observeBtreeQueries(processes, target, peerTarget, reader, peer, observe);
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 100), (8, 80, 100)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (3, 30, 100), (9, 90, 100)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (5, 50, 100), (10, 100, 100)", FLIGHT);
                var db = processes.metadataDataSource();
                long source = acceptedVersion(db);
                var scores = Map.of(1L, 10L, 8L, 80L, 3L, 30L, 9L, 90L, 5L, 50L, 10L, 100L);
                var original = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, source, s3, oracle, false, scores, 5);
                assertThat(btreeFragmentCount(oracle, source)).isEqualTo(3);
                processes.restartWithThreeSegmentScalarIndexPair(original.manifest());
                String ddl = "CREATE INDEX by_id ON " + SOURCE
                        + " (id) USING BTREE WITH ('storage'='format','snapshot'='" + source + "')";
                assertThat(processes.query(ddl, FLIGHT).output()).contains("by_id", "PUBLISHED");
                long selected = source + 1;
                assertThat(acceptedVersion(db)).isEqualTo(selected);
                var indexed = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, selected, s3, oracle, 3, scores, 5);
                assertThat(indexed.contents()).isEqualTo(original.contents());
                var report = oracle.resolve("btree-" + selected + ".log");
                var segments = threeSdkSegments(report, indexed);
                if (compact) {
                    var successor = compactIndexedBtree(processes, indexed.manifest(), selected, oracle);
                    assertThat(segments).doesNotContain(successor.segment());
                    long rewritten = selected + 1;
                    assertThat(acceptedVersion(db)).isEqualTo(rewritten);
                    var current = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, rewritten, s3, oracle,
                            1, scores, 5);
                    assertThat(current.rows()).isEqualTo(indexed.rows());
                    assertThat(current.address(5)).isNotEqualTo(indexed.address(5));
                    assertThat(btreeFragmentCount(oracle, rewritten)).isOne();
                    var history = Files.createDirectory(oracle.resolve("before-compaction"));
                    var retained = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, selected, s3, history,
                            3, scores, 5);
                    assertThat(retained.contents()).isEqualTo(indexed.contents());
                    assertThat(threeSdkSegments(history.resolve("btree-" + selected + ".log"), retained))
                            .isEqualTo(segments);
                    observe.set(true);
                    processes.restartWithScalarReader(oracle.resolve("btree-" + rewritten + ".log"));
                    verifyBtreeQueries(processes, reader, peer, db, rewritten, Optional.of(successor), 5, scores);
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                    assertThat(acceptedVersion(db)).isEqualTo(rewritten);
                    return;
                }
                observe.set(true);
                // A valid single-segment release cannot claim this three-segment publication.
                // Before task issuance, the ordinary read must remain available without an index pin.
                processes.restartWithScalarReader(report);
                var ordinary = verifyScalarClients(processes, 3L, scores.get(3L));
                requireOrdinaryThreeSegmentQueries(reader, peer, db, ordinary);
                var owner = processes.restartWithThreeSegmentScalarReader(report);
                var clients = new java.util.HashMap<String, Long>();
                for (long key : List.of(1L, 3L, 5L)) {
                    for (var query : verifyScalarClients(processes, key, scores.get(key))) {
                        assertThat(clients.put(query, key)).isNull();
                    }
                }
                try (var jdbc = processes.openJdbc(); var statement = jdbc.createStatement();
                        var miss = statement.executeQuery("SELECT score FROM " + SOURCE + " WHERE id = 6")) {
                    assertThat(miss.next()).isFalse();
                }
                requireThreeSegmentQueries(reader, peer, db, selected, clients, owner, segments, ordinary);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                assertThat(acceptedVersion(db)).isEqualTo(selected);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Three-segment B-tree diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"UPDATE", "MERGE"})
    void threeSdkSegmentsRetireTogetherAndRetainTheirOriginalSnapshot(String operation,
            @org.junit.jupiter.api.io.TempDir Path oracle) throws Exception {
        verifySegmentsRetire(operation, oracle, false);
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(strings = {"UPDATE", "MERGE"})
    void remappedBtreeSettlesSecondCompactThenRetiresAndRebuilds(String operation,
            @org.junit.jupiter.api.io.TempDir Path oracle) throws Exception {
        verifySegmentsRetire(operation, oracle, true);
    }

    private static void verifySegmentsRetire(String operation, Path oracle, boolean remap) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try (var s3 = client(endpoint)) {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 100), (8, 80, 100)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (3, 30, 100), (9, 90, 100)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (5, 50, 100), (10, 100, 100)", FLIGHT);
                var db = processes.metadataDataSource();
                var scores = Map.of(1L, 10L, 8L, 80L, 3L, 30L, 9L, 90L, 5L, 50L, 10L, 100L);
                long source = acceptedVersion(db);
                var original = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, source, s3, oracle, false, scores, 5);
                processes.restartWithThreeSegmentScalarIndexPair(original.manifest());
                publishBtree(processes, source);
                long created = source + 1;
                var initial = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, created, s3, oracle, 3, scores, 5);
                var segments = threeSdkSegments(oracle.resolve("btree-" + created + ".log"), initial);
                long indexed = remap ? created + 1 : created;
                var before = initial;
                var physical = segments;
                if (remap) {
                    var successor = compactIndexedBtree(processes, initial.manifest(), created, oracle);
                    assertThat(segments).doesNotContain(successor.segment());
                    physical = java.util.Set.of(successor.segment());
                    before = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, indexed, s3, oracle, 1, scores, 5);
                    assertThat(before.rows()).isEqualTo(initial.rows());
                    assertThat(btreeFragmentCount(oracle, indexed)).isOne();
                    requireNoRemap(processes, indexed, successor);
                    processes.restartWithScalarReader(oracle.resolve("btree-" + indexed + ".log"));
                    verifyScalarClients(processes, 5L, 50L);
                }
                var expected = new java.util.HashMap<Long, Long>();
                scores.forEach((id, score) -> expected.put(id, score + 100));
                try (var jdbc = processes.openJdbc(); var sql = jdbc.createStatement()) {
                    if ("UPDATE".equals(operation)) {
                        sql.execute("UPDATE " + SOURCE + " SET score = score + 100");
                    } else {
                        String changes = CATALOG + ".default.changes";
                        processes.command("CREATE TABLE " + changes + " (id BIGINT, score BIGINT, payload BIGINT)", FLIGHT);
                        processes.command("INSERT INTO " + changes + " VALUES (1, 110, 100), (3, 130, 100),"
                                + " (5, 150, 100), (8, 180, 100), (9, 190, 100), (10, 200, 100), (11, 210, 100)", FLIGHT);
                        sql.execute("MERGE INTO " + SOURCE + " t USING " + changes + " s ON t.id = s.id "
                                + "WHEN MATCHED THEN UPDATE SET score = s.score "
                                + "WHEN NOT MATCHED THEN INSERT (id, score, payload) VALUES (s.id, s.score, s.payload)");
                        expected.put(11L, 210L);
                    }
                }
                long changed = indexed + 1;
                assertThat(acceptedVersion(db)).isEqualTo(changed);
                verifyBtreeInvalidation(db, indexed, physical);
                var moved = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, changed, s3, oracle, false, expected, 5);
                for (long id : scores.keySet()) {
                    assertThat(moved.rows().get(id).stableId()).isEqualTo(before.rows().get(id).stableId());
                    assertThat(moved.address(id)).isNotEqualTo(before.address(id));
                }
                if ("MERGE".equals(operation)) {
                    assertThat(moved.rows().get(11L).stableId()).isEqualTo((long) scores.size());
                }
                PublishedLanceSchemaOracle.verifyBtreeRetirement(db, CATALOG, indexed, s3, oracle,
                        remap ? physical.iterator().next().toString() : "");
                verifyScalarClients(processes, 5L, 150L);
                processes.restartWithScalarIndexPair(moved.manifest());
                assertThat(processes.query("ALTER INDEX by_id ON " + SOURCE + " REBUILD "
                        + "WITH ('storage'='format','snapshot'='" + changed + "')", FLIGHT).output())
                        .contains("by_id", "PUBLISHED");
                verifyBtreePublication(db, changed);
                var rebuilt = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, changed + 1, s3, oracle, true,
                        expected, 5);
                assertThat(rebuilt.contents()).isEqualTo(moved.contents());
                var history = Files.createDirectory(oracle.resolve("history"));
                var retained = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, created, s3, history, 3, scores, 5);
                assertThat(retained.contents()).isEqualTo(initial.contents());
                assertThat(threeSdkSegments(history.resolve("btree-" + created + ".log"), retained)).isEqualTo(segments);
                if (remap) {
                    var prior = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, indexed, s3, history, 1, scores, 5);
                    assertThat(prior.contents()).isEqualTo(before.contents());
                }
                verifyBtreeInvalidation(db, indexed, physical);
                verifyScalarClients(processes, "SELECT score FROM " + SOURCE
                        + " FOR VERSION AS OF " + indexed + " WHERE id = ?", 5, 50);
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("SDK segment retirement diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void requireNoRemap(IndependentLocalProcesses processes, long indexed,
            AcceptedBtreeRemap successor) throws Exception {
        processes.command("COMPACT " + SOURCE, FLIGHT);
        var database = processes.metadataDataSource();
        assertThat(acceptedVersion(database)).isEqualTo(indexed);
        try (var connection = database.getConnection(); var statement = connection.prepareStatement("""
                SELECT r.details->>'lance_no_rewrite_plan', r.version_before, r.version_after,
                       ordinary_remapped_btree_parent(p),
                       ordinary_remapped_btree_parent(jsonb_populate_record(p,
                           jsonb_build_object('tenant_id',p.tenant_id||'-other'))),
                       ordinary_remapped_btree_parent(jsonb_populate_record(p,
                           jsonb_build_object('generation',p.generation+1)))
                FROM managed_source_publications p
                JOIN table_control_maintenance_run first ON first.run_id::text=p.execution_id
                JOIN table_control_maintenance_run r ON r.table_id=first.table_id AND r.run_id<>first.run_id
                WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                    AND p.state='ACCEPTED' AND p.published_version=? AND first.state='SUCCEEDED'
                    AND first.details->>'lance_compaction_index_segment'=?
                    AND first.details->>'lance_compaction_index_members_sha256'=?
                    AND r.state='SKIPPED' AND r.operation='COMPACT' AND r.version_before=first.version_after
                    AND r.details->>'lance_no_rewrite_source'=p.fingerprint
                    AND NOT EXISTS (SELECT 1 FROM managed_source_publications s WHERE s.execution_id=r.run_id::text)
                    AND NOT EXISTS (SELECT 1 FROM compaction_group_worker_issuances w WHERE w.run_id=r.run_id)
                """)) {
            statement.setString(1, CATALOG);
            statement.setLong(2, indexed);
            statement.setString(3, successor.segment().toString());
            statement.setString(4, successor.membersSha256());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.getString(1)).matches("[0-9a-f]{64}");
                assertThat(rows.getString(2)).isNotBlank().isEqualTo(rows.getString(3));
                assertThat(rows.getObject(4)).isEqualTo(true);
                assertThat(rows.getObject(5)).isEqualTo(false);
                assertThat(rows.getObject(6)).isEqualTo(false);
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static java.util.Set<UUID> threeSdkSegments(Path report, PublishedLanceSchemaOracle.BtreeSnapshot indexed)
            throws java.io.IOException {
        var segments = new java.util.HashSet<UUID>();
        var fragments = new java.util.HashSet<Long>();
        for (String line : Files.readAllLines(report)) {
            if (!line.startsWith("BTREE_SEGMENT ")) continue;
            String[] parts = line.split(" ");
            assertThat(parts).hasSize(3);
            assertThat(segments.add(UUID.fromString(parts[1]))).isTrue();
            assertThat(fragments.add(Long.parseLong(parts[2]))).isTrue();
        }
        assertThat(segments).hasSize(3);
        assertThat(fragments).containsExactlyInAnyOrder(indexed.address(1) >>> 32, indexed.address(3) >>> 32,
                indexed.address(5) >>> 32);
        return java.util.Set.copyOf(segments);
    }

    private static void requireOrdinaryThreeSegmentQueries(ProcessWorkerHttpRelay reader, ProcessWorkerHttpRelay peer,
            DataSource db, List<String> clients) throws Exception {
        var observed = new java.util.HashSet<String>();
        for (var relay : List.of(reader, peer)) {
            for (var transfer : relay.transfers()) {
                if (!transfer.isTaskSubmission()) continue;
                var task = transfer.submittedTask().taskRequest();
                String id = task.getAttempt().getQueryOrJobId();
                if (!clients.contains(id)) continue;
                for (var split : task.getSplitsList()) {
                    if (!split.getSourceId().equals(SOURCE)) continue;
                    assertThat(transfer.response().get().statusCode()).isEqualTo(200);
                    assertThat(split.getFileDetail().hasLanceScalarIndex()).isFalse();
                    assertThat(split.getFileDetail().hasScanPartition()).isTrue();
                    observed.add(id);
                }
            }
        }
        assertThat(observed).containsExactlyInAnyOrderElementsOf(clients);
        try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                SELECT count(*) FROM managed_source_retained_snapshot_pins WHERE owner_namespace=?
                """)) {
            for (String id : clients) {
                query.setString(1, "index-read:" + id);
                try (var rows = query.executeQuery()) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isZero();
                }
            }
        }
    }

    private static void requireThreeSegmentQueries(ProcessWorkerHttpRelay reader, ProcessWorkerHttpRelay peer,
            DataSource db, long version, Map<String, Long> clients, org.pangrova.protocol.v2.WorkerExecutionIdentity owner,
            java.util.Set<UUID> segments, List<String> ordinary) throws Exception {
        var selected = new java.util.HashMap<String, Long>();
        var transfers = new ArrayList<>(reader.transfers());
        transfers.addAll(peer.transfers());
        for (var transfer : transfers) {
            if (!transfer.isTaskSubmission()) continue;
            var task = transfer.submittedTask().taskRequest();
            if (ordinary.contains(task.getAttempt().getQueryOrJobId())) continue;
            for (var split : task.getSplitsList()) {
                if (!split.getSourceId().equals(SOURCE)) continue;
                assertThat(transfer.response().get().statusCode()).isEqualTo(200);
                assertThat(reader.transfers()).contains(transfer);
                assertThat(task.getAttempt().getWorkerExecutionIdentity()).isEqualTo(owner);
                assertThat(task.getSplitsCount()).isOne();
                assertThat(split.getFileDetail().hasLanceScalarIndex()).isTrue();
                var index = split.getFileDetail().getLanceScalarIndex();
                var plan = SubstraitPlanCodec.parse(task.getSubstraitPlan().toByteArray());
                NativeScalarIndexReadCodec.requireOriginalPredicate(plan, SOURCE, index);
                assertThat(index.getFieldName()).isEqualTo("id");
                assertThat(index.getAcceptedSnapshot().getVersion()).isEqualTo(version);
                assertThat(index.getPhysicalRows()).isEqualTo(6);
                assertThat(index.getResidualCoverageSha256().isEmpty()).isTrue();
                assertThat(index.getSegmentUuid().isEmpty()).isTrue();
                assertThat(split).isEqualTo(NativeScalarIndexReadCodec.split(
                        SOURCE, index, plan, NativeScalarIndexReadProfile.EXACT_THREE));
                requireSdkContributors(index, segments);
                String execution = task.getAttempt().getQueryOrJobId();
                assertThat(selected.put(execution, index.getEqualsI64())).isNull();
            }
        }
        assertThat(selected).hasSize(clients.size() + 1).containsAllEntriesOf(clients);
        assertThat(selected.values()).filteredOn(value -> value == 6L).hasSize(1);
        for (var query : selected.keySet()) verifyIndexRelease(db, version, query);
        assertThat(reader.forwardingFailures()).isEmpty();
        assertThat(peer.forwardingFailures()).isEmpty();
    }

    private static void requireSdkContributors(org.pangrova.protocol.v2.LanceScalarIndexReadSelection index,
            java.util.Set<UUID> segments) {
        var snapshot = index.getAcceptedSnapshot();
        var profile = NativeScalarIndexReadProfile.EXACT_THREE;
        var receipts = NativeScalarIndexReadCodec.requireSelection(index, snapshot.getCatalog(), profile);
        var actual = new java.util.HashSet<UUID>();
        for (var value : index.getContributorUuidsList()) {
            var bytes = value.asReadOnlyByteBuffer();
            assertThat(bytes.remaining()).isEqualTo(2 * Long.BYTES);
            assertThat(actual.add(new UUID(bytes.getLong(), bytes.getLong()))).isTrue();
        }
        assertThat(actual).isEqualTo(segments);
        String prefix = snapshot.getDatasetUri() + "/_indices/";
        var receiptSegments = receipts.objects().stream().map(receipt -> receipt.uri())
                .filter(uri -> uri.startsWith(prefix)).map(uri -> uri.substring(prefix.length()).split("/")[0])
                .map(UUID::fromString).collect(java.util.stream.Collectors.toSet());
        assertThat(receiptSegments).isEqualTo(segments);
        var incomplete = index.toBuilder().clearContributorUuids()
                .addAllContributorUuids(index.getContributorUuidsList().subList(0, 2)).build();
        var duplicate = index.toBuilder().setContributorUuids(2, index.getContributorUuids(1)).build();
        for (var invalid : List.of(incomplete, duplicate)) {
            assertThatThrownBy(() -> NativeScalarIndexReadCodec.requireSelection(invalid, snapshot.getCatalog(), profile))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> NativeScalarIndexReadCodec.requireSelection(index, snapshot.getCatalog()))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void indexedStableWritesRetainHistoryAndRebuildExactCoverage(
            @org.junit.jupiter.api.io.TempDir Path oracle) throws Exception {
        var target = new AtomicReference<URI>();
        var peerTarget = new AtomicReference<URI>();
        var observe = new java.util.concurrent.atomic.AtomicBoolean();
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var reader = new ProcessWorkerHttpRelay(target::get);
             var peer = new ProcessWorkerHttpRelay(peerTarget::get);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try (var s3 = client(endpoint)) {
                processes.allowCatalog(CATALOG, "default");
                observeBtreeQueries(processes, target, peerTarget, reader, peer, observe);
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 100), (2, 22, 100)", FLIGHT);
                var db = processes.metadataDataSource();
                long first = acceptedVersion(db);
                var origin = Map.of(1L, 10L, 2L, 22L);
                var updated = Map.of(11L, 110L, 12L, 122L);
                var merged = Map.of(11L, 211L, 12L, 212L, 13L, 213L);
                var original = PublishedLanceSchemaOracle.observeBtree(db, CATALOG, first, s3, oracle, false, origin, 2);
                processes.restartWithScalarIndexPair(original.manifest());
                publishBtree(processes, first);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("UPDATE " + SOURCE + " SET id = id + 10, score = score + 100");
                    assertThat(acceptedVersion(db)).isEqualTo(first + 2);
                    try (var rows = sql.executeQuery("SELECT score FROM " + SOURCE + " WHERE id = 2")) {
                        assertThat(rows.next()).isFalse();
                    }
                    verifyBtreeInvalidation(db, first + 1);
                    var rewritten = PublishedLanceSchemaOracle.observeBtree(
                            db, CATALOG, first + 2, s3, oracle, false, updated, 12);
                    assertThat(rewritten.rows().get(12L).stableId()).isEqualTo(original.rows().get(2L).stableId());
                    assertThat(rewritten.address(12)).isNotEqualTo(original.address(2));
                    long invalidated = first + 2;
                    var rebuild = "ALTER INDEX by_id ON " + SOURCE + " REBUILD";
                    var options = " WITH ('storage'='format','snapshot'='" + invalidated + "')";
                    for (var invalid : List.of(rebuild, rebuild.replace("by_id", "other") + options,
                            rebuild + " WITH ('storage'='format','snapshot'='" + (first + 1) + "')")) {
                        assertThatThrownBy(() -> sql.execute(invalid)).isInstanceOf(java.sql.SQLException.class);
                        assertThat(acceptedVersion(db)).isEqualTo(invalidated);
                    }
                    try (var result = sql.executeQuery(rebuild + options)) {
                        assertThat(result.next()).isTrue();
                        assertThat(result.getString("index_name")).isEqualTo("by_id");
                        assertThat(result.getString("state")).isEqualTo("PUBLISHED");
                        assertThat(result.getLong("source_snapshot")).isEqualTo(invalidated);
                        assertThat(result.getLong("published_snapshot")).isEqualTo(first + 3);
                        assertThat(result.next()).isFalse();
                    }
                    verifyBtreePublication(db, invalidated);
                    assertThatThrownBy(() -> sql.execute(rebuild
                            + " WITH ('storage'='format','snapshot'='" + (first + 3) + "')"))
                            .isInstanceOf(java.sql.SQLException.class);
                    assertThat(acceptedVersion(db)).isEqualTo(first + 3);
                    String changes = CATALOG + ".default.changes";
                    processes.command("CREATE TABLE " + changes + " (id BIGINT, score BIGINT, payload BIGINT)", FLIGHT);
                    processes.command("INSERT INTO " + changes
                            + " VALUES (12, 212, 100), (13, 213, 100), (11, 211, 100)", FLIGHT);
                    sql.execute("MERGE INTO " + SOURCE + " t USING " + changes + " s ON t.id = s.id "
                            + "WHEN MATCHED THEN UPDATE SET score = s.score "
                            + "WHEN NOT MATCHED THEN INSERT (id, score, payload) VALUES (s.id, s.score, s.payload)");
                    assertThat(acceptedVersion(db)).isEqualTo(first + 4);
                    verifyBtreeInvalidation(db, first + 3);
                    var upsert = PublishedLanceSchemaOracle.observeBtree(
                            db, CATALOG, first + 4, s3, oracle, false, merged, 13);
                    assertThat(upsert.rows().get(12L).stableId()).isEqualTo(rewritten.rows().get(12L).stableId());
                    publishBtree(processes, first + 4);
                    var latest = PublishedLanceSchemaOracle.observeBtree(
                            db, CATALOG, first + 5, s3, oracle, true, merged, 13);
                    assertThat(latest.rows()).isEqualTo(upsert.rows());
                    var historical = PublishedLanceSchemaOracle.observeBtree(
                            db, CATALOG, first + 1, s3, oracle, true, origin, 2);
                    assertThat(historical.contents()).isEqualTo(original.contents());
                    var previous = PublishedLanceSchemaOracle.observeBtree(
                            db, CATALOG, first + 3, s3, oracle, true, updated, 12);
                    assertThat(previous.contents()).isEqualTo(rewritten.contents());
                }
                verifyScalarClients(processes, "SELECT score FROM " + SOURCE
                        + " FOR VERSION AS OF " + (first + 1) + " WHERE id = ?", 2, 22);
                observe.set(true);
                processes.restartWithScalarReader(oracle.resolve("btree-" + (first + 5) + ".log"));
                verifyBtreeQueries(processes, reader, peer, db, first + 5, Optional.empty(), 13L, merged);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance indexed mutation diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void publishBtree(IndependentLocalProcesses processes, long source) throws Exception {
        var ddl = "CREATE INDEX by_id ON " + SOURCE
                + " (id) USING BTREE WITH ('storage'='format','snapshot'='" + source + "')";
        assertThat(processes.query(ddl, FLIGHT).output()).contains("by_id", "PUBLISHED");
        verifyBtreePublication(processes.metadataDataSource(), source);
    }

    private static void verifyBtreePublication(DataSource db, long source) throws Exception {
        assertThat(acceptedVersion(db)).isEqualTo(source + 1);
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT p.published_version, ordinary_direct_btree_parent(p)
                FROM managed_source_publications p
                WHERE p.catalog_name=? AND p.schema_name='default' AND p.table_name='records'
                    AND p.state='ACCEPTED' AND p.published_version BETWEEN ? AND ?
                ORDER BY p.published_version
                """)) {
            statement.setString(1, CATALOG);
            statement.setLong(2, source);
            statement.setLong(3, source + 1);
            try (var rows = statement.executeQuery()) {
                for (long version : List.of(source, source + 1)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isEqualTo(version);
                    assertThat(rows.getBoolean(2)).isEqualTo(version == source + 1);
                    assertThat(rows.wasNull()).isFalse();
                }
                assertThat(rows.next()).isFalse();
            }
        }
    }

    private static void verifyBtreeInvalidation(DataSource db, long version) throws java.sql.SQLException {
        verifyBtreeInvalidation(db, version, java.util.Set.of());
    }

    private static void verifyBtreeInvalidation(DataSource db, long version, java.util.Set<UUID> physicalSegments)
            throws java.sql.SQLException {
        try (var connection = db.getConnection(); var statement = connection.prepareStatement("""
                SELECT status, covered_rows, invalidated_version,
                    (SELECT count(*) FROM managed_source_exact_closure_members m
                     WHERE m.fingerprint=i.invalidated_membership AND starts_with(m.relative_path, '_indices/')),
                    index_uuid, array_to_string(physical_segments, ',')
                FROM managed_lance_btree_invalidations i
                WHERE catalog_name=? AND schema_name='default' AND table_name='records'
                    AND index_name='by_id' AND indexed_column='id' AND indexed_version=?
                """)) {
            statement.setString(1, CATALOG);
            statement.setLong(2, version);
            try (var result = statement.executeQuery()) {
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).isEqualTo("INVALIDATED");
                assertThat(result.getLong(2)).isZero();
                assertThat(result.getLong(3)).isEqualTo(version + 1);
                assertThat(result.getLong(4)).isZero();
                var logical = result.getObject(5, UUID.class);
                var ids = java.util.Arrays.stream(result.getString(6).split(",")).map(UUID::fromString).toList();
                if (physicalSegments.isEmpty()) {
                    assertThat(ids).containsExactly(logical);
                } else {
                    assertThat(ids).containsExactlyInAnyOrderElementsOf(physicalSegments).doesNotContain(logical);
                }
                assertThat(result.next()).isFalse();
            }
        }
    }

    private static void observeBtreeQueries(IndependentLocalProcesses processes, AtomicReference<URI> target,
            AtomicReference<URI> peerTarget, ProcessWorkerHttpRelay reader, ProcessWorkerHttpRelay peer,
            java.util.concurrent.atomic.AtomicBoolean observe) {
        processes.reports().mapWorkerHttpPorts(worker -> {
            if (!observe.get()) return worker.httpPort();
            boolean selected = worker.workerId().equals("local-worker-1");
            (selected ? target : peerTarget).set(
                    URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
            return (selected ? reader : peer).port();
        });
    }

    private static void verifyBtreeQueries(IndependentLocalProcesses processes, ProcessWorkerHttpRelay reader,
            ProcessWorkerHttpRelay peer, DataSource db, long selected, Optional<AcceptedBtreeRemap> remappedSegment,
            long probeId, Map<Long, Long> expectedScores) throws Exception {
        try (var jdbc = processes.openJdbc(); var sql = jdbc.createStatement();
                var rows = sql.executeQuery("SELECT score FROM " + SOURCE + " WHERE id = " + probeId)) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong(1)).isEqualTo(expectedScores.get(probeId));
            assertThat(rows.next()).isFalse();
        }
        var clients = verifyScalarClients(processes, probeId, expectedScores.get(probeId));
        assertThat(reader.forwardingFailures()).isEmpty();
        assertThat(peer.forwardingFailures()).isEmpty();
        verifySelectedIndex(reader, peer, db, selected, "id", clients, remappedSegment, probeId);
    }

    private static void verifyIndexedPublication(java.nio.file.Path oracle, boolean compact) throws Exception {
        var target = new AtomicReference<URI>();
        var peerTarget = new AtomicReference<URI>();
        var observe = new java.util.concurrent.atomic.AtomicBoolean();
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var reader = new ProcessWorkerHttpRelay(target::get);
             var peer = new ProcessWorkerHttpRelay(peerTarget::get);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try (var s3 = client(endpoint)) {
                processes.allowCatalog(CATALOG, "default");
                observeBtreeQueries(processes, target, peerTarget, reader, peer, observe);
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 100), (2, 22, 100)", FLIGHT);
                if (compact) {
                    processes.command("INSERT INTO " + SOURCE + " VALUES (3, 30, 100), (4, 40, 100)", FLIGHT);
                }
                var db = processes.metadataDataSource();
                long before = acceptedVersion(db);
                var expectedScores = compact ? Map.of(1L, 10L, 2L, 22L, 3L, 30L, 4L, 40L)
                        : Map.of(1L, 10L, 2L, 22L);
                // The compaction probe is from the original second fragment, not a coincidentally unmoved row.
                long probeId = compact ? 3L : 2L;
                var original = PublishedLanceSchemaOracle.observeBtree(
                        db, CATALOG, before, s3, oracle, false, expectedScores, probeId);
                processes.restartWithScalarIndexPair(original.manifest());
                String ddl = "CREATE INDEX by_id ON " + SOURCE
                        + " (id) USING BTREE WITH ('storage'='format','snapshot'='" + before + "')";
                var result = processes.query(ddl, FLIGHT);
                assertThat(result.output()).contains("by_id", "PUBLISHED");
                long selected = before + 1;
                assertThat(acceptedVersion(db)).isEqualTo(selected);
                var indexed = PublishedLanceSchemaOracle.observeBtree(
                        db, CATALOG, selected, s3, oracle, true, expectedScores, probeId);
                assertThat(indexed.rows()).isEqualTo(original.rows());
                Optional<AcceptedBtreeRemap> remappedSegment = Optional.empty();
                if (compact) {
                    int originalFragments = btreeFragmentCount(oracle, selected);
                    assertThat(originalFragments).isGreaterThan(1);
                    remappedSegment = Optional.of(compactIndexedBtree(processes, indexed.manifest(), selected, oracle));
                    selected++;
                    assertThat(acceptedVersion(db)).isEqualTo(selected);
                    var rewritten = PublishedLanceSchemaOracle.observeBtree(
                            db, CATALOG, selected, s3, oracle, true, expectedScores, probeId);
                    assertThat(rewritten.rows()).isEqualTo(indexed.rows());
                    // Verify the exact key projected by normal SQL below moved physically.
                    assertThat(rewritten.address(probeId)).isNotEqualTo(indexed.address(probeId));
                    assertThat(btreeFragmentCount(oracle, selected)).isLessThan(originalFragments);
                    // Reopen the older index after publishing the replacement, not from a prior local cache.
                    var history = Files.createDirectory(oracle.resolve("retained"));
                    var retained = PublishedLanceSchemaOracle.observeBtree(
                            db, CATALOG, selected - 1, s3, history, true, expectedScores, probeId);
                    assertThat(retained.rows()).isEqualTo(indexed.rows());
                    assertThat(retained.address(probeId)).isEqualTo(indexed.address(probeId));
                    assertThat(btreeFragmentCount(history, selected - 1)).isEqualTo(originalFragments);
                }
                observe.set(true);
                processes.restartWithScalarReader(oracle.resolve("btree-" + selected + ".log"));
                assertThat(acceptedVersion(db)).isEqualTo(selected);
                verifyBtreeQueries(processes, reader, peer, db, selected, remappedSegment, probeId, expectedScores);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance B-tree diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static int btreeFragmentCount(Path root, long version) throws java.io.IOException {
        String marker = "BTREE_FRAGMENT_COUNT ";
        try (var lines = Files.lines(root.resolve("btree-" + version + ".log"))) {
            var counts = lines.filter(line -> line.startsWith(marker))
                    .map(line -> Integer.parseInt(line.substring(marker.length()))).toList();
            assertThat(counts).hasSize(1);
            return counts.get(0);
        }
    }

    private record AcceptedBtreeRemap(UUID segment, String membersSha256) {}

    private static AcceptedBtreeRemap compactIndexedBtree(IndependentLocalProcesses processes, Path manifest,
            long indexedVersion, Path root) throws Exception {
        var directory = Files.createDirectory(root.resolve("compaction-evidence"));
        var reports = new EnumMap<TrustedReleaseRole, Path>(TrustedReleaseRole.class);
        for (var role : List.of(TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER,
                TrustedReleaseRole.LANCE_COMPACT_FINAL_PRODUCER, TrustedReleaseRole.LANCE_COMPACT_FINAL_OBSERVER)) {
            var report = directory.resolve(role.name() + ".json");
            JsonMapperFactory.shared().writeValue(report.toFile(), Map.of("testOnly", true, "role", role.name(),
                    "existingIndexedVersion", indexedVersion, "manifestSha256", LocalRuntimeArtifacts.hash(manifest)));
            reports.put(role, report);
        }
        var ports = processes.restartWithIndexedLanceCompaction(CATALOG, reports);
        var receipt = processes.query("COMPACT " + SOURCE, FLIGHT);
        return verifyOriginalBtreeCompactionReceipt(processes.metadataDataSource(), indexedVersion + 1, ports,
                receipt.output());
    }

    private static AcceptedBtreeRemap verifyOriginalBtreeCompactionReceipt(DataSource database, long version,
            IndependentLocalProcesses.CompactionPorts ports, String output) throws Exception {
        try (var connection = database.getConnection(); var query = connection.prepareStatement("""
                SELECT r.run_id, encode(m.manifest_sha256, 'hex') AS manifest_digest,
                       encode(m.exact_objects_sha256, 'hex') AS objects_digest,
                       p.worker_endpoint AS producer_endpoint, o.worker_endpoint AS observer_endpoint,
                       r.details->>'lance_compaction_index_segment' AS successor,
                       r.details->>'lance_compaction_index_members_sha256' AS index_members,
                       a.lance_maintenance_index_roster->>'successor' AS reserved_segment,
                       jsonb_array_length(a.lance_maintenance_index_roster->'members') AS reserved_members,
                       (SELECT count(DISTINCT w.uri) FROM write_commit_reserved_objects w
                        WHERE w.fingerprint=m.fingerprint AND w.state='VERIFIED') AS verified_slots,
                       (SELECT count(DISTINCT w.uri) FROM write_commit_reserved_objects w
                        JOIN managed_source_exact_closure_receipts c ON c.fingerprint=w.fingerprint
                            AND c.object_key=w.object_key AND c.version_id=w.object_version
                            AND c.size_bytes=w.bytes AND c.content_sha256=encode(w.sha256,'hex')
                        JOIN managed_source_objects owned ON owned.fingerprint=c.fingerprint
                            AND owned.relative_path=c.relative_path AND owned.size_bytes=c.size_bytes
                            AND owned.purpose='SOURCE' AND owned.cleanup_id IS NULL AND owned.deleted_at IS NULL
                        WHERE w.fingerprint=m.fingerprint AND w.state='VERIFIED'
                            AND w.uri=m.dataset_uri||'/'||owned.relative_path
                            AND starts_with(w.uri,m.dataset_uri||'/_indices/')) AS retained_members
                FROM managed_source_publications m
                JOIN managed_source_exact_closure_seals s USING(fingerprint)
                JOIN iceberg_object_owners a ON a.maintenance_publication_fingerprint=m.fingerprint
                JOIN table_control_maintenance_run r ON r.run_id::text=m.execution_id
                    AND r.details->>'lance_compaction_membership'=m.fingerprint
                    AND r.details->>'lance_compaction_observer_invocation'=s.invocation_id
                JOIN managed_source_prepare_invocations p ON p.fingerprint=m.fingerprint
                    AND p.execution_id=m.execution_id AND p.after_path=? AND p.state='DRAINED'
                JOIN managed_source_prepare_invocations o ON o.fingerprint=m.fingerprint
                    AND o.invocation_id=s.invocation_id AND o.execution_id=m.execution_id
                    AND o.after_path=? AND o.state='DRAINED' AND o.response_sha256=s.response_sha256
                WHERE m.catalog_name=? AND m.schema_name='default' AND m.table_name='records'
                    AND m.published_version=? AND m.state='ACCEPTED' AND r.state='SUCCEEDED'
                """)) {
            query.setString(1, LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.PRODUCER));
            query.setString(2, LanceCompactionFinalCommand.afterPath(LanceFinalizationRole.OBSERVER));
            query.setString(3, CATALOG);
            query.setLong(4, version);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(URI.create(row.getString("producer_endpoint")).getPort()).isEqualTo(ports.producer());
                assertThat(URI.create(row.getString("observer_endpoint")).getPort()).isEqualTo(ports.observer());
                assertThat(output).contains(row.getString("run_id"));
                var successor = UUID.fromString(row.getString("successor"));
                assertThat(row.getString("reserved_segment")).isEqualTo(successor.toString());
                int members = row.getInt("reserved_members");
                assertThat(members).isBetween(1, 64);
                assertThat(row.getLong("verified_slots")).isEqualTo(members + 2L);
                assertThat(row.getLong("retained_members")).isEqualTo(members);
                String membersSha256 = row.getString("index_members");
                assertThat(membersSha256).matches("[0-9a-f]{64}");
                assertThat(row.getString("manifest_digest")).matches("[0-9a-f]{64}");
                assertThat(row.getString("objects_digest")).matches("[0-9a-f]{64}");
                org.slf4j.LoggerFactory.getLogger(IndependentLancePartitionDatasetE2ETest.class).info(
                        "Lance COMPACT run={} version={} manifest={} objects={} segment={} indexMembers={}",
                        row.getObject("run_id"), version, row.getString("manifest_digest"),
                        row.getString("objects_digest"), successor, membersSha256);
                assertThat(row.next()).isFalse();
                return new AcceptedBtreeRemap(successor, membersSha256);
            }
        }
    }

    @Test
    void formatFullTextPublishesOriginalIndex(@org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle)
            throws Exception {
        publishSearch(oracle, 0);
    }

    @Test
    void formatVectorPublishesOriginalIndex(@org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle)
            throws Exception {
        publishSearch(oracle, 4);
    }

    @Test
    void formatEmbeddingWidthIsDerivedFromItsDeclaredField(@org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle)
            throws Exception {
        publishSearch(oracle, 384);
    }

    private static void publishSearch(java.nio.file.Path oracle, int dimensions) throws Exception {
        boolean vector = dimensions > 0;
        String tail = vector ? ", 0.0".repeat(dimensions - 1) : "";
        var target = new AtomicReference<URI>();
        var peerTarget = new AtomicReference<URI>();
        var observe = new java.util.concurrent.atomic.AtomicBoolean();
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var reader = new ProcessWorkerHttpRelay(target::get);
             var peer = new ProcessWorkerHttpRelay(peerTarget::get);
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try (var s3 = client(endpoint)) {
                processes.allowCatalog(CATALOG, "default");
                processes.reports().mapWorkerHttpPorts(worker -> {
                    if (!observe.get()) return worker.httpPort();
                    boolean selected = worker.workerId().equals("local-worker-1");
                    (selected ? target : peerTarget).set(
                            URI.create("http://" + worker.httpHost() + ":" + worker.httpPort()));
                    return (selected ? reader : peer).port();
                });
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                String field = vector ? "embedding" : "body";
                String column = vector ? "embedding VECTOR(" + dimensions + ")" : "body VARCHAR";
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, " + column + ")", FLIGHT);
                var values = new java.util.StringJoiner(",");
                for (int id = 1; id <= 16; id++) {
                    String value = vector ? "CAST(ARRAY[" + id + ".0" + tail + "] AS ARRAY(FLOAT))"
                            : id == 2 ? "'rarebird'" : "'common'";
                    values.add("(" + id + ", " + value + ")");
                }
                processes.command("INSERT INTO " + SOURCE + " VALUES " + values, FLIGHT);
                var db = processes.metadataDataSource();
                long before = acceptedVersion(db);
                var original = PublishedLanceSchemaOracle.verifySearch(db, CATALOG, before, s3, oracle,
                        dimensions, false);
                processes.restartWithSearchIndexPair(original, dimensions);
                String type = vector ? "VECTOR" : "INVERTED";
                String ddl = "CREATE INDEX by_field ON " + SOURCE + " (" + field + ") USING " + type
                        + " WITH ('storage'='format','snapshot'='" + before + "')";
                assertThat(processes.query(ddl, FLIGHT).output()).contains("by_field", "PUBLISHED");
                assertThat(acceptedVersion(db)).isEqualTo(before + 1);
                PublishedLanceSchemaOracle.verifySearch(db, CATALOG, before + 1, s3, oracle, dimensions, true);
                var report = oracle.resolve("search-" + (before + 1) + ".log");
                var scores = java.nio.file.Files.readAllLines(report).stream()
                        .filter(line -> line.startsWith("score=")).toList();
                assertThat(scores).hasSize(1);
                float expected = Float.parseFloat(scores.get(0).substring("score=".length()));
                observe.set(true);
                processes.restartWithSearchReader(report, dimensions);
                String search = vector
                        ? "SELECT id, embedding, lance_ivf_flat_l2(embedding, ARRAY[2" + tail
                                + "]) AS _distance FROM " + SOURCE + " ORDER BY _distance ASC LIMIT 1"
                        : "SELECT id, body, lance_bm25(body, 'rarebird') AS _score FROM "
                                + SOURCE + " ORDER BY _score DESC LIMIT 1";
                try (var jdbc = processes.openJdbc(); var sql = jdbc.createStatement();
                        var rows = sql.executeQuery(search)) {
                    assertThat(rows.next()).isTrue();
                    assertThat(rows.getLong(1)).isEqualTo(2);
                    if (vector) {
                        var coordinates = rows.getArray(2);
                        try {
                            assertThat(coordinates.getBaseType()).isEqualTo(java.sql.Types.REAL);
                            var valuesRead = coordinates.getArray();
                            assertThat(java.lang.reflect.Array.getLength(valuesRead)).isEqualTo(dimensions);
                            for (int i = 0; i < dimensions; i++) {
                                assertThat(java.lang.reflect.Array.get(valuesRead, i)).isEqualTo(i == 0 ? 2f : 0f);
                            }
                        } finally {
                            coordinates.free();
                        }
                    } else {
                        assertThat(rows.getString(2)).isEqualTo("rarebird");
                    }
                    assertThat(rows.getFloat(3)).isCloseTo(expected, org.assertj.core.data.Offset.offset(0.00001f));
                    assertThat(rows.wasNull()).isFalse();
                    assertThat(rows.next()).isFalse();
                }
                assertThat(reader.forwardingFailures()).isEmpty();
                assertThat(peer.forwardingFailures()).isEmpty();
                var clients = verifySearchClients(processes, search, dimensions, expected);
                verifySelectedIndex(reader, peer, db, before + 1, field, clients);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance search diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void publishedIntegerWideningRewritesTheOriginalFileAndPreservesEveryRowIdentity(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, score INTEGER)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE
                        + " VALUES (1, -2147483647), (2, CAST(NULL AS INTEGER)), (3, 2147483647)", FLIGHT);
                var db = processes.metadataDataSource();
                long original = acceptedVersion(db);
                assertThat(original).isPositive();
                processes.command("ALTER TABLE " + SOURCE + " ALTER COLUMN score TYPE BIGINT", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(original + 1);
                processes.enrollOrdinaryWorkers();
                processes.command("INSERT INTO " + SOURCE + " VALUES (4, 4294967297)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(original + 2);
                try (var s3 = client(endpoint)) {
                    PublishedLanceSchemaOracle.verifyWidening(db, CATALOG, original, s3, oracle);
                }
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    try (var rows = sql.executeQuery("SELECT id, score FROM " + SOURCE
                            + " FOR VERSION AS OF " + original + " ORDER BY id")) {
                        assertThat(rows.getMetaData().getColumnType(2)).isEqualTo(java.sql.Types.INTEGER);
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getInt(2)).isEqualTo(-2147483647);
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getObject(2)).isNull();
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getInt(2)).isEqualTo(Integer.MAX_VALUE);
                        assertThat(rows.next()).isFalse();
                    }
                    try (var rows = sql.executeQuery("SELECT score FROM " + SOURCE + " ORDER BY id")) {
                        assertThat(rows.getMetaData().getColumnType(1)).isEqualTo(java.sql.Types.BIGINT);
                        for (Long expected : java.util.Arrays.asList(-2147483647L, null, 2147483647L, 4294967297L)) {
                            assertThat(rows.next()).isTrue();
                            assertThat(rows.getObject(1)).isEqualTo(expected);
                        }
                        assertThat(rows.next()).isFalse();
                    }
                }
                verifyScalarClients(processes, "SELECT score FROM " + SOURCE
                        + " FOR VERSION AS OF " + (original + 1) + " WHERE id = ?", 1, -2147483647L);
                verifyScalarClients(processes, 4, 4294967297L);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance type change diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void publishedAlterPreservesHistoryAndAllocatesBeyondDroppedFields(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, score BIGINT, payload INTEGER)", FLIGHT);
                processes.command("ALTER TABLE " + SOURCE + " ALTER COLUMN payload TYPE BIGINT", FLIGHT);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 4294967297)", FLIGHT);
                long before = acceptedVersion(processes.metadataDataSource());
                assertThat(before).isPositive();
                processes.command("ALTER TABLE " + SOURCE + " RENAME COLUMN score TO points", FLIGHT);
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 1);
                processes.command("ALTER TABLE " + SOURCE + " DROP COLUMN payload", FLIGHT);
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 2);
                processes.command("ALTER TABLE " + SOURCE + " ADD COLUMN quality BIGINT", FLIGHT);
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 3);
                // Re-enrollment replaces the Coordinator JVM while retaining the same admitted Workers.
                processes.enrollOrdinaryWorkers();
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 3);
                processes.command("INSERT INTO " + SOURCE + " VALUES (2, 22, 202)", FLIGHT);
                assertThat(acceptedVersion(processes.metadataDataSource())).isEqualTo(before + 4);
                try (var s3 = client(endpoint)) {
                    PublishedLanceSchemaOracle.verify(processes.metadataDataSource(), CATALOG, before, s3, oracle);
                }
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    try (var rows = sql.executeQuery("SELECT id, points, quality FROM " + SOURCE + " ORDER BY id")) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(1);
                        assertThat(rows.getLong(2)).isEqualTo(10);
                        assertThat(rows.getObject(3)).isNull();
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(2);
                        assertThat(rows.getLong(2)).isEqualTo(22);
                        assertThat(rows.getLong(3)).isEqualTo(202);
                        assertThat(rows.next()).isFalse();
                    }
                    try (var rows = sql.executeQuery("SELECT score, payload FROM " + SOURCE
                            + " FOR VERSION AS OF " + before)) {
                        assertThat(rows.next()).isTrue();
                        assertThat(rows.getLong(1)).isEqualTo(10);
                        assertThat(rows.getLong(2)).isEqualTo(4_294_967_297L);
                        assertThat(rows.next()).isFalse();
                    }
                }
                verifyScalarClients(processes, "SELECT payload FROM " + SOURCE
                        + " FOR VERSION AS OF " + before + " WHERE id = ?", 1, 4_294_967_297L);
                verifyScalarClients(processes, "SELECT quality FROM " + SOURCE + " WHERE id = ?", 2, 202L);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance ALTER diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void ordinaryBlobExtentCreatesFirstTypedVersionAndReopensItsSuccessor(
            @org.junit.jupiter.api.io.TempDir Path evidence) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.enableBlobExtentFixtureWorkers();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                        + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')", FLIGHT);
                var db = processes.metadataDataSource();
                var report = evidence.resolve("allocated-original-source.json");
                String cohort = originalGenesisFixtureCohort(db, CATALOG, endpoint, false, report);
                processes.enrollBlobExtentFixture(cohort, report);
                var insert = "INSERT INTO " + SOURCE + " SELECT ";
                processes.command(insert + "CAST(101 AS BIGINT), ROW(data => X'41ff00', uri => CAST(NULL AS VARCHAR))",
                        FLIGHT);
                var first = extentFixtureSnapshot(db, 1);
                assertThat(acceptedVersion(db)).isOne();
                assertThat(org.pangrova.coordinator.metadata.LanceBlobExtentQualification.cohort(first))
                        .isEqualTo(cohort);
                try (var s3 = client(endpoint)) {
                    requireExactExtentFixtureObjects(db, first.membershipId(), s3, true);
                    requireExtentIndependentObservation(db, first.membershipId());
                    var firstRoot = requireDirectGenesisFixture(db, first.membershipId());
                    requireKeys(processes, " FOR VERSION AS OF 1", 101L);
                    var media = new byte[96 * 1024];
                    new java.util.Random(5963L).nextBytes(media);
                    processes.command(insert + "CAST(205 AS BIGINT), ROW(data => X'"
                            + java.util.HexFormat.of().formatHex(media) + "', uri => CAST(NULL AS VARCHAR))", FLIGHT);
                    var next = extentFixtureSnapshot(db, 2);
                    assertThat(acceptedVersion(db)).isEqualTo(2);
                    assertThat(org.pangrova.coordinator.metadata.LanceBlobExtentQualification.cohort(next))
                            .isEqualTo(cohort);
                    requireExtentFixtureRowCount(db, next.membershipId(), first.membershipId(), 2, true);
                    requireExactExtentFixtureObjects(db, next.membershipId(), s3, true);
                    requireExtentIndependentObservation(db, next.membershipId());
                    assertThat(extentFixtureRoot(db, next.membershipId()).getParentPackSha256())
                            .isEqualTo(firstRoot.getPackSha256());
                    processes.enrollOrdinaryWorkers();
                    requireKeys(processes, " FOR VERSION AS OF 1", 101L);
                    requireKeys(processes, " FOR VERSION AS OF 2", 101L, 205L);
                    requireExtentFixtureHistoricalReads(processes, media);
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Direct extent CREATE diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    /** Bind the test-only signed role to the real allocated head before any publication or reservation exists. */
    static String originalGenesisFixtureCohort(DataSource db, String catalog, URI endpoint, boolean tls,
            Path report) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT h.*,d.revision AS deployment_revision,
                       d.properties->>'native.storage.s3.endpoint' AS provider_endpoint,
                       d.properties->>'native.storage.s3.region' AS provider_region,
                       d.properties->>'native.storage.s3.path-style-access' AS path_style,
                       d.properties->>'native.storage.s3.tls-enabled' AS tls,
                       (SELECT count(*) FROM managed_source_publications p
                        WHERE p.catalog_name=h.catalog_name AND p.catalog_incarnation=h.catalog_incarnation
                          AND p.tenant_id=h.tenant_id AND p.table_id=h.table_id AND p.generation=h.generation)
                          AS publications
                  FROM managed_source_heads h JOIN catalog_definitions d
                    ON d.name=h.catalog_name AND d.incarnation_id=h.catalog_incarnation AND d.state='ACTIVE'
                 WHERE h.catalog_name=? AND h.schema_name='default' AND h.table_name='records'
                """)) {
            query.setString(1, catalog);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("visible_version")).isZero();
                assertThat(row.getLong("row_count")).isZero();
                assertThat(row.getLong("publications")).isZero();
                assertThat(row.getString("provider_endpoint")).isEqualTo(endpoint.toString());
                assertThat(row.getString("provider_region")).isEqualTo("us-east-1");
                assertThat(row.getString("path_style")).isEqualTo("true");
                assertThat(row.getString("tls")).isEqualTo(Boolean.toString(tls));
                var location = org.pangrova.filesystem.api.object.ObjectLocation.forRoot(
                        org.pangrova.connector.api.metadata.AcceptedSourceSnapshot.REVISION_PROFILE,
                        org.pangrova.common.enums.StorageType.S3, row.getString("dataset_uri"),
                        row.getString("provider_endpoint"), row.getString("provider_region"), Map.of(),
                        Map.of("path-style-access", row.getString("path_style")));
                var hex = java.util.HexFormat.of();
                var hash = org.pangrova.common.crypto.Sha256Digests.sha256();
                hash.update("pangrova.lance.managed-blob.stable-source.v1\0".getBytes(java.nio.charset.StandardCharsets.UTF_8));
                for (String field : List.of("catalog_name", "catalog_incarnation")) {
                    org.pangrova.common.crypto.Sha256Digests.updateUtf8Frame(hash, row.getString(field));
                }
                hash.update(ByteBuffer.allocate(Long.BYTES).putLong(row.getLong("deployment_revision")).array());
                for (String field : List.of("tenant_id", "table_id")) {
                    org.pangrova.common.crypto.Sha256Digests.updateUtf8Frame(hash, row.getString(field));
                }
                hash.update(ByteBuffer.allocate(Long.BYTES).putLong(row.getLong("generation")).array());
                org.pangrova.common.crypto.Sha256Digests.updateUtf8Frame(hash, row.getString("dataset_uri"));
                hash.update(row.getBytes("schema_sha256"));
                hash.update(hex.parseHex(location.revisionScopeSha256()));
                String cohort = "LANCE:S3:BLOB_EXTENT_ABI49_V1:" + hex.formatHex(hash.digest());
                JsonMapperFactory.shared().writeValue(report.toFile(), Map.ofEntries(
                        Map.entry("testOnly", true), Map.entry("visibleVersion", 0),
                        Map.entry("catalog", row.getString("catalog_name")),
                        Map.entry("catalogIncarnation", row.getString("catalog_incarnation")),
                        Map.entry("catalogRevision", row.getLong("deployment_revision")),
                        Map.entry("tableId", row.getString("table_id")), Map.entry("generation", row.getLong("generation")),
                        Map.entry("tenant", row.getString("tenant_id")), Map.entry("uri", row.getString("dataset_uri")),
                        Map.entry("physicalSchemaSha256", hex.formatHex(row.getBytes("schema_sha256"))),
                        Map.entry("exactProviderScope", location.revisionScopeSha256()), Map.entry("scope", cohort),
                        Map.entry("note", "Actual allocated original head only; test-only release, not production evidence")));
                assertThat(row.next()).isFalse();
                return cohort;
            }
        }
    }

    static org.pangrova.protocol.v2.LanceBlobExtentRoot requireDirectGenesisFixture(DataSource db,
            String membership) throws Exception {
        return requireDirectGenesisFixture(db, membership, 1);
    }

    private static org.pangrova.protocol.v2.LanceBlobExtentRoot requireDirectGenesisFixture(DataSource db,
            String membership, long expectedRows) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT p.base_version,p.published_version,p.inherited_membership,p.exact_receipt_protocol,p.row_count,
                       i.protocol,i.base_membership,s.data_count,s.data_bytes,
                       (SELECT count(*) FROM managed_source_exact_closure_members m
                        WHERE m.fingerprint=p.fingerprint) AS normalized_members,
                       (SELECT count(*) FROM managed_lance_blob_stage_members m
                        WHERE m.fingerprint=p.fingerprint AND m.role IN ('DATA','MEDIA')) AS delta_members,
                       (SELECT coalesce(sum(m.bytes),0) FROM managed_lance_blob_stage_members m
                        WHERE m.fingerprint=p.fingerprint AND m.role IN ('DATA','MEDIA')) AS delta_bytes
                  FROM managed_source_publications p JOIN managed_source_exact_closure_intents i USING(fingerprint)
                  JOIN managed_source_exact_closure_seals s USING(fingerprint)
                 WHERE p.fingerprint=? AND p.state='ACCEPTED'
                """)) {
            query.setString(1, membership);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("base_version")).isZero();
                assertThat(row.getLong("published_version")).isOne();
                assertThat(row.getString("inherited_membership")).isNull();
                assertThat(row.getString("base_membership")).isNull();
                assertThat(row.getInt("exact_receipt_protocol")).isEqualTo(3);
                assertThat(row.getLong("row_count")).isEqualTo(expectedRows);
                assertThat(row.getInt("protocol")).isEqualTo(2);
                assertThat(row.getLong("normalized_members")).isZero();
                assertThat(row.getLong("data_count")).isEqualTo(row.getLong("delta_members")).isBetween(1L, 256L);
                assertThat(row.getLong("data_bytes")).isEqualTo(row.getLong("delta_bytes")).isPositive();
                assertThat(row.next()).isFalse();
            }
        }
        var root = extentFixtureRoot(db, membership);
        assertThat(root.getVersion()).isOne();
        assertThat(root.getRows()).isEqualTo(expectedRows);
        assertThat(root.getParentPackSha256()).isEmpty();
        return root;
    }

    static org.pangrova.protocol.v2.LanceBlobExtentRoot extentFixtureRoot(DataSource db,
            String membership) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT inventory_bytes,candidate_observation_bytes FROM managed_lance_blob_stages WHERE fingerprint=?
                """)) {
            query.setString(1, membership);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                var inventory = org.pangrova.protocol.v2.LanceBlobStageInventory.parseFrom(row.getBytes(1));
                var observed = org.pangrova.protocol.v2.LanceBlobCandidateObserveResult.parseFrom(row.getBytes(2));
                assertThat(inventory.hasProducerExtentRoot()).isTrue();
                assertThat(observed.getSdkJoined()).isTrue();
                assertThat(observed.getFieldRowsCount()).isOne();
                assertThat(observed.getFieldRows(0).getExtentRoot()).isEqualTo(inventory.getProducerExtentRoot());
                assertThat(row.next()).isFalse();
                return inventory.getProducerExtentRoot();
            }
        }
    }

    @Test
    void ordinaryBlobExtentMigrationPreservesExactVersionAndHistoricalRows(
            @org.junit.jupiter.api.io.TempDir Path evidence) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.enableBlobExtentFixtureWorkers();
                processes.useHistoricalBlobRuntime();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                        + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')", FLIGHT);
                var insert = "INSERT INTO " + SOURCE + " SELECT ";
                processes.command(insert + "CAST(101 AS BIGINT), ROW(data => X'41ff00', uri => CAST(NULL AS VARCHAR))",
                        FLIGHT);
                var db = processes.metadataDataSource();
                var legacy = extentFixtureSnapshot(db, 1);
                assertThat(acceptedVersion(db)).isOne();
                requireKeys(processes, "", 101L);
                try (var s3 = client(endpoint)) {
                    requireExactExtentFixtureObjects(db, legacy.membershipId(), s3, false);
                    // Original P1 was truly published by its prior packaged runtime. Only now
                    // replace both Workers and Coordinator, preserving PG and provider bytes.
                    processes.upgradeHistoricalBlobRuntime();
                    assertThat(extentFixtureSnapshot(db, 1)).isEqualTo(legacy);
                    requireKeys(processes, "", 101L);
                    var report = evidence.resolve("legacy-parent.json");
                    JsonMapperFactory.shared().writeValue(report.toFile(), Map.of("testOnly", true,
                            "legacyMembership", legacy.membershipId(), "legacyVersion", legacy.version(),
                            "scope", org.pangrova.coordinator.metadata.LanceBlobExtentQualification.cohort(legacy),
                            "note", "Legacy prefix verified; permits test of a future extent append, not production proof"));
                    processes.enrollBlobExtentFixture(
                            org.pangrova.coordinator.metadata.LanceBlobExtentQualification.cohort(legacy), report);
                    var media = new byte[96 * 1024];
                    new java.util.Random(5963L).nextBytes(media);
                    processes.command(insert + "CAST(205 AS BIGINT), ROW(data => X'"
                            + java.util.HexFormat.of().formatHex(media) + "', uri => CAST(NULL AS VARCHAR))", FLIGHT);
                    var extent = extentFixtureSnapshot(db, 2);
                    assertThat(acceptedVersion(db)).isEqualTo(2);
                    assertThat(org.pangrova.coordinator.metadata.LanceBlobExtentQualification.cohort(extent))
                            .isEqualTo(org.pangrova.coordinator.metadata.LanceBlobExtentQualification.cohort(legacy));
                    requireExactExtentFixtureObjects(db, extent.membershipId(), s3, true);
                    requireExtentIndependentObservation(db, extent.membershipId());
                    processes.enrollOrdinaryWorkers();
                    requireKeys(processes, " FOR VERSION AS OF 1", 101L);
                    requireExtentFixtureHistoricalReads(processes, media);
                    assertThat(processes.reports().forwardingFailures()).isEmpty();
                }
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Extent fixture diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void ordinaryBlobExtentSuccessorCrossesLegacyCapacityWithAlignedAndPartialTail(
            @org.junit.jupiter.api.io.TempDir Path evidence) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.enableBlobExtentFixtureWorkers();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                        + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')", FLIGHT);
                var db = processes.metadataDataSource();
                var report = evidence.resolve("allocated-original-source.json");
                var cohort = originalGenesisFixtureCohort(db, CATALOG, endpoint, false, report);
                processes.enrollBlobExtentFixture(cohort, report);
                String insert = "INSERT INTO " + SOURCE + " SELECT CAST(n AS BIGINT), ";
                String inline = "ROW(data => X'41ff00', uri => CAST(NULL AS VARCHAR))";
                processes.command(insert + "CASE WHEN 1=1 THEN NULL ELSE " + inline
                        + " END FROM GENERATE_SERIES(1, 4092) AS s(n)", FLIGHT);
                var first = extentFixtureSnapshot(db, 1);
                requireDirectGenesisFixture(db, first.membershipId(), 4092);
                try (var s3 = client(endpoint)) {
                    requireExactExtentFixtureObjects(db, first.membershipId(), s3, true);
                    requireExtentIndependentObservation(db, first.membershipId());
                    verifyExtentFixtureSuccessors(processes, db, s3, first, insert);
                }
                assertThat(acceptedVersion(db)).isEqualTo(4);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Extent successor diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyExtentFixtureSuccessors(IndependentLocalProcesses processes, DataSource db, S3Client s3,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot first, String insert) throws Exception {
        var previous = first;
        String[] payloads = {"41ff00", "42fe01", "43fd02"};
        for (int index = 0; index < payloads.length; index++) {
            int baseRows = 4092 + 4 * index;
            long version = index + 2L;
            processes.command(insert + "ROW(data => X'" + payloads[index] + "', uri => CAST(NULL AS VARCHAR))"
                    + " FROM GENERATE_SERIES(" + (baseRows + 1) + ", " + (baseRows + 4) + ") AS s(n)", FLIGHT);
            var current = extentFixtureSnapshot(db, version);
            requireExtentFixtureRowCount(db, current.membershipId(), previous.membershipId(), baseRows + 4, true);
            requireExactExtentFixtureObjects(db, current.membershipId(), s3, true);
            requireExtentIndependentObservation(db, current.membershipId());
            assertThat(extentFixtureRoot(db, current.membershipId()).getParentPackSha256())
                    .isEqualTo(extentFixtureRoot(db, previous.membershipId()).getPackSha256());
            previous = current;
        }
        processes.enrollOrdinaryWorkers();
        requireExtentFixtureSuccessorRead(processes, 2, 4092, "Qf8A");
        requireExtentFixtureSuccessorRead(processes, 3, 4092, "Qf8A");
        requireExtentFixtureSuccessorRead(processes, 3, 4096, "Qv4B");
        requireExtentFixtureSuccessorRead(processes, 4, 4092, "Qf8A");
        requireExtentFixtureSuccessorRead(processes, 4, 4096, "Qv4B");
        requireExtentFixtureSuccessorRead(processes, 4, 4100, "Q/0C");
        requireExtentFixtureSuccessorRead(processes, 4, 4103, "Q/0C");
        var read = "CALL " + CATALOG + ".read_blob('default.records', 'payload', ";
        assertThat(processes.executeSql(read + "3, 4100, 0, 3)", FLIGHT).exitCode()).isNotZero();
    }

    private static void requireExtentFixtureSuccessorRead(IndependentLocalProcesses processes, long version,
            long rowId, String expected) throws Exception {
        String read = "CALL " + CATALOG + ".read_blob('default.records', 'payload', "
                + version + ", " + rowId + ", 0, 3)";
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
             var row = sql.executeQuery(read)) {
            assertThat(row.next()).isTrue();
            assertThat(row.getLong(2)).isEqualTo(3);
            assertThat(row.getString(3)).isEqualTo(expected);
            assertThat(row.next()).isFalse();
        }
    }

    static void requireExtentFixtureRowCount(DataSource db, String membership, String parent, long rows,
            boolean extent) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT p.row_count,p.inherited_membership,i.protocol,
                       (SELECT count(*) FROM managed_source_exact_closure_members m
                        WHERE m.fingerprint=p.fingerprint) AS normalized_members,
                       (SELECT count(*) FROM managed_lance_blob_stage_members m
                        WHERE m.fingerprint=p.fingerprint AND m.role IN ('DATA','MEDIA')) AS delta_members,
                       (SELECT coalesce(sum(m.bytes),0) FROM managed_lance_blob_stage_members m
                        WHERE m.fingerprint=p.fingerprint AND m.role IN ('DATA','MEDIA')) AS delta_bytes,
                       s.data_count,s.data_bytes,base.data_count AS base_count,
                       coalesce(base.data_bytes,
                           (SELECT sum(r.size_bytes) FROM managed_source_exact_closure_members m
                            JOIN managed_source_exact_closure_receipts r
                              ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path
                            WHERE m.fingerprint=p.inherited_membership)) AS base_bytes,
                       (SELECT count(*) FROM managed_lance_blob_stage_members m
                        JOIN managed_lance_blob_stage_members prior ON prior.fingerprint=p.inherited_membership
                            AND prior.relative_path=m.relative_path
                        WHERE m.fingerprint=p.fingerprint AND m.role IN ('DATA','MEDIA')) AS copied_members
                  FROM managed_source_publications p
                  JOIN managed_source_exact_closure_intents i USING(fingerprint)
                  JOIN managed_source_exact_closure_seals s USING(fingerprint)
                  LEFT JOIN managed_source_exact_closure_seals base ON base.fingerprint=p.inherited_membership
                 WHERE p.fingerprint=? AND p.state='ACCEPTED'
                """)) {
            query.setString(1, membership);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong("row_count")).isEqualTo(rows);
                assertThat(row.getString("inherited_membership")).isEqualTo(parent);
                assertThat(row.getInt("protocol")).isEqualTo(extent ? 2 : 1);
                if (extent) {
                    assertThat(row.getLong("normalized_members")).isZero();
                    assertThat(row.getLong("delta_members")).isBetween(1L, 256L);
                    assertThat(row.getLong("base_count")).isPositive();
                    assertThat(row.getLong("base_bytes")).isPositive();
                    assertThat(row.getLong("data_count"))
                            .isEqualTo(row.getLong("base_count") + row.getLong("delta_members"));
                    assertThat(row.getLong("data_bytes"))
                            .isEqualTo(row.getLong("base_bytes") + row.getLong("delta_bytes"));
                    assertThat(row.getLong("copied_members")).isZero();
                }
                assertThat(row.next()).isFalse();
            }
        }
    }

    @Test
    void ordinaryRetainedExtentBlobDatasetRestAndFlightUseOriginalHistoricalOwner(
            @org.junit.jupiter.api.io.TempDir Path evidence) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.enableBlobExtentFixtureWorkers();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                        + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')", FLIGHT);
                var db = processes.metadataDataSource();
                var report = evidence.resolve("allocated-original-source.json");
                var cohort = originalGenesisFixtureCohort(db, CATALOG, endpoint, false, report);
                processes.enrollBlobExtentFixture(cohort, report);
                String insert = "INSERT INTO " + SOURCE + " SELECT ";
                processes.command(insert + "CAST(101 AS BIGINT), ROW(data => X'41ff00', uri => CAST(NULL AS VARCHAR))",
                        FLIGHT);
                var first = extentFixtureSnapshot(db, 1);
                requireDirectGenesisFixture(db, first.membershipId());
                try (var s3 = client(endpoint)) {
                    requireExactExtentFixtureObjects(db, first.membershipId(), s3, true);
                    requireExtentIndependentObservation(db, first.membershipId());
                    var media = new byte[96 * 1024];
                    new java.util.Random(5963L).nextBytes(media);
                    processes.command(insert + "CAST(205 AS BIGINT), ROW(data => X'"
                            + java.util.HexFormat.of().formatHex(media) + "', uri => CAST(NULL AS VARCHAR))", FLIGHT);
                    var historical = extentFixtureSnapshot(db, 2);
                    requireExactExtentFixtureObjects(db, historical.membershipId(), s3, true);
                    requireExtentIndependentObservation(db, historical.membershipId());
                    var dataset = publishExtentFixtureDataset(processes, evidence, historical);
                    processes.command(insert + "CAST(303 AS BIGINT), ROW(data => X'43fd02', uri => CAST(NULL AS VARCHAR))",
                            FLIGHT);
                    assertThat(acceptedVersion(db)).isEqualTo(3);
                    requireExtentDatasetWindows(processes, evidence, historical, dataset, media);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException(
                        "Retained extent diagnostics retained at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static String publishExtentFixtureDataset(IndependentLocalProcesses processes, Path evidence,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot historical) throws Exception {
        String dataset = "spec_catalog.default.extent_blob";
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(SOURCE, "2"), "source_query", "SELECT payload FROM " + SOURCE,
                "schema", Map.of("payload", "ROW(data VARBINARY, uri VARCHAR)"), "lineage", List.of(SOURCE),
                "retention_until_epoch_ms", java.time.Instant.now().plus(java.time.Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + dataset + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + dataset + " PUBLISH VERSION 1", FLIGHT);
        var id = new org.pangrova.common.client.dataset.DatasetVersionId("spec_catalog", "default", "extent_blob", 1);
        try (var client = processes.coordinatorClientBuilder().build()) {
            var published = client.trainingDatasets().versionStatus(id);
            assertThat(published.sourceVersions()).singleElement()
                    .satisfies(member -> assertThat(member.snapshot()).isEqualTo("2"));
            assertThat(published.manifestSha256()).hasSize(64);
            JsonMapperFactory.shared().writeValue(evidence.resolve("extent-published-dataset.json").toFile(),
                    Map.of("logicalManifest", published.manifestSha256(), "sourceSnapshot", "2"));
            JsonMapperFactory.shared().writeValue(evidence.resolve("extent-blob-observation.json").toFile(),
                    Map.of("testOnly", true, "sourceMembership", historical.membershipId(),
                            "sourceManifestSha256", java.util.HexFormat.of().formatHex(historical.manifestSha256())));
            return published.manifestSha256();
        }
    }

    private static void requireExtentDatasetWindows(IndependentLocalProcesses processes, Path evidence,
            org.pangrova.connector.api.metadata.AcceptedSourceSnapshot historical, String dataset, byte[] media)
            throws Exception {
        var source = java.util.HexFormat.of().formatHex(historical.manifestSha256());
        Path flightReport = evidence.resolve("extent-blob-flight-enrollment.json");
        JsonMapperFactory.shared().writeValue(flightReport.toFile(), Map.of("testOnly", true,
                "sourceManifestSha256", source, "datasetManifestSha256", dataset));
        var worker = processes.enrollExtentDatasetFixture(evidence.resolve("extent-published-dataset.json"),
                evidence.resolve("extent-blob-observation.json"), flightReport);
        // This is the ordinary scalar SELECT, not the specialized Blob procedure or Dataset endpoint.
        requireKeys(processes, " FOR VERSION AS OF 1", 101L);
        requireKeys(processes, " FOR VERSION AS OF 2", 101L, 205L);
        requireKeys(processes, "", 101L, 205L, 303L);
        var id = new org.pangrova.common.client.dataset.DatasetVersionId("spec_catalog", "default", "extent_blob", 1);
        var window = new org.pangrova.common.client.dataset.DatasetBlobWindow("payload", 1, 65529, 47);
        byte[] expected = java.util.Arrays.copyOfRange(media, 65529, 65576);
        try (var http = processes.coordinatorClientBuilder().build()) {
            var client = http.trainingDatasets();
            var version = client.versionStatus(id);
            assertThat(version.manifestSha256()).isEqualTo(dataset);
            var rest = client.readBlobWindow(version, window, java.time.Duration.ofSeconds(20));
            assertThat(rest.sourceManifestSha256()).isEqualTo(source);
            assertThat(rest.sizeBytes()).isEqualTo((long) media.length);
            assertThat(rest.bytes().orElseThrow()).containsExactly(expected);
            try (var cursor = client.openBlobFlight(version, window, java.time.Duration.ofSeconds(25))) {
                assertThat(cursor.next()).isTrue();
                assertThat((byte[]) cursor.value(0)).isEqualTo(java.util.HexFormat.of().parseHex(dataset));
                assertThat((byte[]) cursor.value(1)).isEqualTo(java.util.HexFormat.of().parseHex(source));
                assertThat(cursor.value(2)).isEqualTo(Long.valueOf(media.length));
                assertThat((byte[]) cursor.value(3)).containsExactly(expected);
                assertThat(cursor.next()).isFalse();
                assertThat(cursor.completion()).isPresent();
                IndependentManagedBlobPublicationE2ETest.awaitBlobFlightTerminal(processes, cursor.readId(), worker, true);
                IndependentManagedBlobPublicationE2ETest.assertBlobReadRoot(processes.metadataDataSource(),
                        cursor.readId(), historical.membershipId());
            }
        }
        var api = new IndependentDatasetSnapshotE2ETest.Api(processes);
        var intent = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", dataset)
                .put("column", "payload").put("rowId", 2).put("offset", 0).put("length", 1);
        for (String route : List.of("blob-window", "blob-flight")) {
            var rejected = api.request("POST", "/v1/training-datasets/spec_catalog/default/extent_blob/versions/1/"
                    + route, intent);
            assertThat(rejected.statusCode()).isEqualTo(400);
            assertThat(rejected.body()).doesNotContain("resultEndpoint").doesNotContain("dataBase64");
        }
    }

    private static void requireExtentFixtureHistoricalReads(IndependentLocalProcesses processes, byte[] media)
            throws Exception {
        var read = "CALL " + CATALOG + ".read_blob('default.records', 'payload', ";
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            for (int version : new int[]{1, 2}) {
                try (var row = sql.executeQuery(read + version + ", 0, 1, 2)")) {
                    assertThat(row.next()).isTrue();
                    assertThat(row.getString(3)).isEqualTo("/wA=");
                    assertThat(row.next()).isFalse();
                }
            }
            try (var row = sql.executeQuery(read + "2, 1, 65529, 47)")) {
                assertThat(row.next()).isTrue();
                assertThat(row.getLong(2)).isEqualTo(media.length);
                assertThat(java.util.Base64.getDecoder().decode(row.getString(3)))
                        .containsExactly(java.util.Arrays.copyOfRange(media, 65529, 65576));
                assertThat(row.next()).isFalse();
            }
        }
        assertThat(processes.executeSql(read + "1, 1, 0, 1)", FLIGHT).exitCode()).isNotZero();
    }

    private static org.pangrova.connector.api.metadata.AcceptedSourceSnapshot extentFixtureSnapshot(
            DataSource db, long version) throws Exception {
        return extentFixtureSnapshot(db, CATALOG, version);
    }

    static org.pangrova.connector.api.metadata.AcceptedSourceSnapshot extentFixtureSnapshot(
            DataSource db, String catalog, long version) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT * FROM managed_source_publications
                 WHERE catalog_name=? AND schema_name='default' AND table_name='records'
                   AND state='ACCEPTED' AND published_version=?
                """)) {
            query.setString(1, catalog);
            query.setLong(2, version);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                var value = new org.pangrova.connector.api.metadata.AcceptedSourceSnapshot(
                        new org.pangrova.connector.api.metadata.SourceCatalogDeployment(row.getString("catalog_name"),
                                row.getString("catalog_incarnation"), row.getLong("catalog_revision")),
                        row.getString("tenant_id"), row.getString("table_id"), row.getLong("generation"),
                        row.getString("dataset_uri"), row.getLong("published_version"),
                        row.getString("manifest_relative_path"), row.getBytes("manifest_sha256"),
                        row.getBytes("schema_sha256"), row.getLong("manifest_size"), row.getString("naming_scheme"),
                        row.getString("fingerprint"), row.getLong("catalog_revision"),
                        row.getString("exact_revision_scope_sha256"));
                assertThat(row.next()).isFalse();
                return value;
            }
        }
    }

    private static void requireExactExtentFixtureObjects(DataSource db, String membership, S3Client s3,
            boolean extent) throws Exception {
        requireExactExtentFixtureObjects(db, membership, s3, "fixture-bucket", extent);
    }

    static void requireExactExtentFixtureObjects(DataSource db, String membership, S3Client s3, String bucket,
            boolean extent) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT m.role,m.bytes,m.sha256,m.object_key,m.version_id,m.state,i.protocol
                  FROM managed_lance_blob_stage_members m
                  JOIN managed_source_exact_closure_intents i USING(fingerprint)
                 WHERE m.fingerprint=? ORDER BY m.ordinal
                """)) {
            query.setString(1, membership);
            int count = 0;
            int packs = 0;
            try (var row = query.executeQuery()) {
                while (row.next()) {
                    count++;
                    assertThat(row.getString("state")).isEqualTo("VERIFIED");
                    assertThat(row.getInt("protocol")).isEqualTo(extent ? 2 : 1);
                    String version = row.getString("version_id");
                    assertThat(version).isNotBlank().isNotEqualTo("null");
                    var object = s3.getObjectAsBytes(request -> request.bucket(bucket)
                            .key(rowString(row, "object_key")).versionId(version));
                    byte[] bytes = object.asByteArray();
                    assertThat(object.response().versionId()).isEqualTo(version);
                    assertThat(bytes.length).isEqualTo(row.getLong("bytes"));
                    assertThat(org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes))
                            .isEqualTo(row.getString("sha256"));
                    if (row.getString("role").equals("EXTENT_PACK")) {
                        packs++;
                        assertThat(bytes.length).isBetween(1, 1024 * 1024);
                    }
                }
            }
            assertThat(count).isGreaterThanOrEqualTo(3);
            assertThat(packs).isEqualTo(extent ? 1 : 0);
        }
    }

    private static String rowString(java.sql.ResultSet row, String column) {
        try {
            return row.getString(column);
        } catch (java.sql.SQLException invalid) {
            throw new IllegalStateException(invalid);
        }
    }

    static void requireExtentIndependentObservation(DataSource db, String membership) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT producer.worker_endpoint,observer.worker_endpoint,producer.state,observer.state,
                       producer.response_sha256=sha256(s.retirement_bytes),
                       observer.response_sha256=sha256(s.candidate_observation_bytes),
                       observer.worker_endpoint=s.candidate_observer_endpoint
                  FROM managed_lance_blob_stages s
                  JOIN managed_source_prepare_invocations producer ON producer.invocation_id=s.invocation_id
                  JOIN managed_source_prepare_invocations observer ON observer.invocation_id=s.candidate_observer_invocation_id
                 WHERE s.fingerprint=? AND s.retirement_bytes IS NOT NULL AND s.candidate_observation_bytes IS NOT NULL
                """)) {
            query.setString(1, membership);
            try (var row = query.executeQuery()) {
                assertThat(row.next()).isTrue();
                assertThat(row.getString(1)).isNotEqualTo(row.getString(2));
                assertThat(row.getString(3)).isEqualTo("DRAINED");
                assertThat(row.getString(4)).isEqualTo("DRAINED");
                assertThat(row.getBoolean(5)).isTrue();
                assertThat(row.getBoolean(6)).isTrue();
                assertThat(row.getBoolean(7)).isTrue();
                assertThat(row.next()).isFalse();
            }
        }
    }

    @Test
    void managedBlobSqlPreservesNullAndEmptyAcrossAppend(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.enableBlobExtentFixtureWorkers();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                        + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')", FLIGHT);
                var db = processes.metadataDataSource();
                var enrolled = oracle.resolve("allocated-original-source.json");
                processes.enrollBlobExtentFixture(originalGenesisFixtureCohort(db, CATALOG, endpoint, false, enrolled),
                        enrolled);
                var insert = "INSERT INTO " + SOURCE + " SELECT ";
                var media = "ROW(data => X'41ff00', uri => CAST(NULL AS VARCHAR))";
                processes.command(insert + "CAST(101 AS BIGINT), " + media, FLIGHT);
                assertThat(acceptedVersion(db)).isOne();
                requireDirectGenesisFixture(db, extentFixtureSnapshot(db, 1).membershipId());
                processes.command(insert + "CAST(205 AS BIGINT), ROW(data => X'', uri => CAST(NULL AS VARCHAR))",
                        FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(2);
                processes.command(insert + "CAST(303 AS BIGINT), CASE WHEN 1=1 THEN NULL ELSE " + media + " END",
                        FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(3);
                var packed = "41ff00".repeat(32 * 1024);
                processes.command(insert + "CAST(404 AS BIGINT), ROW(data => X'" + packed
                        + "', uri => CAST(NULL AS VARCHAR))", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(4);
                for (var uri : List.of("CAST(NULL AS VARCHAR)", "CAST('unbound' AS VARCHAR)")) {
                    var rejected = processes.executeSql(insert + "CAST(409 AS BIGINT), "
                            + "ROW(data => CAST(NULL AS VARBINARY), uri => " + uri + ")", FLIGHT);
                    assertThat(rejected.exitCode()).isNotZero();
                    assertThat(acceptedVersion(db)).isEqualTo(4);
                }
                PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 4);
                requireKeys(processes, "", 101L, 205L, 303L, 404L);
                requireBlobWindows(processes, db, java.util.HexFormat.of().parseHex(packed));
                requireKeys(processes, " FOR VERSION AS OF 1", 101L);
                requireBlobCopy(processes, db, insert, java.util.HexFormat.of().parseHex(packed));
                var original = java.util.HexFormat.of().parseHex(packed);
                String jdbcManifest = requireJdbcMedia(processes, original);
                ClientMediaWindows.verify(processes, db, CATALOG, oracle, original, jdbcManifest);
                requireWholeBlobCopy(processes, db, insert, original);
                requireInlineBlobCopy(processes, db, insert);
                try (var s3 = client(endpoint)) {
                    requireExternalBlob(processes, db, insert, s3, original);
                    for (int version = 1; version <= 10; version++) {
                        var current = extentFixtureSnapshot(db, version);
                        requireExactExtentFixtureObjects(db, current.membershipId(), s3, true);
                        requireExtentIndependentObservation(db, current.membershipId());
                        if (version > 1) {
                            var prior = extentFixtureSnapshot(db, version - 1);
                            assertThat(extentFixtureRoot(db, current.membershipId()).getParentPackSha256())
                                    .isEqualTo(extentFixtureRoot(db, prior.membershipId()).getPackSha256());
                        }
                    }
                    PublishedLanceSchemaOracle.verifyBlob(db, CATALOG, s3, oracle);
                    ManagedBlobRetentionOracle.requireProtectedHistory(processes, CATALOG, original);
                    rejectFilteredBlobSource(processes, db, insert);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance Blob diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void expireRetainedBlobThroughJdbcKeepsTheInheritedExternalWindow() throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try (var s3 = client(endpoint)) {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.useHistoricalBlobRuntime();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, payload STRUCT(data VARBINARY, uri VARCHAR))"
                        + " WITH ('lance.blob.managed'='true', 'lance.blob.column.payload'='true')", FLIGHT);
                var db = processes.metadataDataSource();
                var insert = "INSERT INTO " + SOURCE + " SELECT ";
                var packed = "41ff00".repeat(32 * 1024);
                try (var clock = ManagedBlobRetentionOracle.firstPublicationClock(db)) {
                    processes.command(insert + "CAST(1 AS BIGINT), ROW(data => X'" + packed
                            + "', uri => CAST(NULL AS VARCHAR))", FLIGHT);
                    assertThat(acceptedVersion(db)).isOne();
                }
                processes.command(insert + "CAST(2 AS BIGINT), BLOB_SLICE('payload', 1, 0, 23, 70001, 'external')",
                        FLIGHT);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    for (int i = 3; i <= 11; i++) {
                        sql.execute(insert + "CAST(" + i + " AS BIGINT), ROW(data => X'ff', uri => CAST(NULL AS VARCHAR))");
                    }
                }
                assertThat(acceptedVersion(db)).isEqualTo(11);
                var original = extentFixtureSnapshot(db, 1);
                var current = extentFixtureSnapshot(db, 11);
                requireExactExtentFixtureObjects(db, original.membershipId(), s3, false);
                requireExactExtentFixtureObjects(db, current.membershipId(), s3, false);
                processes.upgradeHistoricalBlobRuntime();
                assertThat(extentFixtureSnapshot(db, 1)).isEqualTo(original);
                assertThat(extentFixtureSnapshot(db, 11)).isEqualTo(current);
                var reopened = processes.query("SELECT id FROM " + SOURCE + " ORDER BY id", FLIGHT);
                assertThat(IndependentLocalProcesses.outputRows(reopened.output())).containsExactly(
                        List.of("1"), List.of("2"), List.of("3"), List.of("4"), List.of("5"), List.of("6"),
                        List.of("7"), List.of("8"), List.of("9"), List.of("10"), List.of("11"));
                ManagedBlobRetentionOracle.requireExpired(processes, CATALOG, s3, java.util.HexFormat.of().parseHex(packed));
                assertThat(processes.reports().forwardingFailures()).isEmpty();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Blob expiry diagnostics at " + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void blobExpirationDeletesOnlyRetiredOriginalVersionsAcrossLeaseLoss() throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data")) {
            var endpoint = versionedBucket(objects);
            try (var s3 = client(endpoint)) {
                ManagedBlobRetentionOracle.requireExactReclaim(endpoint, s3);
            }
        }
    }

    @Test
    void firstPublicationMergeReadsDerivedSourcesOutsideTheWriter(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                var db = processes.metadataDataSource();
                assertThat(acceptedVersion(db)).isZero();
                String left = CATALOG + ".default.first_changes";
                String right = CATALOG + ".default.next_changes";
                for (var input : List.of(left, right)) {
                    processes.command("CREATE TABLE " + input + " (id BIGINT, score BIGINT, payload BIGINT)", FLIGHT);
                }
                processes.command("INSERT INTO " + left + " VALUES (1, 10, 100)", FLIGHT);
                processes.command("INSERT INTO " + right + " VALUES (2, 20, 200)", FLIGHT);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("MERGE INTO " + SOURCE + " t USING (SELECT * FROM " + left
                            + " UNION ALL SELECT * FROM " + right + ") s ON t.id = s.id "
                            + "WHEN NOT MATCHED THEN INSERT (id, score, payload) VALUES (s.id, s.score, s.payload)");
                }
                assertThat(acceptedVersion(db)).isOne();
                requireKeys(processes, "", 1L, 2L);
                try (var s3 = client(endpoint)) {
                    assertThat(PublishedLanceSchemaOracle.mergeRows(db, CATALOG, 1, s3, oracle))
                            .containsOnlyKeys(1L, 2L);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("First Lance MERGE diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void insertOnlyMergePreservesStableRowsAndHistory(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                String changes = CATALOG + ".default.changes";
                processes.command("CREATE TABLE " + changes + " (id BIGINT, score BIGINT, payload BIGINT)", FLIGHT);
                processes.command("INSERT INTO " + changes
                        + " VALUES (1, 10, 100), (2, 99, 999), (3, 30, 300)", FLIGHT);
                processes.command("INSERT INTO " + SOURCE
                        + " SELECT id, id * 10 AS score, id * 100 AS payload FROM " + changes + " WHERE id <= 2", FLIGHT);
                var db = processes.metadataDataSource();
                long before = acceptedVersion(db);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("MERGE INTO " + SOURCE + " t USING " + changes + " s ON t.id = s.id "
                            + "WHEN NOT MATCHED THEN INSERT (id, score, payload) VALUES (s.id, s.score, s.payload)");
                }
                assertThat(acceptedVersion(db)).isEqualTo(before + 1);
                requireKeys(processes, "", 1L, 2L, 3L);
                requireKeys(processes, " FOR VERSION AS OF " + before, 1L, 2L);
                try (var s3 = client(endpoint)) {
                    var original = PublishedLanceSchemaOracle.mergeRows(db, CATALOG, before, s3, oracle);
                    var merged = PublishedLanceSchemaOracle.mergeRows(db, CATALOG, before + 1, s3, oracle);
                    assertThat(original).containsOnlyKeys(1L, 2L);
                    assertThat(merged).containsAllEntriesOf(original).containsOnlyKeys(1L, 2L, 3L);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance MERGE diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void stableUpdateAndMatchedMergePreserveIdentityAcrossReplacements(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                var db = processes.metadataDataSource();
                processes.command("INSERT INTO " + SOURCE + " VALUES (10, 1, 100), (20, 2, 200), (30, 3, 300)", FLIGHT);
                long before = acceptedVersion(db);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("UPDATE " + SOURCE + " SET score = score + 10 WHERE id = 20");
                    assertThat(acceptedVersion(db)).isEqualTo(before + 1);
                    String changes = CATALOG + ".default.changes";
                    processes.command("CREATE TABLE " + changes + " (id BIGINT, score BIGINT, payload BIGINT)", FLIGHT);
                    processes.command("INSERT INTO " + changes + " VALUES (20, 22, 222), (40, 44, 444)", FLIGHT);
                    sql.execute("MERGE INTO " + SOURCE + " t USING " + changes + " s ON t.id = s.id "
                            + "WHEN MATCHED THEN UPDATE SET score = s.score, payload = s.payload "
                            + "WHEN NOT MATCHED THEN INSERT (id, score, payload) VALUES (s.id, s.score, s.payload)");
                    assertThat(acceptedVersion(db)).isEqualTo(before + 2);
                    sql.execute("MERGE INTO " + SOURCE + " t USING " + changes + " s ON t.id = s.id "
                            + "WHEN MATCHED THEN UPDATE SET score = t.score + s.score");
                    assertThat(acceptedVersion(db)).isEqualTo(before + 3);
                    processes.command("DELETE FROM " + SOURCE + " WHERE id = 10", FLIGHT);
                    assertThat(acceptedVersion(db)).isEqualTo(before + 4);
                    sql.execute("UPDATE " + SOURCE + " SET score = score + 6 WHERE id = 30");
                    assertThat(acceptedVersion(db)).isEqualTo(before + 5);
                    processes.command("INSERT INTO " + SOURCE + " VALUES (50, 5, 500)", FLIGHT);
                    assertThat(acceptedVersion(db)).isEqualTo(before + 6);
                    sql.execute("MERGE INTO " + SOURCE + " t USING (SELECT id + 100 AS id, score, payload FROM "
                            + changes + ") s ON t.id = s.id WHEN MATCHED THEN UPDATE SET score = s.score "
                            + "WHEN NOT MATCHED THEN INSERT (id, score, payload) VALUES (s.id, s.score, s.payload)");
                    assertThat(acceptedVersion(db)).isEqualTo(before + 7);
                }
                requireKeys(processes, "", 20L, 30L, 40L, 50L, 120L, 140L);
                requireKeys(processes, " FOR VERSION AS OF " + (before + 3), 10L, 20L, 30L, 40L);
                requireKeys(processes, " FOR VERSION AS OF " + before, 10L, 20L, 30L);
                try (var s3 = client(endpoint)) {
                    PublishedLanceSchemaOracle.verifyReplacements(db, CATALOG, before, s3, oracle);
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance UPDATE diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void emptyUpdatesAndAmbiguousMergePreserveAcceptedRows(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                var db = processes.metadataDataSource();
                processes.command("INSERT INTO " + SOURCE + " VALUES (1, 10, 100)", FLIGHT);
                long first = acceptedVersion(db);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("UPDATE " + SOURCE + " SET score = 777 WHERE id = 999");
                    assertThat(acceptedVersion(db)).isEqualTo(first + 1);
                    requireKeys(processes, "", 1L);
                    processes.command("DELETE FROM " + SOURCE + " WHERE id = 1", FLIGHT);
                    assertThat(acceptedVersion(db)).isEqualTo(first + 2);
                    requireKeys(processes, "");
                    sql.execute("UPDATE " + SOURCE + " SET score = 777");
                    assertThat(acceptedVersion(db)).isEqualTo(first + 3);
                    requireKeys(processes, "");
                    String changes = CATALOG + ".default.changes";
                    processes.command("CREATE TABLE " + changes + " (id BIGINT, score BIGINT, payload BIGINT)", FLIGHT);
                    processes.command("INSERT INTO " + changes + " VALUES (1, 110, 1100), (2, 120, 1200)", FLIGHT);
                    String merge = "MERGE INTO " + SOURCE + " t USING ";
                    String actions = " s ON t.id = s.id WHEN MATCHED THEN UPDATE SET score = s.score "
                            + "WHEN NOT MATCHED THEN INSERT (payload, id, score) VALUES (s.payload, s.id, s.score)";
                    sql.execute(merge + "(SELECT score, payload, id FROM "
                            + "(SELECT id + 10 AS id, payload, score FROM " + changes + ") q)" + actions);
                    assertThat(acceptedVersion(db)).isEqualTo(first + 4);
                    requireKeys(processes, "", 11L, 12L);
                    processes.command("INSERT INTO " + changes + " VALUES (11, 555, 1), (11, 777, 2)", FLIGHT);
                    var rejected = processes.executeSql(merge + changes + actions, FLIGHT);
                    assertThat(rejected.exitCode()).isNotZero();
                    assertThat(rejected.errors()).containsAnyOf("duplicate or unordered stable mutation ID",
                            "MERGE target row matched more than one source row");
                    assertThat(acceptedVersion(db)).isEqualTo(first + 4);
                    requireKeys(processes, "", 11L, 12L);
                }
                try (var s3 = client(endpoint)) {
                    var original = PublishedLanceSchemaOracle.mergeRows(db, CATALOG, first, s3, oracle);
                    assertThat(original).containsOnlyKeys(1L);
                    assertThat(PublishedLanceSchemaOracle.mergeRows(db, CATALOG, first + 1, s3, oracle))
                            .isEqualTo(original);
                    for (long version : List.of(first + 2, first + 3)) {
                        assertThat(PublishedLanceSchemaOracle.mergeRows(db, CATALOG, version, s3, oracle)).isEmpty();
                    }
                    var inserted = PublishedLanceSchemaOracle.mergeRows(db, CATALOG, first + 4, s3, oracle);
                    assertThat(inserted).containsOnlyKeys(11L, 12L);
                    assertThat(inserted.values()).doesNotContain(original.get(1L));
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance ambiguous MERGE diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    @Test
    void stableTakePreservesRequestOrderAcrossUpdatesAndDeletes(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.enableSecondTenant();
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                var db = processes.metadataDataSource();
                for (long key : List.of(7L, 44L, 9L)) {
                    processes.command("INSERT INTO " + SOURCE + " VALUES (" + key + ", " + (key * 10)
                            + ", " + (key * 100) + ")", FLIGHT);
                }
                long first = acceptedVersion(db);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    sql.execute("UPDATE " + SOURCE + " SET score = 777 WHERE id = 44");
                    processes.command("DELETE FROM " + SOURCE + " WHERE id = 7", FLIGHT);
                    assertThat(acceptedVersion(db)).isEqualTo(first + 2);
                    Map<Long, Long> original;
                    try (var s3 = client(endpoint)) {
                        original = PublishedLanceSchemaOracle.mergeRows(db, CATALOG, first, s3, oracle);
                    }
                    assertThat(original).containsOnlyKeys(7L, 44L, 9L);
                    String rows = "ARRAY[" + original.get(44L) + ", " + original.get(7L) + ", "
                            + original.get(44L) + ", " + original.get(9L) + ", 9223372036854775807]";
                    String select = "SELECT id, score, STABLE_TAKE(" + rows + ") AS pos FROM " + SOURCE;
                    for (long version : List.of(first, first + 2)) {
                        var actual = new ArrayList<List<Long>>();
                        String statement = select + " FOR VERSION AS OF " + version + " ORDER BY pos";
                        try (var result = sql.executeQuery(statement)) {
                            assertThat(result.getMetaData().getColumnCount()).isEqualTo(3);
                            assertThat(result.getMetaData().getColumnLabel(3)).isEqualTo("pos");
                            while (result.next()) {
                                actual.add(List.of(result.getLong(1), result.getLong(2), result.getLong(3)));
                            }
                        }
                        if (version == first) {
                            assertThat(actual).containsExactly(List.of(44L, 440L, 1L), List.of(7L, 70L, 2L),
                                    List.of(44L, 440L, 3L), List.of(9L, 90L, 4L));
                        } else {
                            assertThat(actual).containsExactly(List.of(44L, 777L, 1L), List.of(44L, 777L, 3L),
                                    List.of(9L, 90L, 4L));
                        }
                    }
                    String query = "SELECT id, score, STABLE_TAKE(ARRAY[?, ?, ?, ?, ?]) AS pos FROM " + SOURCE
                            + " FOR VERSION AS OF " + (first + 2) + " ORDER BY pos";
                    verifyOrderedClients(processes, query, List.of(original.get(44L), original.get(7L),
                            original.get(44L), original.get(9L), Long.MAX_VALUE));
                    try (var other = processes.openSecondTenantJdbc(); var peer = other.createStatement()) {
                        String pinned = select + " FOR VERSION AS OF " + first + " ORDER BY pos";
                        org.assertj.core.api.Assertions.assertThatThrownBy(() -> peer.executeQuery(pinned))
                                .isInstanceOf(java.sql.SQLException.class)
                                .hasMessageContaining("Object 'default' not found within '" + CATALOG + "'");
                    }
                    verifyProtectedTake(db, sql, select, first);
                    String hidden = select.replace("id, score", "\"$pangrova$stable_row_id\"")
                            + " FOR VERSION AS OF " + first + " ORDER BY pos";
                    org.assertj.core.api.Assertions.assertThatThrownBy(() -> sql.executeQuery(hidden))
                            .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("stable_row_id");
                    org.assertj.core.api.Assertions.assertThatThrownBy(() -> sql.executeQuery(select + " ORDER BY pos"))
                            .isInstanceOf(java.sql.SQLException.class).hasMessageContaining("STABLE_TAKE");
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance STABLE_TAKE diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyProtectedTake(DataSource db, java.sql.Statement sql, String select, long first)
            throws java.sql.SQLException {
        var tables = new org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore(db);
        var table = tables.find(CATALOG, "default", "records").orElseThrow().tableId();
        var filter = new org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore(db);
        filter.savePolicy(new org.pangrova.security.api.rowfilter.RowPolicy(0, "only_44", CATALOG, "default",
                "records", "id = 44", List.of(), true, 1, table));
        var masks = new org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore(db);
        masks.saveColumnMask(new org.pangrova.security.api.mask.ColumnMask(0, "hide_score", CATALOG, "default",
                "records", "score", "0", List.of(), List.of(), true, table));
        for (long version : List.of(first, first + 2)) {
            try (var result = sql.executeQuery(select + " FOR VERSION AS OF " + version + " ORDER BY pos")) {
                assertThat(result.getMetaData().getColumnCount()).isEqualTo(3);
                for (int index : List.of(1, 3)) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getLong(1)).isEqualTo(44);
                    assertThat(result.getLong(2)).isZero();
                    assertThat(result.wasNull()).isFalse();
                    assertThat(result.getLong(3)).isEqualTo(index);
                }
                assertThat(result.next()).isFalse();
            }
        }
    }

    private static void verifyOrderedClients(IndependentLocalProcesses processes, String sql, List<Object> bindings)
            throws Exception {
        var expected = List.of(List.of(44L, 777L, 1L), List.of(44L, 777L, 3L), List.of(9L, 90L, 4L));
        long deadline = System.currentTimeMillis() + Duration.ofMinutes(1).toMillis();
        try (var http = processes.coordinatorClientBuilder().build()) {
            var read = http.beginQuery(sql, bindings, Map.of());
            try (var rows = http.openResult(ProcessQueryResults.awaitResult(read, deadline), deadline)) {
                for (var row : expected) {
                    assertThat(rows.next()).isTrue();
                    for (int i = 0; i < row.size(); i++) assertThat(rows.value(i)).isEqualTo(row.get(i));
                }
                assertThat(rows.next()).isFalse();
            }
        }
        var cli = processes.requireSuccessfulExecution(
                processes.executeSql(sql, FLIGHT, Duration.ofMinutes(1), Map.of(), bindings),
                org.pangrova.common.enums.ResultDisposition.STREAM, FLIGHT);
        assertThat(IndependentLocalProcesses.outputRows(cli.output())).containsExactly(
                List.of("44", "777", "1"), List.of("44", "777", "3"), List.of("9", "90", "4"));
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) processes.verifyInstalledSqlRows(Path.of(python), sql, bindings, expected);
    }

    @Test
    void stableDeleteRetainsHistoricalRowsAcrossRepeatedMutations(
            @org.junit.jupiter.api.io.TempDir java.nio.file.Path oracle) throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceTable(processes, endpoint);
                processes.command("INSERT INTO " + SOURCE
                        + " VALUES (101, 10, 1), (205, 20, 2), (303, 20, 3), (409, 40, 4)", FLIGHT);
                var db = processes.metadataDataSource();
                long before = acceptedVersion(db);
                processes.command("DELETE FROM " + SOURCE + " WHERE score = 20", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 1);
                requireKeys(processes, "", 101L, 409L);
                processes.command("DELETE FROM " + SOURCE + " WHERE score = 20", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 1);
                processes.command("DELETE FROM " + SOURCE + " WHERE id = 101", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 2);
                requireKeys(processes, "", 409L);
                processes.command("DELETE FROM " + SOURCE, FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 3);
                requireKeys(processes, "");
                requireKeys(processes, " FOR VERSION AS OF " + before, 101L, 205L, 303L, 409L);
                requireKeys(processes, " FOR VERSION AS OF " + (before + 1), 101L, 409L);
                processes.command("INSERT INTO " + SOURCE + " VALUES (551, 50, 5), (602, 60, 6)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 4);
                requireKeys(processes, "", 551L, 602L);
                processes.command("DELETE FROM " + SOURCE + " WHERE id = 602", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 5);
                processes.command("INSERT INTO " + SOURCE + " VALUES (703, 70, 7)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 6);
                requireKeys(processes, "", 551L, 703L);
                processes.command("INSERT INTO " + SOURCE + " VALUES (804, 80, 8)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 7);
                requireKeys(processes, "", 551L, 703L, 804L);
                requireKeys(processes, " FOR VERSION AS OF " + (before + 3));
                requireKeys(processes, " FOR VERSION AS OF " + (before + 5), 551L);
                var rejected = processes.executeSql("UPDATE " + SOURCE + " SET score = 99 WHERE id = 551", FLIGHT);
                assertThat(rejected.exitCode()).isNotZero();
                assertThat(processes.coordinatorLog())
                        .contains("A whole-table write cannot preserve stable row identity");
                assertThat(acceptedVersion(db)).isEqualTo(before + 7);
                processes.command("INSERT OVERWRITE " + SOURCE + " VALUES (101, 90, 9)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 8);
                requireKeys(processes, "", 101L);
                processes.command("INSERT INTO " + SOURCE + " VALUES (1001, 100, 10)", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(before + 9);
                requireKeys(processes, "", 101L, 1001L);
                requireKeys(processes, " FOR VERSION AS OF " + (before + 7), 551L, 703L, 804L);
                requireKeys(processes, " FOR VERSION AS OF " + before, 101L, 205L, 303L, 409L);
                try (var s3 = client(endpoint)) {
                    PublishedLanceSchemaOracle.verifyDeletion(db, CATALOG, before, s3, oracle);
                }
                await().atMost(Duration.ofSeconds(10)).until(() -> processes.coordinatorLogged(
                        "event=maintenance_cycle_finished table=" + SOURCE + " priority=INTERVAL outcome=SKIPPED"));
                assertThat(processes.coordinatorLog()).doesNotContain("event=maintenance_failed table=" + SOURCE);
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance DELETE diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static String requireJdbcMedia(IndependentLocalProcesses processes, byte[] original) throws Exception {
        try (var connection = processes.openJdbc()) {
            var client = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
            assertThat(client.mediaRef(CATALOG, "default", "records", "payload", 3, 2)).isEmpty();
            var empty = client.mediaRef(CATALOG, "default", "records", "payload", 2, 1).orElseThrow();
            assertThat(empty.size()).isZero();
            assertThat(empty.readAt(0, 0)).isEmpty();
            var ref = client.mediaRef(CATALOG, "default", "records", "payload", 5, 4).orElseThrow();
            var expected = java.util.Arrays.copyOfRange(original, 17, original.length - 12);
            assertThat(ref.size()).isEqualTo(expected.length);
            var digest = org.pangrova.common.crypto.Sha256Digests.sha256();
            try (var first = ref.open(); var second = ref.open()) {
                var data = java.nio.ByteBuffer.allocate(100000);
                assertThat(second.position(ref.size() - 17).read(data)).isEqualTo(17);
                assertThat(second.read(data)).isEqualTo(-1);
                assertThat(java.util.Arrays.copyOf(data.array(), 17))
                        .containsExactly(java.util.Arrays.copyOfRange(expected, expected.length - 17, expected.length));
                assertThat(ref.readAt(65529, 47)).containsExactly(java.util.Arrays.copyOfRange(expected, 65529, 65576));
                assertThat(second.position()).isEqualTo(ref.size());
                assertThat(first.position()).isZero();
                data.clear();
                assertThat(first.read(data)).isEqualTo(65536);
                assertThat(first.read(data)).isEqualTo(expected.length - 65536);
                assertThat(first.read(data)).isEqualTo(-1);
                digest.update(data.flip());
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> second.write(data))
                        .isInstanceOf(java.nio.channels.NonWritableChannelException.class);
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> ref.readAt(0, 65537))
                        .isInstanceOf(java.sql.SQLDataException.class);
                assertThat(second.position(0).read(java.nio.ByteBuffer.allocate(0))).isZero();
            }
            String actual = java.util.HexFormat.of().formatHex(digest.digest());
            assertThat(actual).isEqualTo(org.pangrova.common.crypto.Sha256Digests.sha256Hex(expected));
            org.slf4j.LoggerFactory.getLogger(IndependentLancePartitionDatasetE2ETest.class)
                    .info("Lance JDBC manifest={} media={}", ref.manifestSha256(), actual);
            return ref.manifestSha256();
        }
    }

    private static void requireBlobCopy(IndependentLocalProcesses processes, javax.sql.DataSource db,
            String insert, byte[] original) throws Exception {
        OriginalBlobAdmissionEvidence.install(db);
        String copy = insert + "CAST(505 AS BIGINT), BLOB_SLICE('payload', ";
        for (String invalid : List.of("3, 3, 17, 98275)", "4, 3, 98303, 2)", "4, 2, 0, 1)")) {
            assertThat(processes.executeSql(copy + invalid, FLIGHT).exitCode()).isNotZero();
            assertThat(acceptedVersion(db)).isEqualTo(4);
        }
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 4);
        processes.command(copy + "4, 3, 17, 98275)", FLIGHT);
        assertThat(acceptedVersion(db)).isEqualTo(5);
        assertThat(processes.executeSql(copy + "4, 3, 17, 98275)", FLIGHT).exitCode()).isNotZero();
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 5);
        requireKeys(processes, "", 101L, 205L, 303L, 404L, 505L);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var result = sql.executeQuery("CALL " + CATALOG
                        + ".read_blob('default.records', 'payload', 5, 4, 65529, 47)")) {
            assertThat(result.next()).isTrue();
            assertThat(result.getLong(2)).isEqualTo(original.length - 29);
            assertThat(java.util.Base64.getDecoder().decode(result.getString(3)))
                    .containsExactly(java.util.Arrays.copyOfRange(original, 17 + 65529, 17 + 65529 + 47));
            assertThat(result.next()).isFalse();
        }
    }

    private static void requireWholeBlobCopy(IndependentLocalProcesses processes, javax.sql.DataSource db,
            String insert, byte[] original) throws Exception {
        String copy = insert + "CAST(606 AS BIGINT), BLOB_SLICE('payload', ";
        // Previous version, adjacent DATA bytes, empty and NULL values cannot create a new publication.
        for (String invalid : List.of("4, 3)", "5, 0, 2, 2)", "5, 1)", "5, 2)")) {
            assertThat(processes.executeSql(copy + invalid, FLIGHT).exitCode()).isNotZero();
        }
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 5);
        processes.command(copy + "5, 3)", FLIGHT);
        assertThat(acceptedVersion(db)).isEqualTo(6);
        assertThat(processes.executeSql(copy + "5, 3)", FLIGHT).exitCode()).isNotZero();
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 6);
        requireKeys(processes, "", 101L, 205L, 303L, 404L, 505L, 606L);
        requireKeys(processes, " FOR VERSION AS OF 5", 101L, 205L, 303L, 404L, 505L);
        try (var connection = processes.openJdbc()) {
            var client = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
            var copyRef = client.mediaRef(CATALOG, "default", "records", "payload", 6, 5).orElseThrow();
            assertThat(copyRef.size()).isEqualTo(original.length);
            for (int start = 0; start < original.length; start += 65536) {
                int end = Math.min(start + 65536, original.length);
                assertThat(copyRef.readAt(start, end - start))
                        .containsExactly(java.util.Arrays.copyOfRange(original, start, end));
            }
        }
    }

    private static void requireInlineBlobCopy(IndependentLocalProcesses processes, javax.sql.DataSource db,
            String insert) throws Exception {
        String range = insert + "CAST(707 AS BIGINT), BLOB_SLICE('payload', 6, 0, 1, 2)";
        processes.command(range, FLIGHT);
        assertThat(acceptedVersion(db)).isEqualTo(7);
        assertThat(processes.executeSql(range, FLIGHT).exitCode()).isNotZero();
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 7);
        processes.command(insert + "CAST(808 AS BIGINT), BLOB_SLICE('payload', 7, 0)", FLIGHT);
        assertThat(acceptedVersion(db)).isEqualTo(8);
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 8);
        requireKeys(processes, " FOR VERSION AS OF 6", 101L, 205L, 303L, 404L, 505L, 606L);
        requireKeys(processes, "", 101L, 205L, 303L, 404L, 505L, 606L, 707L, 808L);
        try (var connection = processes.openJdbc()) {
            var client = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
            var part = client.mediaRef(CATALOG, "default", "records", "payload", 7, 6).orElseThrow();
            assertThat(part.size()).isEqualTo(2);
            assertThat(part.readAt(0, 2)).containsExactly((byte) 0xff, (byte) 0);
            var whole = client.mediaRef(CATALOG, "default", "records", "payload", 8, 7).orElseThrow();
            assertThat(whole.size()).isEqualTo(3);
            assertThat(whole.readAt(0, 3)).containsExactly((byte) 0x41, (byte) 0xff, (byte) 0);
        }
    }

    private static void requireExternalBlob(IndependentLocalProcesses processes, DataSource db, String insert,
            S3Client s3, byte[] original) throws Exception {
        String prefix = insert + "CAST(909 AS BIGINT), BLOB_SLICE('payload', ";
        for (var invalid : List.of("8, 0, 1, 2, 'external'", "8, 3, 23, 70001, 's3://bucket/key'",
                "7, 3, 23, 70001, 'external'", "8, 3, 98303, 2, 'external'")) {
            assertThat(processes.executeSql(prefix + invalid + ")", FLIGHT).exitCode()).isNotZero();
        }
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 8);
        // A fresh version under the same S3 key must never enter the descriptor or its observation.
        PublishedLanceSchemaOracle.shadowOriginalBlob(db, CATALOG, s3);
        processes.command(prefix + "8, 3, 23, 70001, 'external')", FLIGHT);
        assertThat(acceptedVersion(db)).isEqualTo(9);
        assertThat(processes.executeSql(prefix + "9, 8, 0, 2, 'external')", FLIGHT).exitCode()).isNotZero();
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 9);
        processes.command(insert + "CAST(1010 AS BIGINT), BLOB_SLICE('payload', 9, 0)", FLIGHT);
        assertThat(acceptedVersion(db)).isEqualTo(10);
        requireKeys(processes, "", 101L, 205L, 303L, 404L, 505L, 606L, 707L, 808L, 909L, 1010L);
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            var client = connection.unwrap(org.pangrova.client.jdbc.PangrovaConnection.class);
            for (int version : List.of(9, 10)) {
                var ref = client.mediaRef(CATALOG, "default", "records", "payload", version, 8).orElseThrow();
                assertThat(ref.size()).isEqualTo(70001);
                assertThat(ref.readAt(0, 65536)).containsExactly(java.util.Arrays.copyOfRange(original, 23, 65559));
                assertThat(ref.readAt(65536, 4465))
                        .containsExactly(java.util.Arrays.copyOfRange(original, 65559, 70024));
            }
            try (var result = sql.executeQuery("CALL " + CATALOG
                    + ".read_blob('default.records', 'payload', 10, 8, 65529, 47)")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getLong(2)).isEqualTo(70001);
                assertThat(java.util.Base64.getDecoder().decode(result.getString(3)))
                        .containsExactly(java.util.Arrays.copyOfRange(original, 65552, 65599));
                assertThat(result.next()).isFalse();
            }
            var historical = client.mediaRef(CATALOG, "default", "records", "payload", 4, 3).orElseThrow();
            assertThat(historical.readAt(23, 47)).containsExactly(java.util.Arrays.copyOfRange(original, 23, 70));
        }
    }

    private static void rejectFilteredBlobSource(IndependentLocalProcesses processes, DataSource db, String insert)
            throws Exception {
        var tables = new org.pangrova.persistence.table.postgresql.control.JdbcTableControlStore(db);
        var table = tables.find(CATALOG, "default", "records").orElseThrow().tableId();
        var filter = new org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore(db);
        filter.savePolicy(new org.pangrova.security.api.rowfilter.RowPolicy(0, "only_first_inline", CATALOG, "default",
                "records", "id = 101", List.of(), true, 1, table));
        // Even a row visible through the policy cannot supply the unrestricted read required for copying.
        requireKeys(processes, "", 101L);
        long pins = originalMediaPins(db);
        for (String source : List.of("10, 0", "10, 3, 23, 70001, 'external'")) {
            var denied = processes.executeSql(insert + "CAST(1111 AS BIGINT), BLOB_SLICE('payload', "
                    + source + ")", FLIGHT);
            assertThat(denied.exitCode()).isNotZero();
            assertThat(denied.errors()).contains("untransformed SELECT");
            assertThat(originalMediaPins(db)).isEqualTo(pins);
        }
        PublishedLanceSchemaOracle.requireNoUnacceptedBlobStage(db, CATALOG, 10);
    }

    private static long originalMediaPins(DataSource db) throws java.sql.SQLException {
        try (var connection = db.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery("""
                        SELECT count(*) FROM managed_source_retained_snapshot_pins
                        WHERE owner_namespace LIKE 'original-blob-write:%' AND owner_attempt='retained-media'
                        """)) {
            assertThat(rows.next()).isTrue();
            return rows.getLong(1);
        }
    }

    private static void requireBlobWindows(IndependentLocalProcesses processes, javax.sql.DataSource db,
            byte[] media) throws Exception {
        var read = "CALL " + CATALOG + ".read_blob('default.records', 'payload', ";
        try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
            for (var range : List.of(new int[]{65529, 47}, new int[]{media.length - 29, 29},
                    new int[]{0, 65536}, new int[]{37, 0})) {
                try (var result = sql.executeQuery(read + "4, 3, " + range[0] + ", " + range[1] + ")")) {
                    assertThat(result.next()).isTrue();
                    assertThat(result.getBoolean(1)).isFalse();
                    assertThat(result.getLong(2)).isEqualTo(media.length);
                    assertThat(java.util.Base64.getDecoder().decode(result.getString(3)))
                            .containsExactly(java.util.Arrays.copyOfRange(media, range[0], range[0] + range[1]));
                    assertThat(result.next()).isFalse();
                }
            }
            try (var result = sql.executeQuery(read + "1, 0, 1, 2)")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getLong(2)).isEqualTo(3);
                assertThat(result.getString(3)).isEqualTo("/wA=");
            }
            try (var result = sql.executeQuery(read + "2, 1, 0, 0)")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getBoolean(1)).isFalse();
                assertThat(result.getLong(2)).isZero();
                assertThat(result.wasNull()).isFalse();
                assertThat(result.getString(3)).isEmpty();
            }
            try (var result = sql.executeQuery(read + "3, 2, 0, 0)")) {
                assertThat(result.next()).isTrue();
                assertThat(result.getBoolean(1)).isTrue();
                assertThat(result.getObject(2)).isNull();
                assertThat(result.getString(3)).isNull();
            }
        }
        for (var invalid : List.of("1, 0, 2, 2)", "4, 3, 0, 65537)", "4, 4, 0, 1)")) {
            assertThat(processes.executeSql(read + invalid, FLIGHT).exitCode()).isNotZero();
        }
        try (var check = db.getConnection(); var sql = check.createStatement(); var result = sql.executeQuery("""
                SELECT count(*), count(released_at) FROM managed_source_retained_snapshot_pins
                WHERE owner_namespace LIKE 'blob-read:%' AND owner_attempt='window'
                """)) {
            assertThat(result.next()).isTrue();
            assertThat(result.getLong(1)).isEqualTo(8);
            assertThat(result.getLong(2)).isEqualTo(8);
        }
    }

    @Test
    void nestedStructAndListProjectionsRemainPinnedAcrossOrdinaryAppends() throws Exception {
        try (var objects = MinioContainer.create().withExposedPorts(9000)
                .withEnv("MINIO_ROOT_USER", "minioadmin").withEnv("MINIO_ROOT_PASSWORD", "minioadmin")
                .withCommand("server", "/data");
             var processes = IndependentLocalProcesses.indexed(NativeFunctionConfig.DEFAULT)) {
            var endpoint = versionedBucket(objects);
            try {
                processes.allowCatalog(CATALOG, "default");
                processes.enableOrdinaryWriteReceipts();
                processes.startCoordinatorAndFirstWorker();
                processes.startSecondWorker();
                processes.enrollOrdinaryWorkers();
                createLanceCatalog(processes, endpoint);
                processes.command("CREATE TABLE " + SOURCE
                        + " (id BIGINT, payload STRUCT(city VARCHAR, score INT), nums ARRAY(INT))", FLIGHT);
                String insert = "INSERT INTO " + SOURCE + " VALUES ";
                // The sibling must exceed the SDK footer read-ahead even after compression.
                byte[] content = new byte[24 * 1024];
                new java.util.Random(184).nextBytes(content);
                String sibling = java.util.Base64.getEncoder().encodeToString(content);
                processes.command(insert + "(1, ROW(city => 'Tokyo', score => 4), ARRAY[11, 12]),"
                        + "(2, ROW(city => '" + sibling + "', score => 1), ARRAY[21, 22])", FLIGHT);
                var db = processes.metadataDataSource();
                long first = acceptedVersion(db);
                assertThat(first).isPositive();
                processes.command(insert + "(3, ROW(city => 'Paris', score => 7),"
                        + " ARRAY[31, CAST(NULL AS INT)])", FLIGHT);
                assertThat(acceptedVersion(db)).isEqualTo(first + 1);
                try (var connection = processes.openJdbc(); var sql = connection.createStatement()) {
                    String projection = "SELECT r.nums[2], r.payload.city, r.id, r.nums[1] FROM " + SOURCE;
                    String filter = " AS r WHERE r.payload.score >= 4 ORDER BY r.id";
                    for (String suffix : List.of(" FOR VERSION AS OF " + first, "")) {
                        verifyStructReadBytes(processes, sql, suffix, sibling);
                        String computed = "SELECT g.item.adjusted_id FROM (SELECT r.id, CASE "
                                + "WHEN r.payload.score >= 4 THEN "
                                + "ROW(adjusted_id => r.id + 100, city => r.payload.city) "
                                + "ELSE ROW(adjusted_id => r.id + 200, city => r.payload.city) END AS item FROM "
                                + SOURCE + suffix + " AS r) g ORDER BY g.id";
                        try (var result = sql.executeQuery(computed)) {
                            var adjusted = new ArrayList<Long>();
                            while (result.next()) adjusted.add(result.getLong(1));
                            assertThat(adjusted).isEqualTo(suffix.isEmpty()
                                    ? List.of(101L, 202L, 103L) : List.of(101L, 202L));
                        }
                        try (var result = sql.executeQuery(projection + suffix + filter)) {
                            assertThat(result.next()).isTrue();
                            assertThat(result.getInt(1)).isEqualTo(12);
                            assertThat(result.getString(2)).isEqualTo("Tokyo");
                            assertThat(result.getLong(3)).isOne();
                            assertThat(result.getInt(4)).isEqualTo(11);
                            if (suffix.isEmpty()) {
                                assertThat(result.next()).isTrue();
                                assertThat(result.getObject(1)).isNull();
                                assertThat(result.getString(2)).isEqualTo("Paris");
                                assertThat(result.getLong(3)).isEqualTo(3);
                                assertThat(result.getInt(4)).isEqualTo(31);
                            }
                            assertThat(result.next()).isFalse();
                        }
                    }
                }
                assertThat(processes.reports().forwardingFailures()).isEmpty();
                processes.stopWorkers();
            } catch (Exception | Error failure) {
                failure.addSuppressed(new IllegalStateException("Lance nested projection diagnostics retained at "
                        + processes.retainDiagnostics()));
                throw failure;
            }
        }
    }

    private static void verifyStructReadBytes(IndependentLocalProcesses processes, java.sql.Statement statement,
            String version, String sibling) throws Exception {
        var sql = statement.unwrap(org.pangrova.client.jdbc.PangrovaStatement.class);
        String select = "SELECT r.payload.score AS a, r.id, ";
        String from = " AS b FROM " + SOURCE + version + " AS r";
        var expected = new ArrayList<>(List.of(List.of(1L, 4L), List.of(2L, 1L)));
        if (version.isEmpty()) expected.add(List.of(3L, 7L));
        try (var result = sql.executeQuery(select + "r.payload.score" + from)) {
            var rows = new ArrayList<List<Long>>();
            while (result.next()) {
                assertThat(result.getLong(3)).isEqualTo(result.getLong(1));
                rows.add(List.of(result.getLong(2), result.getLong(1)));
            }
            assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
        }
        String narrow = sql.lastAcceptedSubmission().orElseThrow().queryId();
        long selected = structReadBytes(processes, narrow, expected.size());
        try (var result = sql.executeQuery(select + "r.payload.city" + from)) {
            var rows = new ArrayList<List<Long>>();
            while (result.next()) {
                long id = result.getLong(2);
                assertThat(result.getString(3)).isEqualTo(Map.of(1L, "Tokyo", 2L, sibling, 3L, "Paris").get(id));
                rows.add(List.of(id, result.getLong(1)));
            }
            assertThat(rows).containsExactlyInAnyOrderElementsOf(expected);
        }
        String wide = sql.lastAcceptedSubmission().orElseThrow().queryId();
        long complete = structReadBytes(processes, wide, expected.size());
        org.slf4j.LoggerFactory.getLogger(IndependentLancePartitionDatasetE2ETest.class)
                .info("Lance STRUCT narrowQuery={} narrowBytes={} wideQuery={} wideBytes={}",
                        narrow, selected, wide, complete);
        assertThat(selected).isPositive().isLessThan(complete - 8192);
    }

    private static long structReadBytes(IndependentLocalProcesses processes, String query, int rows) {
        var reports = new java.util.HashMap<org.pangrova.protocol.v2.TaskAttemptId,
                org.pangrova.protocol.v2.TaskReport>();
        await("released STRUCT scan receipts for " + query).atMost(Duration.ofSeconds(35)).until(() -> {
            if (!Boolean.TRUE.equals(processes.status(query).drained())) return false;
            for (var delivery : processes.reports().deliveries()) {
                var wire = delivery.report();
                if (!query.equals(wire.queryId()) || wire.terminalEvidence() == null
                        || delivery.response().get() == null || delivery.response().get().statusCode() != 200) continue;
                var report = wire.terminalEvidence().report();
                if (report.getState() == org.pangrova.protocol.v2.TaskState.TASK_STATE_FINISHED
                        && report.getExecutionDrainState() == org.pangrova.protocol.v2.ExecutionDrainState
                                .EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED) {
                    assertThat(report.getAttempt().getQueryOrJobId()).isEqualTo(query);
                    reports.put(report.getAttempt(), report);
                }
            }
            return reports.values().stream().flatMap(report -> report.getNativeTaskStats().getOperatorStatsList().stream())
                    .filter(stat -> stat.getOperatorType().equals("TableScan"))
                    .mapToLong(stat -> stat.getOutputRows()).sum() == rows;
        });
        long returned = 0;
        for (var report : reports.values()) {
            long charged = report.getUsage().getObjectStoreReadBytes();
            if (charged == 0 && !report.hasNativeObjectReads()) continue;
            assertThat(report.hasNativeObjectReads()).isTrue();
            var reads = report.getNativeObjectReads();
            assertThat(reads.getFailedCalls()).isZero();
            assertThat(reads.getRequestedBytes()).isEqualTo(charged);
            assertThat(reads.getReturnedBytes()).isEqualTo(charged);
            if (charged > 0) assertThat(reads.getPayloadCalls()).isPositive();
            returned = Math.addExact(returned, reads.getReturnedBytes());
        }
        return returned;
    }

    private static void requireKeys(IndependentLocalProcesses processes, String version, Long... expected)
            throws Exception {
        try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                var result = sql.executeQuery("SELECT id FROM " + SOURCE + version)) {
            var keys = new ArrayList<Long>();
            while (result.next()) keys.add(result.getLong(1));
            assertThat(keys).containsExactlyInAnyOrder(expected);
        }
    }

    static URI versionedBucket(org.testcontainers.containers.GenericContainer<?> objects) {
        objects.start();
        var endpoint = URI.create("http://" + objects.getHost() + ":" + objects.getMappedPort(9000));
        try (var s3 = client(endpoint)) {
            s3.createBucket(r -> r.bucket("fixture-bucket"));
            s3.putBucketVersioning(r -> r.bucket("fixture-bucket").versioningConfiguration(v ->
                    v.status(BucketVersioningStatus.ENABLED)));
        }
        return endpoint;
    }

    private static S3Client client(URI endpoint) {
        var credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("minioadmin", "minioadmin"));
        return S3Client.builder().endpointOverride(endpoint).forcePathStyle(true)
                .region(Region.US_EAST_1).credentialsProvider(credentials).build();
    }

    static void createLanceCatalog(IndependentLocalProcesses processes, URI endpoint) throws Exception {
        createLanceCatalog(processes, endpoint, CATALOG, "warehouse");
    }

    static void createLanceCatalog(IndependentLocalProcesses processes, URI endpoint, String catalog,
            String prefix) throws Exception {
        processes.createSourceCatalog();
        processes.command("CREATE CATALOG " + catalog + " WITH ('connector'='lance',"
                + "'warehouse'='s3://fixture-bucket/" + prefix + "',"
                + "'native.storage.s3.endpoint'='" + endpoint + "','native.storage.s3.region'='us-east-1',"
                + "'native.storage.s3.path-style-access'='true','native.storage.s3.tls-enabled'='false',"
                + "'native.storage.s3.access-key'='minioadmin','native.storage.s3.secret-key'='minioadmin')",
                FLIGHT);
        processes.command("CREATE SCHEMA IF NOT EXISTS " + catalog + ".default", FLIGHT);
    }

    private static void createLanceTable(IndependentLocalProcesses processes, URI endpoint) throws Exception {
        createLanceCatalog(processes, endpoint);
        processes.command("CREATE TABLE " + SOURCE + " (id BIGINT, score BIGINT, payload BIGINT)", FLIGHT);
    }

    private static long acceptedVersion(DataSource db) throws Exception {
        try (var c = db.getConnection(); var query = c.prepareStatement("""
                SELECT visible_version FROM managed_source_heads
                WHERE catalog_name=? AND schema_name='default' AND table_name='records'
                """)) {
            query.setString(1, CATALOG);
            try (var rows = query.executeQuery()) {
                assertThat(rows.next()).isTrue();
                long snapshot = rows.getLong(1);
                assertThat(rows.next()).isFalse();
                return snapshot;
            }
        }
    }

    private static void publish(IndependentLocalProcesses processes, long snapshot) throws Exception {
        String definition = JsonMapperFactory.shared().writeValueAsString(Map.of(
                "source_snapshots", Map.of(SOURCE, Long.toString(snapshot)),
                "source_query", "SELECT payload, id, score FROM " + SOURCE + " WHERE score >= 0",
                "schema", Map.of("payload", "BIGINT", "id", "BIGINT", "score", "BIGINT"),
                "lineage", List.of(SOURCE),
                "retention_until_epoch_ms", Instant.now().plus(Duration.ofMinutes(15)).toEpochMilli(),
                "read_strategy", "SNAPSHOT"));
        processes.query("CREATE TRAINING DATASET " + DATASET + " VERSION 1 AS '"
                + definition.replace("'", "''") + "'", FLIGHT);
        processes.query("ALTER TRAINING DATASET " + DATASET + " PUBLISH VERSION 1", FLIGHT);
    }

    private static void closeUnconsumed(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            String manifest, DatasetPhysicalSplitPlan.Checkpoint checkpoint) throws Exception {
        var request = JsonMapperFactory.shared().createObjectNode().put("manifestSha256", manifest)
                .put("checkpointToken", checkpoint.token()).put("maxRows", 2);
        var receipt = api.json("POST", PAGE, request);
        String readId = receipt.path("read").path("readId").asText();
        assertThat(readId).isNotBlank();
        assertThat(api.request("DELETE", "/v1/training-datasets/reads/" + readId, null).statusCode()).isEqualTo(204);
        await("unconsumed Native partition endpoint closes and drains").atMost(Duration.ofSeconds(60))
                .untilAsserted(() -> assertThat(IndependentPaimonDatasetSnapshotE2ETest.readState(
                        processes.metadataDataSource(), ProcessSecurityAuthority.TENANT, readId)).isEqualTo("DRAINED"));
    }

    private static List<String> verifyScalarClients(IndependentLocalProcesses processes, long probeId,
            long expected) throws Exception {
        return verifyScalarClients(processes, "SELECT score FROM " + SOURCE + " WHERE id = ?", probeId, expected);
    }

    private static List<String> verifyScalarClients(IndependentLocalProcesses processes, String sql, long probeId,
            long expected) throws Exception {
        List<Object> bindings = List.of(probeId);
        var ids = new ArrayList<String>();
        long deadline = System.currentTimeMillis() + Duration.ofMinutes(1).toMillis();
        try (var http = processes.coordinatorClientBuilder().build()) {
            var read = http.beginQuery(sql, bindings, Map.of());
            ids.add(read.submission().queryId());
            try (var rows = http.openResult(ProcessQueryResults.awaitResult(read, deadline), deadline)) {
                assertThat(rows.next()).isTrue();
                assertThat(rows.value(0)).isEqualTo(expected);
                assertThat(rows.next()).isFalse();
            }
        }
        var cli = processes.requireSuccessfulExecution(
                processes.executeSql(sql, FLIGHT, Duration.ofMinutes(1), Map.of(), bindings),
                org.pangrova.common.enums.ResultDisposition.STREAM, FLIGHT);
        ids.add(cli.queryId());
        assertThat(IndependentLocalProcesses.outputRows(cli.output())).containsExactly(List.of(Long.toString(expected)));
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) {
            ids.add(processes.verifyInstalledSqlBinding(Path.of(python), sql, bindings, expected));
        }
        return ids;
    }

    private static List<String> verifySearchClients(IndependentLocalProcesses processes, String search,
            int dimensions, float expected) throws Exception {
        var sql = dimensions > 0 ? search.replace("ARRAY[2,", "ARRAY[?,") : search.replace("'rarebird'", "?");
        List<Object> parameters = List.of(dimensions > 0 ? 2 : "rarebird");
        var ids = new ArrayList<String>();
        long deadline = System.currentTimeMillis() + Duration.ofMinutes(1).toMillis();
        try (var http = processes.coordinatorClientBuilder().build()) {
            var read = http.beginQuery(sql, parameters, Map.of());
            ids.add(read.submission().queryId());
            try (var cursor = http.openResult(ProcessQueryResults.awaitResult(read, deadline), deadline)) {
                assertThat(cursor.next()).isTrue();
                assertThat(cursor.value(0)).isEqualTo(2L);
                if (dimensions == 0) assertThat(cursor.value(1)).isEqualTo("rarebird");
                assertThat(((Number) cursor.value(2)).floatValue()).isCloseTo(expected,
                        org.assertj.core.data.Offset.offset(0.00001f));
                assertThat(cursor.next()).isFalse();
            }
        }
        var cli = processes.requireSuccessfulExecution(
                processes.executeSql(sql, FLIGHT, Duration.ofMinutes(1), Map.of(), parameters),
                org.pangrova.common.enums.ResultDisposition.STREAM, FLIGHT);
        ids.add(cli.queryId());
        var output = IndependentLocalProcesses.outputRows(cli.output());
        assertThat(output).hasSize(1);
        var row = output.get(0);
        assertThat(row).hasSize(3);
        assertThat(row.get(0)).isEqualTo("2");
        if (dimensions == 0) assertThat(row.get(1)).isEqualTo("rarebird");
        assertThat(Float.parseFloat(row.get(2))).isCloseTo(expected, org.assertj.core.data.Offset.offset(0.00001f));
        String python = System.getProperty("pangrova.e2e.dataset.python");
        if (python != null) {
            ids.add(processes.verifyInstalledRankedQuery(java.nio.file.Path.of(python), sql, dimensions, expected));
        }
        return ids;
    }

    private static void verifySelectedIndex(ProcessWorkerHttpRelay reader, ProcessWorkerHttpRelay peer,
            DataSource db, long version, String field, List<String> clients) throws Exception {
        verifySelectedIndex(reader, peer, db, version, field, clients, Optional.empty(), 2L);
    }

    private static void verifySelectedIndex(ProcessWorkerHttpRelay reader, ProcessWorkerHttpRelay peer,
            DataSource db, long version, String field, List<String> clients, Optional<AcceptedBtreeRemap> remappedSegment, long probeId)
            throws Exception {
        var selected = new ArrayList<String>();
        var transfers = new ArrayList<>(reader.transfers());
        transfers.addAll(peer.transfers());
        for (var transfer : transfers) {
            if (!transfer.isTaskSubmission()) continue;
            var task = transfer.submittedTask().taskRequest();
            for (var split : task.getSplitsList()) {
                if (!split.getSourceId().equals(SOURCE)) continue;
                assertThat(transfer.response().get().statusCode()).isEqualTo(200);
                var plan = SubstraitPlanCodec.parse(task.getSubstraitPlan().toByteArray());
                assertThat(reader.transfers()).contains(transfer);
                if (field.equals("id")) {
                    assertThat(org.pangrova.protocol.catalog.NativeScalarIndexReadCodec
                            .inspectOriginalPredicate(plan, SOURCE)).as("Original predicate %s", plan).isPresent();
                    assertThat(split.getFileDetail().hasLanceScalarIndex()).as("Selected task %s", plan).isTrue();
                    var index = split.getFileDetail().getLanceScalarIndex();
                    assertThat(index.getFieldName()).isEqualTo("id");
                    assertThat(index.getEqualsI64()).isEqualTo(probeId);
                    assertThat(index.getAcceptedSnapshot().getVersion()).isEqualTo(version);
                    remappedSegment.ifPresent(expected -> {
                        var bytes = ByteBuffer.wrap(index.getSegmentUuid().toByteArray());
                        assertThat(bytes.remaining()).isEqualTo(2 * Long.BYTES);
                        assertThat(new UUID(bytes.getLong(), bytes.getLong())).isEqualTo(expected.segment());
                        requireRemappedTaskMembers(index, expected);
                    });
                    org.pangrova.protocol.catalog.NativeScalarIndexReadCodec.requireOriginalPredicate(plan, SOURCE, index);
                } else {
                    assertThat(split.getFileDetail().hasLanceOfficialIndex()).as("Ranked task %s", plan).isTrue();
                    var index = split.getFileDetail().getLanceOfficialIndex();
                    assertThat(index.getFieldName()).isEqualTo(field);
                    assertThat(index.getAcceptedSnapshot().getVersion()).isEqualTo(version);
                    var intent = org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec.inspect(plan);
                    assertThat(intent).isEqualTo(
                            org.pangrova.protocol.catalog.NativeOfficialIndexReadCodec.intent(SOURCE, index));
                }
                selected.add(task.getAttempt().getQueryOrJobId());
            }
        }
        assertThat(selected).hasSize(1 + clients.size()).doesNotHaveDuplicates().containsAll(clients);
        for (var queryId : selected) verifyIndexRelease(db, version, queryId);
    }

    private static void requireRemappedTaskMembers(
            org.pangrova.protocol.v2.LanceScalarIndexReadSelection index, AcceptedBtreeRemap remap) {
        var reference = index.getAcceptedSnapshot();
        var receipts = org.pangrova.protocol.catalog.NativeScalarIndexReadCodec
                .requireSelection(index, reference.getCatalog());
        String root = reference.getDatasetUri();
        String prefix = root + "/_indices/" + remap.segment() + "/";
        var members = receipts.objects().stream()
                .filter(receipt -> receipt.uri().startsWith(root + "/_indices/"))
                .sorted(java.util.Comparator.comparing(org.pangrova.protocol.catalog.CatalogObjectMembership
                        .ExactReceipt::uri))
                .toList();
        assertThat(members).isNotEmpty().allSatisfy(member -> assertThat(member.uri()).startsWith(prefix));
        var required = members.stream().map(member ->
                new org.pangrova.protocol.catalog.CatalogObjectMembership.Required(
                        member.uri(), member.revision().sizeBytes())).toList();
        var scope = new org.pangrova.protocol.catalog.CatalogObjectMembership.Scope(
                java.util.HexFormat.of().formatHex(reference.getExactRevisionScopeSha256().toByteArray()), root);
        var actual = org.pangrova.protocol.catalog.CatalogObjectMembership
                .verifyExact(scope, required.iterator(), members.iterator()).digest(scope);
        assertThat(actual).as("exact successor index URI, provider revision, length and content digest")
                .isEqualTo(remap.membersSha256());
    }

    private static void verifyIndexRelease(DataSource db, long version, String queryId) {
        await("selected query releases its exact publication after draining").atMost(Duration.ofSeconds(30))
                .untilAsserted(() -> {
                    try (var connection = db.getConnection(); var query = connection.prepareStatement("""
                            SELECT h.released_at FROM managed_source_retained_snapshot_pins h
                            JOIN managed_source_publications p USING(fingerprint)
                            WHERE h.owner_namespace=? AND h.owner_generation=0 AND h.owner_attempt=p.fingerprint
                              AND p.published_version=? AND p.catalog_name=? AND p.state='ACCEPTED'
                            """)) {
                        query.setString(1, "index-read:" + queryId);
                        query.setLong(2, version);
                        query.setString(3, CATALOG);
                        try (var row = query.executeQuery()) {
                            assertThat(row.next()).isTrue();
                            assertThat(row.getTimestamp(1)).isNotNull();
                            assertThat(row.next()).isFalse();
                        }
                    }
                });
    }

    /** Read the actual ordinary task admitted over the passive test relay; never invent SDK requirements. */
    private static DataSplit observedPartition(List<ProcessWorkerHttpRelay> relays, String readId,
            List<String> projection) throws Exception {
        var splits = new ArrayList<DataSplit>();
        for (var relay : relays) {
            for (var transfer : relay.transfers()) {
                if (!transfer.isTaskSubmission()) continue;
                var task = transfer.submittedTask().taskRequest();
                if (!task.getAttempt().getQueryOrJobId().equals(readId)) continue;
                var response = transfer.response().get();
                assertThat(response).isNotNull();
                assertThat(response.statusCode()).isEqualTo(200);
                var plan = SubstraitPlanCodec.parse(task.getSubstraitPlan().toByteArray());
                var fields = NativeDatasetReadPlanCodec.physicalProjection(plan);
                assertThat(task.getSplitsList()).singleElement().satisfies(split -> {
                    assertThat(split.getSourceId()).isEqualTo(SOURCE);
                    var physicalFields = fields.requireSplit(split);
                    assertThat(physicalFields).containsExactlyInAnyOrderElementsOf(projection);
                    assertThat(split.getFileDetail().getScanPartition().getExactReadReceipts()
                            .getPhysicalProjectionList()).containsExactlyElementsOf(physicalFields);
                    splits.add(split);
                });
            }
        }
        assertThat(splits).hasSize(1);
        return splits.get(0);
    }

    private static void assertSamePartition(DataSplit full, DataSplit selected) {
        assertThat(selected.getDataObjectId()).isEqualTo(full.getDataObjectId());
        assertThat(selected.getSourceSnapshot()).isEqualTo(full.getSourceSnapshot());
        var original = full.getFileDetail().getScanPartition();
        var narrowed = selected.getFileDetail().getScanPartition();
        assertThat(narrowed.getAcceptedSnapshot()).isEqualTo(original.getAcceptedSnapshot());
        assertThat(narrowed.getPhysicalRows()).isEqualTo(original.getPhysicalRows());
        assertThat(narrowed.getPartitionId()).isEqualTo(original.getPartitionId());
        var fullReceipts = NativeDatasetReadReceiptCodec.decodeOriginalSelection(original);
        var selectedReceipts = NativeDatasetReadReceiptCodec.decodeOriginalSelection(narrowed);
        assertThat(selectedReceipts.manifest()).isEqualTo(fullReceipts.manifest());
    }

    private static void drainRemaining(IndependentLocalProcesses processes, IndependentDatasetSnapshotE2ETest.Api api,
            String manifest, DatasetPhysicalSplitPlan.Checkpoint cursor, List<Long> rows) throws Exception {
        // A full last page is not completion; use member EOF then the manifest successor.
        for (int step = 0; step < 32; step++) {
            if (!cursor.exhausted()) {
                var page = IndependentPhysicalDatasetE2ETest.readAndObservePage(
                        processes, api, PAGE, manifest, cursor, 2, SELECTED_COLUMNS, true);
                cursor = page.checkpoint();
                rows.addAll(page.ids());
            }
            if (!cursor.exhausted()) continue;
            var next = api.json("POST", MEMBER, JsonMapperFactory.shared().createObjectNode()
                    .put("manifestSha256", manifest).put("checkpointToken", cursor.token()));
            assertThat(next.path("planSha256").asText()).isEqualTo(cursor.planSha256());
            if (next.path("complete").asBoolean()) {
                assertThat(next.path("checkpointToken").isNull()).isTrue();
                return;
            }
            var nextCursor = DatasetPhysicalSplitPlan.Checkpoint.fromToken(next.path("checkpointToken").asText());
            assertThat(nextCursor.memberId()).isNotEqualTo(cursor.memberId());
            assertThat(nextCursor.confirmedPosition()).isEqualTo(-1);
            cursor = nextCursor;
        }
        throw new AssertionError("Retained partition iteration did not reach EOF");
    }
}
