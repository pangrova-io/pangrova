package org.pangrova.metastore.client;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.metastore.api.ImmutableRootRef.ObjectRef;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.meta.v1.TaskWindowMutationRequest;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.MetaSqlSessionSettings;
import org.pangrova.connector.iceberg.LiveQualityTable;
import org.pangrova.filesystem.s3.object.VersionedTestBucket;
import org.pangrova.server.coordinator.bootstrap.LiveStreamAppend;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.JournalStorage;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.Routes;
import org.pangrova.server.coordinator.bootstrap.LiveMetaQueryHost.QualityWrite;
import org.pangrova.server.coordinator.bootstrap.LiveQueryJournalReadback;
import org.pangrova.server.worker.bootstrap.LiveWorkerMembership;
import org.pangrova.testing.testkit.ContainerTestBase;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Join the independently compiled test fixtures without a client-to-server module dependency. */
public final class LiveQueryHostQualification extends ContainerTestBase {
    private LiveQueryHostQualification() {}

    private record Journals(LiveQueryJournalReadback.Journal show,
            Optional<LiveQueryJournalReadback.Journal> alteration) {}

    public static void main(String[] args) throws Exception {
        run(args, java.util.Map.of());
    }

    static void run(String[] args, java.util.Map<String, String> workerOptions) throws Exception {
        boolean recovery = args.length == 2 && args[1].equals("--query-recovery");
        boolean sessions = args.length == 2 && args[1].equals("--sql-sessions");
        boolean peers = recovery || sessions || args.length == 2 && args[1].equals("--peer-routing");
        var calls = peers ? LivePeerCalls.install() : null;
        boolean unresolved = args.length == 2 && args[1].equals("--native-worker-unresolved");
        boolean loss = unresolved || args.length == 2 && args[1].equals("--native-worker-lost-replies");
        var fault = loss ? LostTaskWindowReplies.install(unresolved) : null;
        boolean scheduled = args.length == 2 && args[1].equals("--scheduled-quality");
        var write = switch (args.length == 2 ? args[1] : "") {
            case "--quality-write-warning" -> QualityWrite.WARNING;
            case "--quality-write-error" -> QualityWrite.ERROR;
            default -> QualityWrite.NONE;
        };
        if (write.enabled()) LostWriteReplies.install();
        boolean qualityWorker = write.enabled() || scheduled || args.length == 2 && args[1].equals("--quality-worker");
        boolean refresh = args.length == 2 && args[1].equals("--materialization-refresh");
        assertEquals(refresh, LiveMetaQueryHost.MATERIALIZATION_REFRESH);
        boolean remote = refresh || LiveMetaQueryHost.GENERATED_CREATE || LiveMetaQueryHost.EMBEDDING || loss || qualityWorker || args.length == 2 && args[1].equals("--native-worker");
        boolean alter = args.length == 2 && args[1].equals("--catalog-alter");
        boolean lance = args.length == 2 && args[1].equals("--lance-quality");
        assertEquals(lance, LiveMetaQueryHost.LANCE_QUALITY);
        boolean evolve = args.length == 2 && args[1].equals("--paimon-evolve");
        assertEquals(evolve, LiveMetaQueryHost.PAIMON_EVOLVE);
        boolean paimon = evolve || args.length == 2 && args[1].equals("--paimon-create");
        assertEquals(paimon, LiveMetaQueryHost.PAIMON_CREATE);
        boolean iceberg = args.length == 2 && (args[1].equals("--iceberg-create") || args[1].equals("--generated-create") || args[1].equals("--generated-append"));
        assertEquals(iceberg, LiveMetaQueryHost.ICEBERG_CREATE);
        boolean materialization = refresh || args.length == 2 && args[1].equals("--materialization");
        assertEquals(materialization, LiveMetaQueryHost.MATERIALIZATION || refresh);
        boolean index = args.length == 2 && args[1].equals("--index");
        assertEquals(index, LiveMetaQueryHost.INDEX);
        boolean quality = qualityWorker || materialization || index || lance || args.length == 2 && args[1].equals("--quality");
        boolean append = args.length == 2 && args[1].equals("--stream-append");
        assertEquals(append, LiveStreamAppend.ENABLED);
        boolean stream = append || args.length == 2 && args[1].equals("--stream");
        boolean semantic = stream || args.length == 2 && args[1].equals("--semantic");
        if (!peers && !remote && !alter && !semantic && !quality && !paimon && !iceberg && args.length != 1) throw new IllegalArgumentException("Unexpected qualification mode");
        LiveMetaQueryHost.verifyDedicatedStoreSelection();
        ensureDockerAvailable();
        try (var bucket = VersionedTestBucket.start("query-journal");
             var frames = materialization || semantic || remote ? VersionedTestBucket.start("source-frame") : null;
             var checkpoint = stream ? new org.pangrova.server.coordinator.bootstrap.LiveStreamCheckpoint(frames.location()) : null;
             var warehouse = (quality || iceberg || append) && !lance ? VersionedTestBucket.start(
                     org.pangrova.protocol.source.ExactSourceReadContract.ICEBERG_REVISION_PROFILE,
                     iceberg ? "private/warehouse" : "private/warehouse/sales/orders",
                     System.getenv("PANGROVA_QUALITY_ACCESS"), System.getenv("PANGROVA_QUALITY_SECRET")) : null;
             var nativeWarehouse = paimon ? VersionedTestBucket.start(
                     org.pangrova.protocol.source.ExactSourceReadContract.PAIMON_REVISION_PROFILE,
                     "private/warehouse", System.getenv("PANGROVA_QUALITY_ACCESS"),
                     System.getenv("PANGROVA_QUALITY_SECRET")) : null;
             var catalog = alter || semantic || quality || paimon || iceberg ? VersionedTestBucket.start("catalog-config") : null) {
            var location = bucket.location();
            var storage = new JournalStorage(location, bucket::versions, bucket::readExact);
            var routes = new Routes(location, bucket::newProvider, VersionedTestBucket::unusedProvider,
                    Optional.ofNullable(frames).map(VersionedTestBucket::location),
                    Optional.ofNullable(catalog).map(VersionedTestBucket::location), quality, write);
            if (recovery) {
                var scenario = new LiveQueryHostScenario<Void>(LiveMetaQueryHost.FRAMES.revisionScopeSha256(),
                        LiveMetaQueryHost.CATALOG.revisionScopeSha256(), location.revisionScopeSha256(),
                        location.baseKey(), false, false, false, Optional.empty(),
                        new LiveQueryHostScenario.Recovery<>((owner, observer, successor) -> {
                            var query = LiveHistoryProcess.crash(configuration(owner, routes));
                            org.pangrova.server.coordinator.bootstrap.CoordinatorStatementCrashRecoveryTest.verify(
                                    configuration(observer, routes), configuration(successor, routes), query);
                        }));
                RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
                return;
            }
            if (peers) {
                var scenario = new LiveQueryHostScenario<Void>(LiveMetaQueryHost.FRAMES.revisionScopeSha256(),
                        LiveMetaQueryHost.CATALOG.revisionScopeSha256(), location.revisionScopeSha256(),
                        location.baseKey(), false, false, false, Optional.empty(),
                        new LiveQueryHostScenario.Peers<>((owner, ingress, registry) -> {
                            var writer = configuration(owner, routes);
                            var router = configuration(ingress, routes);
                            if (sessions) {
                                org.pangrova.server.coordinator.bootstrap.LiveSqlSessionHosts.verify(
                                        writer, router, calls, (a, b) -> LivePeerCalls.verifyEndpoints(
                                                owner, ingress, registry, a, b));
                            } else {
                                org.pangrova.server.coordinator.bootstrap.LiveQueryPeers.verify(
                                        writer, router, calls, (a, b) -> LivePeerCalls.verifyEndpoints(
                                                owner, ingress, registry, a, b));
                            }
                        }));
                RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
                return;
            }
            var qualityTable = Optional.ofNullable(warehouse).map(LiveQualityTable::new);
            var schedule = quality && !lance && !index && !materialization ? Optional.of(new LiveCatalogSeed.Schedule(bucket, scheduled ? Optional.empty() : Optional.ofNullable(frames))) : Optional.<LiveCatalogSeed.Schedule>empty();
            var streamCase = Optional.ofNullable(checkpoint).map(LiveCatalogSeed.StreamCase::new);
            Optional<LiveQueryHostScenario.CatalogSeed> seed =
                    Optional.ofNullable(catalog).map(seedBucket -> lance
                            ? new LiveLanceCatalogSeed(seedBucket) : new LiveCatalogSeed(
                            seedBucket, alter, qualityTable, schedule, quality && !remote && !index && !materialization,
                            args.length == 2 && args[1].equals("--quality-worker"), write,
                            Optional.ofNullable(nativeWarehouse), streamCase));
            if (checkpoint != null) checkpoint.start();
            if (append) {
                var options = new java.util.HashMap<>(workerOptions);
                options.put("worker.cdc.kafka.bootstrap-servers", checkpoint.endpoint());
                workerOptions = options;
            }
            var worker = new LiveWorkerMembership();
            var process = remote || append ? new LiveWorkerProcess(append || refresh || qualityWorker || LiveMetaQueryHost.GENERATED_APPEND, workerOptions) : null;
            var scenario = new LiveQueryHostScenario<Journals>(
                    lance ? "0b".repeat(32) : routes.frames().orElse(LiveMetaQueryHost.FRAMES).revisionScopeSha256(),
                    routes.catalog().orElse(LiveMetaQueryHost.CATALOG).revisionScopeSha256(),
                    location.revisionScopeSha256(), location.baseKey(), semantic || materialization, remote || append, qualityWorker, seed,
                    new LiveQueryHostScenario.Query<>(
                            remote || append ? process::start : fixture -> worker.register(fixture.directory(), fixture.root(),
                                    fixture.registry(), fixture.worker(), fixture.leafSha256(),
                                    fixture.fixtureInventory(), fixture.enroll()),
                            deployment -> start(deployment, routes, storage, bucket, worker, process,
                                    unresolved, schedule, scheduled, streamCase)));
            if (unresolved) {
                var refusal = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                        () -> RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario)));
                assertEquals("Queries still own execution or publication resources", refusal.getMessage());
                assertEquals(0, refusal.getSuppressed().length);
            } else {
                RustMetaServerWorkerRegistryWatchInteropTest.qualify(Path.of(args[0]), Optional.of(scenario));
            }
            if (append) {
                qualityTable.orElseThrow().verifyCdc(Files.readString(Path.of(args[0]).resolve("cdc-metadata")));
                return;
            }
            if (write.enabled()) {
                LiveWriteEvidence.verify(Path.of(args[0]), frames, qualityTable.orElseThrow(), write);
                System.out.println("PASS " + write + " exact write originals and authenticated restart");
                return;
            }
            if (LiveMetaQueryHost.GENERATED_APPEND) {
                qualityTable.orElseThrow().reopenGeneratedAppend();
                System.out.println("PASS original generated head, one exact row and one deferred cell");
            } else if (iceberg) {
                var versions = warehouse.versions();
                assertEquals(1, versions.size(), "One original Iceberg metadata JSON after duplicate, replay and restart");
                org.junit.jupiter.api.Assertions.assertTrue(versions.get(0).objectKey().startsWith("private/warehouse/sales/orders-"));
                org.junit.jupiter.api.Assertions.assertTrue(versions.get(0).objectKey().endsWith(".metadata.json"));
                System.out.println("PASS Iceberg CREATE retained the original version through independent restart");
            }
            if (paimon) {
                assertEquals(java.util.List.of(), nativeWarehouse.versions(),
                        "Declaring a schema must not create an independent SDK table or snapshot");
                System.out.println("PASS Paimon schema registration and independent restart without warehouse effects");
            }
            if (lance) {
                var saved = Files.readString(Path.of(args[0]).resolve("quality-owner-binding"));
                assertEquals(LiveLanceCatalogSeed.TABLE_ID, saved.split("/")[0]);
                System.out.println("PASS SQL quality identity matches imported Lance native ID and generation");
            } else if (refresh) {
                var directory = Path.of(args[0]);
                var id = Files.readString(directory.resolve("refresh-query"));
                var metadata = qualityTable.orElseThrow().verifyRefresh(id);
                var versions = frames.versions();
                var definitions = versions.stream().filter(it -> it.objectKey()
                        .startsWith(frames.location().baseKey() + "/materializations/definitions/")).toList();
                assertEquals(1, definitions.size());
                var definition = org.pangrova.common.json.JsonMapperFactory.shared().readTree(
                        frames.readExact(definitions.get(0), Duration.ofSeconds(5)));
                assertEquals("order_refresh", definition.at("/identity/name/table").asText());
                assertEquals(metadata.uuid(), definition.at("/identity/sources/0/tableUuid").asText());
                assertEquals("lake-owner", definition.at("/identity/principal").asText());
                assertEquals("false", definition.at("/identity/dynamic").asText());
                var prefix = frames.location().baseKey() + "/task-window/" + Sha256Digests.sha256Hex("tenant-a")
                        + "/" + Sha256Digests.sha256Hex(id) + "/";
                var window = versions.stream().filter(it -> it.objectKey().startsWith(prefix)).toList();
                assertEquals("materialization-output/v1", verifyTaskWindow(directory, frames, window, null, false));
                System.out.println("PASS one native materialization window with one exact five-row publication");
                return;
            } else if (materialization) {
                var metadata = qualityTable.orElseThrow().verify();
                var definitions = frames.versions();
                assertEquals(2, definitions.size());
                var incarnations = new java.util.HashSet<String>();
                for (var original : definitions) {
                    org.assertj.core.api.Assertions.assertThat(original.objectKey())
                            .startsWith(frames.location().baseKey() + "/materializations/definitions/");
                    var json = org.pangrova.common.json.JsonMapperFactory.shared().readTree(
                            frames.readExact(original, java.time.Duration.ofSeconds(5)));
                    assertEquals("order_projection", json.at("/identity/name/table").asText());
                    assertEquals(metadata.uuid(), json.at("/identity/sources/0/tableUuid").asText());
                    assertEquals("lake-owner", json.at("/identity/principal").asText());
                    org.assertj.core.api.Assertions.assertThat(json.at("/sql").asText()).contains("orders");
                    incarnations.add(json.at("/identity/incarnation").asText());
                }
                assertEquals(2, incarnations.size());
                System.out.println("PASS private materialization originals differ across recreation with stable source");
            } else if (index) {
                var metadata = qualityTable.orElseThrow().verify();
                assertEquals(Long.toString(metadata.currentSnapshot().snapshotId()),
                        Files.readString(Path.of(args[0]).resolve("index-snapshot")));
                System.out.println("PASS index declaration matches the original retained Iceberg snapshot");
            } else if (quality) {
                var metadata = qualityTable.orElseThrow().verify();
                var saved = Files.readString(Path.of(args[0]).resolve("quality-owner-binding"));
                assertEquals(metadata.uuid(), saved.split("/")[0]);
                System.out.println("PASS SQL quality identity matches exact native Iceberg metadata UUID");
            }
            if (qualityWorker) verifyMeasurement(Path.of(args[0]), frames, scheduled);
            else if (LiveMetaQueryHost.EMBEDDING || LiveMetaQueryHost.GENERATED_APPEND) {
                var versions = frames.versions();
                assertEquals(4, versions.size());
                var windows = new java.util.ArrayList<String>();
                for (var roster : versions.stream().filter(it -> it.objectKey().contains("/roster/")).toList()) {
                    String prefix = roster.objectKey().split("/roster/")[0] + "/";
                    var pair = versions.stream().filter(it -> it.objectKey().startsWith(prefix)).toList();
                    windows.add(verifyTaskWindow(Path.of(args[0]), frames, pair, null, false));
                }
                org.assertj.core.api.Assertions.assertThat(windows).containsExactlyInAnyOrder(
                        "table-free-output/v1", LiveMetaQueryHost.GENERATED_APPEND
                                ? "iceberg-insert-output/v1" : "embedding-output/v1");
            }
            else if (remote) verifyTaskWindow(Path.of(args[0]), frames, frames.versions(), fault, unresolved);
            if (stream) {
                var definitions = frames.versions();
                assertEquals(1, definitions.size());
                var original = definitions.get(0);
                org.assertj.core.api.Assertions.assertThat(original.objectKey())
                        .startsWith(frames.location().baseKey() + "/streams/definitions/");
                var json = org.pangrova.common.json.JsonMapperFactory.shared().readTree(
                        frames.readExact(original, java.time.Duration.ofSeconds(5)));
                assertEquals("lake.sales.orders", json.get("target").asText());
                assertEquals("order_changes", json.get("name").asText());
                assertEquals("orders", json.get("source").get("topic").asText());
            } else if (semantic) {
                var definitions = frames.versions();
                assertEquals(1, definitions.size());
                var actual = definitions.get(0);
                var body = new String(frames.readExact(actual, java.time.Duration.ofSeconds(5)),
                        java.nio.charset.StandardCharsets.UTF_8);
                assertEquals("""
                        {"logicalTables":[{"name":"orders","source":"lake.sales.orders"}]}""", body);
                assertEquals(frames.location().baseKey() + "/semantic/definitions/"
                        + org.pangrova.common.crypto.Sha256Digests.sha256Hex("tenant-a") + "/"
                        + org.pangrova.common.crypto.Sha256Digests.sha256Hex(
                                java.nio.file.Files.readString(Path.of(args[0]).resolve("semantic-create-query"))) + "/"
                        + org.pangrova.common.crypto.Sha256Digests.sha256Hex(body) + ".json", actual.objectKey());
                System.out.println("SEMANTIC exactly one retained original MinIO definition and exact canonical content");
            }
        }
        if (unresolved) {
            // This standalone fixture deliberately owns an undrained Coordinator. All external fixtures
            // have closed and the original ledger is still locked. Terminate this process without retirement.
            System.out.println("PASS Coordinator shutdown refused an unresolved dispatch and kept ownership");
            System.exit(0);
        }
        System.out.println("PASS original session, owner, journal and MinIO bytes verified before isolated version loss");
        System.out.println("PASS independent Coordinator returned only the authenticated terminal history");
    }

    private static void verifyMeasurement(Path directory, VersionedTestBucket frames, boolean scheduled) throws Exception {
        var versions = frames.versions();
        assertEquals(scheduled ? 7 : 11, versions.size());
        var expected = Files.readString(directory.resolve("quality-measurement")).split("/");
        var result = versions.stream().filter(it -> it.objectKey().contains("/governance/quality/"))
                .findFirst().orElseThrow();
        byte[] original = frames.readExact(result, Duration.ofSeconds(5));
        var json = CanonicalJsonMapper.readTree(new String(original, java.nio.charset.StandardCharsets.UTF_8));
        assertEquals("manual-quality-run-v2", json.required("format").asText());
        assertEquals(expected[0], json.required("executionId").asText());
        var ids = scheduled ? java.util.List.of(Long.parseLong(expected[1]))
                : java.util.List.of(Long.parseLong(expected[1]), Long.parseLong(expected[4]));
        var event = QualityResultAuthorityClient.eventSha256("tenant-a", expected[0],
                json.required("ruleRevision").asLong(), ids);
        assertEquals(frames.location().baseKey() + "/governance/quality/" + event + "/"
                + Sha256Digests.sha256Hex(original) + ".bin", result.objectKey());
        assertEquals(1, json.required("sources").size());
        var rows = json.required("measurements");
        assertEquals(ids.size(), rows.size());
        for (int i = 0; i < ids.size(); i++) {
            var row = rows.required(i);
            assertEquals(ids.get(i).longValue(), row.required("rule").required("ruleId").asLong());
            assertEquals(expected[2], row.required("rule").required("tableId").asText());
            if (scheduled) assertEquals("* * * * *", row.required("rule").required("schedule").asText());
            else assertEquals(expected[3 + i * 2], row.required("definitionSha256").asText());
            assertEquals(5L, row.required("totalRows").asLong());
            assertEquals(2L + i, row.required("failedRows").asLong());
            assertEquals(false, row.required("passed").booleanValue());
        }
        var windows = new java.util.ArrayList<String>();
        var rosters = versions.stream().filter(it -> it.objectKey().contains("/roster/")).toList();
        assertEquals(scheduled ? 3 : 5, rosters.size());
        for (var roster : rosters) {
            String prefix = roster.objectKey().split("/roster/")[0] + "/";
            var pair = versions.stream().filter(it -> it.objectKey().startsWith(prefix)).toList();
            windows.add(verifyTaskWindow(directory, frames, pair, null, false));
        }
        if (scheduled) {
            org.assertj.core.api.Assertions.assertThat(windows).containsExactlyInAnyOrder(
                    "iceberg-read-output/v1", "quality-counts-output/v1", "quality-samples-output/v1");
            System.out.println("PASS elected occurrence measured 5/2 with one immutable result and drained children");
            return;
        }
        org.assertj.core.api.Assertions.assertThat(windows).containsExactlyInAnyOrder(
                "iceberg-read-output/v1", "quality-counts-output/v1", "quality-samples-output/v1",
                "quality-counts-output/v1", "quality-samples-output/v1");
        System.out.println("PASS five drained windows and one two-rule original after replay");
    }

    private static String verifyTaskWindow(Path directory, VersionedTestBucket frames,
            java.util.List<ExactObjectRevision> versions, LostTaskWindowReplies fault, boolean unresolved)
            throws Exception {
        assertEquals(unresolved ? 1 : 2, versions.size());
        var sealRef = versions.stream().filter(it -> it.objectKey().contains("/roster/")).findFirst().orElseThrow();
        var original = frames.readExact(sealRef, Duration.ofSeconds(5));
        var seal = TaskAdmissionSealRequest.parseFrom(original);
        var attempt = seal.getAttempt();
        CanonicalTaskAdmissionSeals.validate(seal, attempt.getTaskId());
        var execution = Sha256Digests.sha256Hex(attempt.getQueryOrJobId());
        var root = frames.location().baseKey() + "/task-window/" + Sha256Digests.sha256Hex("tenant-a")
                + "/" + execution + "/";
        assertEquals(root + "roster/" + Sha256Digests.sha256Hex(original) + ".pb", sealRef.objectKey());
        var path = directory.resolve(attempt.getExecutionOwner().getOwnerId()).resolve("task-window-" + execution);
        var open = TaskWindowMutationRequest.parseFrom(Files.readAllBytes(path.resolve("open")));
        var reserve = TaskWindowMutationRequest.parseFrom(Files.readAllBytes(path.resolve("reserve")));
        var dispatch = TaskWindowMutationRequest.parseFrom(Files.readAllBytes(path.resolve("dispatch")));
        assertEquals(sealRef.versionId(), Files.readString(path.resolve("roster-ack")));
        assertEquals(attempt.getTaskId(), reserve.getReserve().getTaskId());
        assertEquals(reserve.getReserve().getAttemptId(), dispatch.getDispatch().getAttemptId());
        assertEquals(seal.getCanonicalRequestChecksum().getDigest(), dispatch.getDispatch().getRequestChecksum());
        var roster = open.getOpen().getCanonicalRosterManifestRef();
        assertEquals(new ObjectRef(sealRef, Sha256Digests.sha256Hex(original)),
                ImmutableRootRefCodec.decodeObject(roster.toByteArray(), 64 * 1024));
        if (unresolved) {
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                    org.pangrova.common.lifecycle.ProcessIncarnationStore.open(path.getParent()))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("already owned");
            try (var files = Files.list(path)) {
                org.assertj.core.api.Assertions.assertThat(files.map(file -> file.getFileName().toString()))
                        .doesNotContain("cancel", "complete", "report-start", "report-ack");
            }
            fault.verify(java.util.List.of(open, reserve, dispatch));
            return open.getWindowId().toStringUtf8();
        }

        var outputRef = versions.stream().filter(it -> it.objectKey().contains("/report/")).findFirst().orElseThrow();
        var report = frames.readExact(outputRef, Duration.ofSeconds(5));
        assertEquals(root + "report/" + Sha256Digests.sha256Hex(report) + ".pb", outputRef.objectKey());
        var actual = TaskReport.parseFrom(report);
        assertEquals(attempt, actual.getAttempt());
        assertEquals(TaskReportOrigin.TASK_REPORT_ORIGIN_NATIVE, actual.getReportOrigin());
        assertEquals(TaskState.TASK_STATE_FINISHED, actual.getState());
        assertEquals(ExecutionDrainState.EXECUTION_DRAIN_STATE_NATIVE_OWNER_RELEASED, actual.getExecutionDrainState());
        assertEquals(CompletionState.COMPLETION_STATE_COMPLETE, actual.getCoverage().getCompletionState());
        assertEquals(1, actual.getCoverage().getCompletedWorkUnits());
        assertEquals(1, actual.getCoverage().getExpectedWorkUnits());
        var complete = TaskWindowMutationRequest.parseFrom(Files.readAllBytes(path.resolve("complete")));
        assertEquals(outputRef.versionId(), Files.readString(path.resolve("report-ack")));
        assertEquals(dispatch.getDispatch().getAttemptId(), complete.getComplete().getAttemptId());
        var output = complete.getComplete().getCanonicalOutputManifestRef();
        assertEquals(new ObjectRef(outputRef, Sha256Digests.sha256Hex(report)),
                ImmutableRootRefCodec.decodeObject(output.toByteArray(), 4 * 1024 * 1024));
        if (fault != null) fault.verify(java.util.List.of(open, reserve, dispatch, complete));
        System.out.println("PASS verified single Open, Reserve, Dispatch and Complete with both exact MinIO originals");
        return open.getWindowId().toStringUtf8();
    }

    private static LiveQueryHostScenario.Publication<Journals> start(
            LiveQueryHostScenario.Deployment deployment, Routes routes, JournalStorage storage,
            VersionedTestBucket bucket, LiveWorkerMembership worker, LiveWorkerProcess process,
            boolean unresolved, Optional<LiveCatalogSeed.Schedule> schedule, boolean scheduled, Optional<LiveCatalogSeed.StreamCase> streamCase) throws Exception {
        var originalDeployment = deployment;
        if (scheduled) {
            deployment = new LiveQueryHostScenario.Deployment(deployment.directory(), deployment.root(),
                    deployment.coordinator(), deployment.issuer(), deployment.provider(), deployment.taskWindow(),
                    Optional.empty(), Optional.empty(), deployment.qualityProvider(), deployment.enroll());
        }
        var published = process == null || LiveStreamAppend.ENABLED
                ? LiveMetaQueryHost.verify(configuration(deployment, routes), storage, 0,
                        java.util.UUID.randomUUID().toString(), false,
                        process == null ? member -> assertEquals(worker.identity(), member.workerExecutionIdentity()) : process::verify, streamCase.map(s -> s.source))
                : LiveMetaQueryHost.verify(configuration(deployment, routes), storage,
                        process.coordinatorPort(), process.internalKey(), unresolved, process::verify, Optional.empty());
        if (streamCase.isPresent()) streamCase.get().freeze();
        boolean tableCreate = LiveMetaQueryHost.PAIMON_CREATE || LiveMetaQueryHost.ICEBERG_CREATE;
        var sourceRoute = new java.util.concurrent.atomic.AtomicReference<org.pangrova.metastore.api.MetaRoute>();
        var journalRoute = new java.util.concurrent.atomic.AtomicReference<org.pangrova.metastore.api.MetaRoute>();
        return new LiveQueryHostScenario.Publication<>(published.identity(), observation -> {
            sourceRoute.set(observation.source());
            journalRoute.set(observation.execution());
            if (!routes.write().enabled()) {
                schedule.ifPresent(value -> value.observe(originalDeployment, observation, published.journal().versions()));
            }
            var source = observation.issuer().sourceIssuerAuthority(observation.source());
            var reader = observation.issuer().queryJournalAuthority(observation.execution());
            var provider = observation.provider().queryJournalAuthority(observation.execution());
            if (LiveMetaQueryHost.GENERATED_APPEND || LiveMetaQueryHost.MATERIALIZATION_REFRESH) {
                var id = Files.readString(originalDeployment.directory().resolve(
                        LiveMetaQueryHost.MATERIALIZATION_REFRESH ? "refresh-query" : "generated-query"));
                var proof = LiveQueryJournalReadback.verifyWrite(source, reader, provider, routes, id).orElseThrow();
                org.assertj.core.api.Assertions.assertThat(proof.commitFingerprint()).matches("[0-9a-f]{64}");
                System.out.println("PASS managed write original redo, proposal and receipt " + id);
            }
            if (routes.write().enabled()) {
                var directory = originalDeployment.directory();
                String id = Files.readString(directory.resolve("insert-query"));
                var proof = LiveQueryJournalReadback.verifyWrite(source, reader, provider, routes, id);
                LostWriteReplies.verify(routes.write(), proof);
                if (proof.isPresent()) {
                    var path = directory.resolve("exact-fingerprint");
                    var fingerprint = proof.orElseThrow().commitFingerprint();
                    if (Files.exists(path)) assertEquals(Files.readString(path), fingerprint);
                    else Files.writeString(path, fingerprint);
                }
            }
            published.requireClosed(source);
            var show = published.journal().verify(source, reader, provider,
                    observation.enrollment(), storage);
            assertEquals(routes.catalog().isPresent() && !routes.semantic() && !routes.quality()
                    && !tableCreate, published.alteration().isPresent());
            if (published.alteration().isEmpty()) return new Journals(show, Optional.empty());
            var alteration = published.alteration().orElseThrow().verify(source, reader, provider,
                    observation.enrollment(), storage);
            System.out.println("PASS ALTER original event pair, exact journal versions and physical retirement");
            return new Journals(show, Optional.of(alteration));
        }, (reader, journals) -> {
            if (LiveStreamAppend.ENABLED) {
                var result = LiveStreamAppend.verify(configuration(reader, routes), streamCase.orElseThrow().source,
                        process.coordinatorPort(), process.internalKey());
                streamCase.orElseThrow().published(result);
                Files.writeString(reader.directory().resolve("cdc-metadata"), result.metadata());
                try (var issuer = reader.connect(reader.issuer()); var provider = reader.connect(reader.provider())) {
                    var journal = journalRoute.get();
                    var source = sourceRoute.get();
                    var accepted = LiveQueryJournalReadback.verifyWrite(issuer.sourceIssuerAuthority(source),
                            issuer.queryJournalAuthority(journal), provider.queryJournalAuthority(journal),
                            routes, result.execution()).orElseThrow();
                    assertEquals(result.fingerprint(), accepted.commitFingerprint());
                }
                return;
            }
            var terminal = journals.show().record().terminal().orElseThrow();
            assertEquals(published.journal().terminal().eventId(), terminal.eventId());
            var missing = terminal.reference().revision();
            var original = published.journal().versions();
            var extra = schedule.filter(ignored -> !routes.write().enabled()).map(LiveCatalogSeed.Schedule::versions).orElseGet(java.util.List::of);
            var all = bucket.versions();
            assertEquals(original, all.stream().filter(item -> !extra.contains(item)).toList());
            assertEquals(original.size() + extra.size(), all.size());
            var remaining = all.stream().filter(version -> !version.equals(missing)).toList();
            boolean semantic = routes.semantic();
            // SHOW and SET always publish two pairs. The third is ALTER, a Native read or the no-capacity failure.
            int expected = LiveMetaQueryHost.EMBEDDING || LiveMetaQueryHost.GENERATED_APPEND ? 22 : LiveMetaQueryHost.GENERATED_CREATE ? 18 : tableCreate ? 12 : 6;
            int total = routes.write().enabled() ? 4 + 2 * routes.write().journalPairs()
                    : LiveMetaQueryHost.MATERIALIZATION_REFRESH ? 12 : LiveMetaQueryHost.INDEX || LiveMetaQueryHost.MATERIALIZATION ? 14 : routes.quality() ? (LiveMetaQueryHost.LANCE_QUALITY ? 18 : process == null ? 22 : scheduled ? 22 : 24) : LiveMetaQueryHost.STREAM ? 14 : semantic ? 16 : expected;
            assertEquals(total, original.size());
            assertEquals(all.size() - 1, remaining.size());
            LiveHistoryProcess.verify(configuration(reader, routes), published, () -> {
                assertEquals(all, bucket.versions());
                bucket.removeExact(missing);
                assertEquals(remaining, bucket.versions());
            });
            if (LiveMetaQueryHost.EMBEDDING) {
                org.assertj.core.api.Assertions.assertThat(bucket.versions())
                        .containsAll(remaining).hasSize(remaining.size() + 2);
            } else if (tableCreate) {
                org.assertj.core.api.Assertions.assertThat(bucket.versions())
                        .containsAll(remaining).hasSize(remaining.size() + (LiveMetaQueryHost.PAIMON_EVOLVE ? 2 : 4));
            } else if (semantic || routes.quality()) {
                org.assertj.core.api.Assertions.assertThat(bucket.versions())
                        .containsAll(remaining).hasSize(remaining.size() + (LiveMetaQueryHost.MATERIALIZATION_REFRESH ? 2 : LiveMetaQueryHost.MATERIALIZATION ? 16 : LiveMetaQueryHost.INDEX ? 10 : LiveMetaQueryHost.STREAM ? 4 : routes.write().enabled() ? 4 : routes.quality() ? 6 : 2));
            } else {
                assertEquals(remaining, bucket.versions());
            }
        });
    }

    private static LiveMetaQueryHost.Configuration configuration(
            LiveQueryHostScenario.Deployment deployment, Routes routes) {
        var root = deployment.root();
        var tls = deployment.coordinator();
        var meta = new MetaDeploymentSettings(tls.hostname(), tls.port(), tls.tlsServerName(),
                root.clusterIncarnation(), root.groupId(),
                root.scopeId(), root.ownerEpoch(), root.directoryRevision(), root.authorityEpoch(),
                tls.rootCa(), tls.certificateChain(), tls.privateKey(), tls.peerCertificateSha256());
        var sessions = new MetaSqlSessionSettings(deployment.issuer().certificateChain(), deployment.issuer().privateKey(),
                deployment.provider().certificateChain(), deployment.provider().privateKey(),
                deployment.taskWindow().certificateChain(), deployment.taskWindow().privateKey());
        var selected = deployment.catalogProvider().isPresent() || deployment.qualityProvider().isPresent()
                ? LiveCatalogSeed.selectWriter(deployment) : meta.coordinatorIdentity(deployment.directory());
        return new LiveMetaQueryHost.Configuration(deployment.directory(), selected, sessions, routes,
                deployment.enroll());
    }
}
