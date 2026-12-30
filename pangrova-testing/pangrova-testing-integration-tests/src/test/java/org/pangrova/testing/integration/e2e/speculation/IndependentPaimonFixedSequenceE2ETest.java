package org.pangrova.testing.integration.e2e.speculation;

import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.client.enums.ResultProtocol;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.E2ETest;
import software.amazon.awssdk.services.s3.S3Client;

import java.net.URI;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.StringJoiner;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Original worker receipts and persistent per-bucket order across two same-scope compaction pages. */
@E2ETest
@Tag("native-runtime-owner")
public class IndependentPaimonFixedSequenceE2ETest extends ContainerTestBase {
    private static final String TABLE = "lake.db.docs";
    private static final SourceTableKey KEY = new SourceTableKey(ProcessSecurityAuthority.TENANT,
            new SchemaTableName("db", "docs"));

    static final String CREATE_SEQUENCE="CREATE TABLE " + TABLE + " (id BIGINT, batch BIGINT) WITH "
            + "('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')";

    @Test
    void emptyCompactionResolvesItsLostOriginalReplyWithoutCreatingAnSdkSnapshot(@TempDir Path directory) throws Exception {
        PaimonProcessCatalogs.withSealedSequenceCatalog(directory, (processes, store, gate, workers) -> {
            processes.command(CREATE_SEQUENCE, ResultProtocol.GRPC_TLS);
            processes.command("INSERT INTO " + TABLE + " VALUES (7,1)", ResultProtocol.GRPC_TLS);
            var catalog = processes.paimon("lake");
            var before = head(catalog);
            var nativeBefore = contents(directory, store, catalog, before);
            assertThat(nativeBefore.files()).hasSize(1);
            java.nio.file.Files.write(gate.resolve("skip-target"),
                    List.of(before.root().tableUuid().toString(), Long.toString(before.snapshot())));
            UUID run;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                  var result = sql.executeQuery("COMPACT " + TABLE)) {
                assertThat(result.next()).isTrue();
                run = UUID.fromString(result.getString("task_id"));
                assertThat(result.getLong("files_compacted")).isZero();
                assertThat(result.next()).isFalse();
            }
            var pages = catalog.skipped(before, run);
            assertThat(pages).allMatch(page -> page.groups().isEmpty());
            org.pangrova.testing.integration.catalog.PaimonRetainedCompactionStageProbe.requireNoRewrite(gate,
                    before.root().tableUuid(), run, before.snapshot(), processes.coordinatorPid(),
                    pages.stream().map(ProcessCompactionPage::plan).toList(), compactionSubmissions(workers, run).size());
            assertThat(head(catalog)).isEqualTo(before);
            assertThat(contents(directory, store, catalog, head(catalog))).isEqualTo(nativeBefore);
            for (var worker : workers) assertThat(worker.forwardingFailures()).isEmpty();
        });
    }

    @Test
    void twoSettledPagesSurviveRestartWithoutRestaging(@TempDir Path directory) throws Exception {
        PaimonProcessCatalogs.withSealedSequenceCatalog(directory, (processes, store, gate, peers) -> {
            processes.command(CREATE_SEQUENCE,
                    ResultProtocol.GRPC_TLS);
            var catalog = processes.paimon("lake");
            for (int i = 0; i < 5; i++) append(processes, i);
            var before = head(catalog);
            var old = contents(directory, store, catalog, before);
            assertThat(old.files()).hasSize(10);
            assertThat(old.rowCount()).isEqualTo(320);
            java.nio.file.Files.write(gate.resolve("lost-positive-target"), List.of(before.root().tableUuid().toString(),Long.toString(before.snapshot())));
            UUID run;
            try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                    var result = sql.executeQuery("COMPACT " + TABLE)) {
                assertThat(result.next()).isTrue();
                run = UUID.fromString(result.getString("task_id"));
                assertThat(result.getLong("files_compacted")).isEqualTo(8);
                assertThat(result.getLong("files_produced")).isEqualTo(4);
                assertThat(result.next()).isFalse();
            }
            var after = head(catalog);
            var rewritten = contents(directory, store, catalog, after);
            assertThat(rewritten.rows()).isEqualTo(old.rows());
            assertThat(rewritten.files()).hasSize(6);
            assertThat(rewritten.files().stream().filter(old.files()::contains).count()).isEqualTo(2);

            var pages = catalog.pages(before, after, run);
            assertThat(pages).hasSize(2);
            var ids = new HashSet<UUID>();
            var tasks = new HashSet<String>();
            var buckets = new HashSet<Integer>();
            for (var page : pages) {
                assertThat(page.plan().cursor().plan().budget().maxGroupsPerPage()).isEqualTo(2);
                assertThat(page.groups()).hasSize(2);
                var scope = page.plan().groups().get(0).scope();
                assertThat(buckets.add(scope.bucket().orElseThrow())).isTrue();
                for (int i = 0; i < page.groups().size(); i++) {
                    var group = page.plan().groups().get(i);
                    var observed = page.groups().get(i);
                    var receipt = observed.receipt();
                    assertThat(group.scope()).isEqualTo(scope);
                    assertThat(group.inputFiles()).isEqualTo(2);
                    assertThat(receipt.identity().inputInventorySha256()).isEqualTo(group.inputInventorySha256());
                    assertThat(ids.add(receipt.identity().attemptId())).isTrue();
                    assertThat(tasks.add(observed.task())).isTrue();
                    assertThat(receipt.outputFiles()).isOne();
                }
            }
            assertThat(buckets).containsExactlyInAnyOrder(0, 1);
            var originals=catalog.original(before).members().stream().map(m->m.uri()).collect(java.util.stream.Collectors.toSet());
            int newObjects=Math.toIntExact(catalog.original(after).members().stream()
                    .filter(m->!originals.contains(m.uri()) && (m.uri().endsWith(".parquet")
                        || m.uri().endsWith(org.apache.paimon.io.DataFilePathFactory.INDEX_PATH_SUFFIX))).count());
            org.pangrova.testing.integration.catalog.PaimonRetainedCompactionStageProbe.requireKnownReplies(gate,run,4,newObjects);
            var originalVersions = versions(store, before);
            var pid = processes.coordinatorPid();
            processes.restartStageCoordinatorKeepingWorkers(() -> {});
            assertThat(processes.coordinatorPid()).isNotEqualTo(pid);
            assertThat(catalog.latestCompact(after)).isEqualTo(run);
            assertThat(head(catalog)).isEqualTo(after);
            var reopened = catalog.pages(before, after, run);
            assertThat(reopened).hasSameSizeAs(pages);
            for (int i = 0; i < pages.size(); i++) {
                assertThat(CompactionPlanPageCodec.toJson(reopened.get(i).plan()))
                        .isEqualTo(CompactionPlanPageCodec.toJson(pages.get(i).plan()));
                assertThat(reopened.get(i).groups()).isEqualTo(pages.get(i).groups());
            }
            assertThat(versions(store, after)).isEqualTo(originalVersions);
            append(processes, 5);
            var continued = contents(directory, store, catalog, head(catalog));
            assertThat(continued.rowCount()).isEqualTo(384);
            old.rows().forEach((bucket, prefix) ->
                    assertThat(continued.rows().get(bucket).subList(0, prefix.size())).isEqualTo(prefix));
            for (var retained : List.of(before, after)) {
                assertThat(catalog.select(KEY, OptionalLong.of(retained.snapshot())).orElseThrow().publication())
                        .isEqualTo(retained);
                assertThat(contents(directory, store, catalog, retained).rows()).isEqualTo(old.rows());
            }
        });
    }

    /** Executed by the original F15 test entry, not registered as a second copy of the same expensive scenario. */
    public static void successorPublishesTwoSealedNonemptyPagesWithoutRestaging(Path directory) throws Exception {
        PaimonProcessCatalogs.withSealedSequenceCatalog(directory, (processes, store, gate, workers) -> {
            processes.command(CREATE_SEQUENCE,
                    ResultProtocol.GRPC_TLS);
            var catalog = processes.paimon("lake");
            for (int i = 0; i < 5; i++) append(processes, i);
            var before = head(catalog);
            var old = contents(directory, store, catalog, before);
            assertThat(old.files()).hasSize(10);
            assertThat(old.rowCount()).isEqualTo(320);
            long predecessor = processes.coordinatorPid();
            java.nio.file.Files.write(gate.resolve("target"), List.of(before.root().tableUuid().toString(),
                    Long.toString(before.snapshot())));
            java.nio.file.Files.createFile(gate.resolve("armed"));
            var client = java.util.concurrent.Executors.newSingleThreadExecutor();
            try (var realWorkers = org.pangrova.testing.integration.catalog.PaimonIndependentCompactionWorker.observe(directory,
                    Map.of("local-worker-1",processes.pid("local-worker-1"),"local-worker-2",processes.pid("local-worker-2")))) {
                var submitted = client.submit(() -> {
                    try (var connection = processes.openJdbc(); var sql = connection.createStatement();
                            var result = sql.executeQuery("COMPACT " + TABLE)) {
                        return result.next();
                    }
                });
                org.awaitility.Awaitility.await("original Paimon positive proposal held before publish")
                        .atMost(java.time.Duration.ofSeconds(180))
                        .until(() -> submitted.isDone() || java.nio.file.Files.isRegularFile(gate.resolve("held")));
                if (submitted.isDone()) throw new AssertionError("Predecessor finished before handoff: " + submitted.get());
                var original = org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess.Cut.read(gate.resolve("held"));
                assertThat(original.pid()).isEqualTo(predecessor);
                assertThat(original.table()).isEqualTo(before.root().tableUuid());
                assertThat(original.snapshot()).isEqualTo(before.snapshot());
                assertThat(original.successorEpoch()).isZero();
                assertThat(head(catalog)).isEqualTo(before);
                var prepared = catalog.settledBeforePublication(before, original.run(), original.originalEpoch());
                assertThat(prepared).hasSize(2);
                var attempts = new HashSet<UUID>();
                var tasks = new HashSet<String>();
                for (var page : prepared) {
                    assertThat(page.plan().cursor().plan().budget().maxGroupsPerPage()).isEqualTo(2);
                    assertThat(page.groups()).hasSize(2);
                    for (var completed : page.groups()) {
                        assertThat(attempts.add(completed.receipt().identity().attemptId())).isTrue();
                        assertThat(tasks.add(completed.task())).isTrue();
                        assertThat(completed.receipt().outputFiles()).isEqualTo(1);
                    }
                }
                org.pangrova.testing.integration.catalog.PaimonRetainedCompactionStageProbe.requireOriginalPrefix(gate,original,
                        prepared.stream().map(ProcessCompactionPage::plan).toList());
                var beforeWire = compactionSubmissions(workers, original.run());
                assertThat(beforeWire).hasSize(4);
                var onWire = new HashSet<String>();
                for (var transfer : beforeWire) {
                    var task = transfer.submittedTask().taskRequest();
                    assertThat(onWire.add(task.getAttempt().getTaskId())).isTrue();
                }
                assertThat(onWire).isEqualTo(tasks);
                requireWorkerEvidence(processes,workers,realWorkers,original.run(),prepared);
                var physical = versions(store, before);
                org.pangrova.testing.integration.catalog.PaimonRetainedCompactionStageProbe.handoff(gate,
                        original, () -> {
                            processes.restartStageCoordinatorKeepingWorkers(() -> java.nio.file.Files.delete(gate.resolve("armed")));
                            org.assertj.core.api.Assertions.assertThatThrownBy(() -> submitted.get(30, java.util.concurrent.TimeUnit.SECONDS))
                                    .isInstanceOf(java.util.concurrent.ExecutionException.class)
                                    .hasCauseInstanceOf(java.sql.SQLException.class);
                            return processes.coordinatorPid();
                        });
                var after = head(catalog);
                assertThat(after.snapshot()).isEqualTo(before.snapshot()+1);
                assertThat(catalog.latestCompact(after)).isEqualTo(original.run());
                org.awaitility.Awaitility.await("original maintenance run and both original settled pages")
                        .atMost(java.time.Duration.ofSeconds(30)).untilAsserted(() -> {
                            var reopened = catalog.pages(before, after, original.run());
                            assertThat(reopened).hasSize(prepared.size());
                            for (int i=0;i<prepared.size();i++) {
                                assertThat(CompactionPlanPageCodec.toJson(reopened.get(i).plan()))
                                        .isEqualTo(CompactionPlanPageCodec.toJson(prepared.get(i).plan()));
                                assertThat(reopened.get(i).groups()).isEqualTo(prepared.get(i).groups());
                            }
                        });
                // Actual accepted network, not inferred from contents or repeated journal reads.
                // Any extra submission of the same attempt also increases this count.
                assertThat(compactionSubmissions(workers, original.run())).containsExactlyElementsOf(beforeWire);
                for (var worker : workers) assertThat(worker.forwardingFailures()).isEmpty();
                var actual = contents(directory, store, catalog, after);
                assertThat(actual.rows()).isEqualTo(old.rows());
                assertThat(actual.files()).hasSize(6);
                assertThat(contents(directory, store, catalog, before).rows()).isEqualTo(old.rows());
                assertThat(actual.files().stream().filter(old.files()::contains).count()).isEqualTo(2);
                assertThat(versions(store, after)).isEqualTo(physical);
                append(processes, 5);
                var continued = contents(directory, store, catalog, head(catalog));
                assertThat(continued.rowCount()).isEqualTo(384);
                old.rows().forEach((bucket, rows) ->
                        assertThat(continued.rows().get(bucket).subList(0, rows.size())).isEqualTo(rows));
                for (var retained : List.of(before, after)) {
                    assertThat(catalog.select(KEY, OptionalLong.of(retained.snapshot())).orElseThrow().publication())
                            .isEqualTo(retained);
                    assertThat(contents(directory, store, catalog, retained).rows()).isEqualTo(old.rows());
                }
            } finally {
                java.nio.file.Files.deleteIfExists(gate.resolve("armed"));
                client.shutdownNow();
            }
        });
    }

    /** F20: the real SDK writer began, no metadata object was issued, and both original Worker pages are already settled. */
    public static void retireUnsubmitted(Path directory,boolean replace) throws Exception {
        PaimonProcessCatalogs.withSealedSequenceCatalog(directory,true,(processes,store,gate,workers)->{
            processes.command(CREATE_SEQUENCE,ResultProtocol.GRPC_TLS);
            for(int batch=0;batch<5;batch++)append(processes,batch);
            var catalog=processes.paimon("lake");var parent=head(catalog);var old=contents(directory,store,catalog,parent);
            var target=List.of(parent.root().tableUuid().toString(),Long.toString(parent.snapshot()));
            java.nio.file.Files.write(gate.resolve("fail-target"),target);
            java.nio.file.Files.write(gate.resolve("target"),target);
            java.nio.file.Files.createFile(gate.resolve("armed"));
            java.nio.file.Files.createFile(gate.resolve("hold-begin"));
            if(replace)java.nio.file.Files.createFile(gate.resolve("hold-first-retire"));
            var sqlClient=java.util.concurrent.Executors.newSingleThreadExecutor();
            var submitted=sqlClient.submit(()->{
                try(var connection=processes.openJdbc();var sql=connection.createStatement();var rs=sql.executeQuery("COMPACT "+TABLE)){
                    return rs.next();
                }
            });
            try{
                waitMarker(gate,"begin-held");
                var original=org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess.Cut.read(gate.resolve("begin-held"));
                assertThat(original.pid()).isEqualTo(processes.coordinatorPid());
                assertThat(original.table()).isEqualTo(parent.root().tableUuid());assertThat(original.snapshot()).isEqualTo(parent.snapshot());
                var pages=catalog.settledBeforePublication(parent,original.run(),original.originalEpoch());
                assertThat(pages).hasSize(2);assertThat(pages).allSatisfy(p->assertThat(p.groups()).hasSize(2));
                org.pangrova.testing.integration.catalog.PaimonRetainedCompactionStageProbe.requireOriginalPrefix(gate,original,
                        pages.stream().map(ProcessCompactionPage::plan).toList());
                var originalIo=compactionSubmissions(workers,original.run());assertThat(originalIo).hasSize(4);
                var objects=versions(store,parent);assertThat(head(catalog)).isEqualTo(parent);
                processes.restartStageCoordinatorKeepingWorkers(()->{
                    java.nio.file.Files.delete(gate.resolve("hold-begin"));java.nio.file.Files.delete(gate.resolve("armed"));
                });
                org.assertj.core.api.Assertions.assertThatThrownBy(()->submitted.get(30,java.util.concurrent.TimeUnit.SECONDS))
                        .isInstanceOf(java.util.concurrent.ExecutionException.class).hasCauseInstanceOf(java.sql.SQLException.class);
                waitMarker(gate,"failed-cut");
                var first=org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess.Cut.read(gate.resolve("failed-cut"));
                assertThat(first.pid()).isEqualTo(processes.coordinatorPid());
                var claims=new ArrayList<org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess.Cut>();claims.add(first);
                var terminal=catalog.failedUnsubmitted(parent,original.run());
                if(replace){
                    waitMarker(gate,"first-retire-held");waitMarker(gate,"lease-released-"+first.executionFence());
                    assertThat(java.nio.file.Files.exists(gate.resolve("retired-"+first.executionFence()))).isFalse();
                    processes.restartStageCoordinatorKeepingWorkers(()->java.nio.file.Files.delete(gate.resolve("hold-first-retire")));
                    org.awaitility.Awaitility.await("independent next successor confirms the *same* failed terminal")
                            .atMost(java.time.Duration.ofMinutes(3)).until(()->org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess.Cut.read(
                                    gate.resolve("failed-cut")).pid()==processes.coordinatorPid());
                    claims.add(org.pangrova.server.coordinator.bootstrap.PaimonPreparedRecoveryProcess.Cut.read(gate.resolve("failed-cut")));
                    assertThat(catalog.failedUnsubmitted(parent,original.run())).isEqualTo(terminal);
                }
                org.pangrova.testing.integration.catalog.PaimonRetainedCompactionStageProbe.requireUnsubmitted(original,claims,terminal,gate);
                assertThat(compactionSubmissions(workers,original.run())).containsExactlyElementsOf(originalIo);
                for(var worker:workers)assertThat(worker.forwardingFailures()).isEmpty();
                assertThat(versions(store,parent)).isEqualTo(objects);
                assertThat(head(catalog)).isEqualTo(parent);assertThat(contents(directory,store,catalog,parent)).isEqualTo(old);
            }finally{
                java.nio.file.Files.deleteIfExists(gate.resolve("hold-begin"));
                java.nio.file.Files.deleteIfExists(gate.resolve("hold-first-retire"));
                sqlClient.shutdownNow();
            }
        });
    }

    private static void waitMarker(Path gate,String marker){
        org.awaitility.Awaitility.await("original Paimon "+marker).atMost(java.time.Duration.ofMinutes(3))
                .until(()->java.nio.file.Files.isRegularFile(gate.resolve(marker)));
    }

    private static void append(IndependentLocalProcesses processes, int batch) throws Exception {
        var values = new StringJoiner(",");
        for (int key = 0; key < 32; key++) {
            String tuple = "(" + key + "," + batch + ")";
            values.add(tuple).add(tuple);
        }
        processes.command("INSERT INTO " + TABLE + " VALUES " + values, ResultProtocol.GRPC_TLS);
    }

    private static PaimonRetainedPublication head(ProcessPaimonCatalog catalog) {
        return catalog.select(KEY, OptionalLong.empty()).orElseThrow().publication();
    }

    private record Row(long id, long batch) {}
    private record Contents(Set<String> files, Map<Integer, List<Row>> rows) {
        int rowCount() { return rows.values().stream().mapToInt(List::size).sum(); }
    }

    private static Contents contents(Path directory, S3Client store, ProcessPaimonCatalog source,
            PaimonRetainedPublication publication) throws Exception {
        var options = PaimonProcessCatalogs.exactMirror(source, store, directory, publication);
        try (var catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            var table = (FileStoreTable) catalog.getTable(Identifier.create("default", "docs"));
            assertThat(table.latestSnapshot().orElseThrow().id()).isEqualTo(publication.snapshot());
            assertThat(table.coreOptions().writeOnly()).isTrue();
            var read = table.newReadBuilder();
            var ordered = new HashMap<Integer, List<Row>>();
            var files = new HashSet<String>();
            for (var split : read.newScan().plan().splits()) {
                var data = (DataSplit) split;
                for (var file : data.dataFiles()) {
                    assertThat(files.add(data.bucket() + "/" + file.fileName())).isTrue();
                }
                var bucket = ordered.computeIfAbsent(data.bucket(), ignored -> new ArrayList<>());
                try (var input = read.newRead().createReader(split).toCloseableIterator()) {
                    while (input.hasNext()) {
                        var row = input.next();
                        bucket.add(new Row(row.getLong(0), row.getLong(1)));
                    }
                }
            }
            return new Contents(files, ordered);
        }
    }

    private static void requireWorkerEvidence(IndependentLocalProcesses processes,List<ProcessWorkerHttpRelay> workers,
            org.pangrova.testing.integration.catalog.PaimonIndependentCompactionWorker originals,UUID run,
            List<ProcessCompactionPage> pages) throws Exception {
        var groups = new ArrayList<org.pangrova.testing.integration.catalog.PaimonIndependentCompactionWorker.Physical>();
        for (var page : pages) for (var group : page.groups()) {
            var worker = switch (group.worker()) {
                case "local-worker-1" -> workers.get(0); case "local-worker-2" -> workers.get(1);
                default -> throw new IllegalStateException("Unknown original Worker process");
            };
            var task = group.task();
            var submits = new ArrayList<ProcessWorkerHttpRelay.Transfer>();
            var probes = new ArrayList<ProcessWorkerHttpRelay.Transfer>();
            for (var transfer : worker.transfers()) {
                if (transfer.isTaskSubmission() && transfer.submittedTask().taskRequest().getAttempt().getTaskId().equals(task))
                    submits.add(transfer);
                if (transfer.method().equals("POST") && transfer.path().getPath().equals("/v1/task/compaction-preflight")
                        && org.pangrova.protocol.v2.TaskRequest.parseFrom(transfer.body()).getAttempt().getTaskId().equals(task)
                        && transfer.response().get() != null && transfer.response().get().statusCode()==204) probes.add(transfer);
            }
            assertThat(submits).hasSize(1);assertThat(probes).hasSize(1);
            var submitted = submits.get(0);var issued = submitted.submittedTask().taskRequest();
            assertThat(submitted.response().get().statusCode()).isEqualTo(200);
            assertThat(probes.get(0).body()).containsExactly(issued.toByteArray());
            var finalReports = processes.reports().deliveries().stream()
                    .filter(d -> task.equals(d.report().taskId()) && group.worker().equals(d.report().workerId())).toList();
            assertThat(finalReports).isNotEmpty().anyMatch(d -> d.report().terminalEvidence()!=null
                    && group.report().equals(d.report().terminalEvidence().report()));
            var first = finalReports.stream().mapToLong(ProcessStatusReportRelay.Delivery::receivedNanos).min().orElseThrow();
            var drains = worker.transfers().stream().filter(t -> t.method().equals("DELETE")
                    && t.path().getPath().equals("/v1/task/"+task) && t.response().get()!=null && t.response().get().statusCode()==200).toList();
            assertThat(drains).isNotEmpty();
            var seal = org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals.create(issued);
            for (var drain : drains) {
                assertThat(drain.body()).containsExactly(seal.toByteArray());
                var decoded = org.pangrova.protocol.task.CanonicalExecutionDrainReports.decode(drain.response().get().body(),issued.getAttempt());
                assertThat(decoded).isEqualTo(group.drain());
            }
            groups.add(new org.pangrova.testing.integration.catalog.PaimonIndependentCompactionWorker.Physical(group.worker(),
                    issued,group.report(),group.drain(),group.receipt().identity().attemptId(),probes.get(0).receivedNanos(),
                    submitted.receivedNanos(),first,drains.get(0).receivedNanos()));
        }
        originals.require(run,groups);
    }

    private static List<ProcessWorkerHttpRelay.Transfer> compactionSubmissions(List<ProcessWorkerHttpRelay> workers,
            UUID originalRun) throws java.io.IOException {
        var issued = new ArrayList<ProcessWorkerHttpRelay.Transfer>();
        for (var worker : workers) for (var transfer : worker.transfers()) {
            if (!transfer.isTaskSubmission()) continue;
            var request = transfer.submittedTask().taskRequest();
            if (request.hasCompactionStage() && request.getAttempt().getQueryOrJobId().equals(originalRun.toString())) {
                issued.add(transfer);
            }
        }
        return List.copyOf(issued);
    }

    private static Set<String> versions(S3Client store, PaimonRetainedPublication publication) {
        var root = URI.create(publication.root().scope().tableRoot());
        var all = store.listObjectVersionsPaginator(r -> r.bucket(root.getHost())
                .prefix(root.getRawPath().substring(1) + "/"));
        var versions = new HashSet<String>();
        for (var page : all) {
            for (var item : page.versions()) versions.add(item.key() + "\n" + item.versionId());
            for (var item : page.deleteMarkers()) versions.add("deleted\n" + item.key() + "\n" + item.versionId());
        }
        assertThat(versions).isNotEmpty();
        return Set.copyOf(versions);
    }
}
