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

    @Test
    void twoSettledPagesSurviveRestartWithoutRestaging(@TempDir Path directory) throws Exception {
        IndependentPaimonCompactionE2ETest.withSequenceCatalog(directory, (processes, store) -> {
            processes.command("CREATE TABLE " + TABLE + " (id BIGINT, batch BIGINT) WITH "
                    + "('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')",
                    ResultProtocol.GRPC_TLS);
            var catalog = processes.paimon("lake");
            for (int i = 0; i < 5; i++) append(processes, i);
            var before = head(catalog);
            var old = contents(directory, store, catalog, before);
            assertThat(old.files()).hasSize(10);
            assertThat(old.rowCount()).isEqualTo(320);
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
        IndependentPaimonCompactionE2ETest.withSealedSequenceCatalog(directory, (processes, store, gate) -> {
            processes.command("CREATE TABLE " + TABLE + " (id BIGINT, batch BIGINT) WITH "
                    + "('file.format'='parquet','bucket'='2','bucket-key'='id','write-only'='true')",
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
            try {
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
                var original = PaimonSealedTakeoverFixtureMain.Cut.read(gate.resolve("held"));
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
                for (var page : prepared) {
                    long ordinal = page.plan().cursor().ordinal();
                    for (int action : List.of(1, 3)) {
                        var proof = gate.resolve("confirmed-" + original.run() + "-" + ordinal + "-" + action);
                        org.awaitility.Awaitility.await("identical receipt for original, already confirmed page")
                                .atMost(java.time.Duration.ofSeconds(15)).until(() -> java.nio.file.Files.isRegularFile(proof));
                        var pair = java.nio.file.Files.readAllLines(proof);
                        assertThat(pair).hasSize(4);
                        assertThat(pair.get(0)).isEqualTo(original.table().toString());
                        assertThat(Long.parseLong(pair.get(1))).isEqualTo(original.originalEpoch());
                        assertThat(Long.parseLong(pair.get(2))).isPositive();
                        assertThat(pair.get(3)).matches("[a-f0-9]{64}");
                    }
                }
                var physical = versions(store, before);
                processes.restartStageCoordinatorKeepingWorkers(() -> java.nio.file.Files.delete(gate.resolve("armed")));
                assertThat(processes.coordinatorPid()).isNotEqualTo(predecessor);
                org.assertj.core.api.Assertions.assertThatThrownBy(() -> submitted.get(30, java.util.concurrent.TimeUnit.SECONDS))
                        .isInstanceOf(java.util.concurrent.ExecutionException.class).hasCauseInstanceOf(java.sql.SQLException.class);
                org.awaitility.Awaitility.await("replacement Coordinator publishes the original positive seal")
                        .atMost(java.time.Duration.ofSeconds(180))
                        .until(() -> java.nio.file.Files.isRegularFile(gate.resolve("published")));
                var successor = PaimonSealedTakeoverFixtureMain.Cut.read(gate.resolve("published"));
                assertThat(successor.pid()).isEqualTo(processes.coordinatorPid());
                assertThat(successor.incarnation()).isNotEqualTo(original.incarnation());
                assertThat(successor.executionFence()).isGreaterThan(original.executionFence());
                assertThat(successor.successorEpoch()).isGreaterThan(original.originalEpoch());
                assertThat(successor.table()).isEqualTo(original.table());
                assertThat(successor.run()).isEqualTo(original.run());
                assertThat(successor.originalEpoch()).isEqualTo(original.originalEpoch());
                assertThat(successor.originalFingerprint()).isEqualTo(original.originalFingerprint());
                assertThat(successor.snapshot()).isEqualTo(original.snapshot());
                assertThat(successor.preparedProof()).isEqualTo(original.preparedProof());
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
        var options = IndependentPaimonCompactionE2ETest.exactMirror(source, store, directory, publication);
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
