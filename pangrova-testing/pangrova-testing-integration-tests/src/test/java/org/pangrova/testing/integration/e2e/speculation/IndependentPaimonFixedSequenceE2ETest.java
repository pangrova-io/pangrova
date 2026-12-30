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
class IndependentPaimonFixedSequenceE2ETest extends ContainerTestBase {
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
