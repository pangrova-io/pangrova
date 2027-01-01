package org.pangrova.testing.integration.catalog;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.connector.iceberg.write.IcebergCompactionDataStage;
import org.pangrova.connector.iceberg.write.IcebergCompactionGroupPlanner;
import org.pangrova.connector.iceberg.write.IcebergCompactionMaintenance;
import org.pangrova.coordinator.query.statement.CompactionSettlementReplay;
import org.pangrova.table.api.maintenance.CompactionPageAuthority;

import java.util.Optional;
import java.io.UncheckedIOException;
import java.nio.file.StandardOpenOption;
import org.pangrova.protocol.v2.CompactionStageReceipt;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.compaction.codec.CompactionPlanPageCodec;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Original Iceberg SDK traversal, interruption, bounded replay and publication. */
class IcebergCompactionPlanTraversalIntegrationTest {
    private static final long MIB = 1024L * 1024;
    private static final Schema SCHEMA = new Schema(
            Types.NestedField.optional(1, "id", Types.LongType.get()),
            Types.NestedField.optional(2, "name", Types.StringType.get()));
    private static final TableIdentifier ID = TableIdentifier.of("compact_db", "streamed_plan");
    @TempDir Path scratch;

    @Test
    void synchronousTraversalReopensOriginalDurablePageChain() throws Exception {
        exercise(scratch);
    }

    static void exercise(Path scratch) throws Exception {
        var warehouse = Files.createDirectory(scratch.resolve("warehouse"));
        var spool = Files.createDirectory(scratch.resolve("plan-spool"));
        var limits = new IcebergCompactionDataStage.Limits(2, 4 * MIB, 1, 4 * MIB, 2 * MIB);
        var window = new IcebergCompactionGroupPlanner.Window(4, 2, 1_000_000, 32 * 1024, spool);
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("compact_db"));
            var source = catalog.createTable(ID, SCHEMA, PartitionSpec.builderFor(SCHEMA)
                    .identity("name").build(), Map.of("format-version", "2"));
            long value = 0;
            for (String name : List.of("blue", "red", "green")) {
                writeFile(source, name, ++value);
                writeFile(source, name, ++value);
            }
            long originalSnapshot = source.currentSnapshot().snapshotId();
            var metadata = ((HasTableOperations) source).operations().current();
            var identity = IcebergTableIdentity.of(metadata);
            var run = new ConnectorMaintenanceRun(UUID.randomUUID(), UUID.randomUUID(), "holder", 1,
                    IcebergTableIdentity.currentVersion(metadata).token());
            var scans = new ObservedTable(source);
            var first = new IcebergCompactionMaintenance(() -> scans, limits, window, () -> {});
            var plan = referenceBudgetPlan(first, run, identity);
            scans.scans.set(0);

            // Exact point-cursor API still yields all three canonical pages,
            // but needs three independent SDK metadata scans.
            var expected = pointPages(first, plan);
            assertThat(expected).hasSize(3);
            assertThat(scans.scans).hasValue(3);
            assertClean(spool);
            scans.scans.set(0);
            var transcript = new Traversal(Files.createDirectory(scratch.resolve("pages")));
            try (var cursor = first.openPlanCursor(plan, () -> {}).orElseThrow()) {
                var page = cursor.next(() -> {});
                assertThat(page).isEqualTo(expected.get(0));
                transcript.remember(page);
                assertThat(scans.scans).hasValue(1);
                try (var files = Files.list(spool)) {
                    assertThat(files).isNotEmpty();
                }
            }
            assertClean(spool);
            // A different connector and real catalog view resume the immutable
            // prepared metadata prefix without re-sorting on each visit.
            try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString())) {
                var reopened = new ObservedTable(independent.loadTable(ID));
                var next = new IcebergCompactionMaintenance(() -> reopened, limits, window, () -> {});
                try (var cursor = next.openPlanCursor(plan, () -> {}).orElseThrow()) {
                    for (var original : expected) {
                        var page = cursor.next(() -> {});
                        assertThat(page).isEqualTo(original);
                        transcript.remember(page);
                        assertThat(reopened.scans).hasValue(1);
                        assertThat(transcript.file(page.cursor(), "attempt")).doesNotExist();
                    }
                }
                assertClean(spool);
            }
            scans.scans.set(0);
            var staged = new AtomicInteger();
            var pause = new IllegalStateException("interrupt SDK visitor after the original stage");
            assertThatThrownBy(() -> first.planPages(plan, () -> {}).orElseThrow().visit(page -> {
                assertThat(page).isEqualTo(expected.get(0));
                transcript.stage(page, first, staged);
                throw pause;
            })).isSameAs(pause);
            assertThat(scans.scans).hasValue(1);
            assertThat(staged).hasValue(1);
            assertThat(transcript.read(expected.get(0).cursor()).settled()).isPresent();
            assertThat(transcript.file(expected.get(1).cursor(), "attempt")).doesNotExist();
            assertClean(spool);
            assertThat(source.currentSnapshot().snapshotId()).isEqualTo(originalSnapshot);

            // A newly constructed connector and reopened transcript replay
            // the original settled prefix, then process remaining groups in one SDK scan.
            try (var independent = new HadoopCatalog(new Configuration(), warehouse.toString())) {
                var reopened = new ObservedTable(independent.loadTable(ID));
                var next = new IcebergCompactionMaintenance(() -> reopened, limits, window, () -> {});
                var pages = new ArrayList<CompactionPlanPage>();
                var resumed = new Traversal(transcript.directory());
                next.planPages(plan, () -> {}).orElseThrow().visit(page -> {
                    resumed.stage(page, next, staged);
                    pages.add(page);
                });
                assertThat(pages).containsExactlyElementsOf(expected);
                assertThat(reopened.scans).hasValue(1);
                assertThat(staged).hasValue(3);
                assertClean(spool);
                var settlements = verifiedWindowSource(resumed, expected, plan);
                var publication = next.publish(plan, settlements, () -> {});
                assertThat(publication).isEqualTo(new CompactionMaintenance.Publication(6, 3, false));
                reopened.refresh();
                assertThat(reopened.currentSnapshot().parentId()).isEqualTo(originalSnapshot);
                try (var rows = IcebergGenerics.read(reopened).build()) {
                    assertThat(rows).extracting(row -> row.getField("id"))
                            .containsExactlyInAnyOrder(1L, 2L, 3L, 4L, 5L, 6L);
                }
                try (var previous = reopened.newScan().useSnapshot(originalSnapshot).planFiles();
                     var current = reopened.newScan().planFiles()) {
                    assertThat(previous).hasSize(6);
                    assertThat(current).hasSize(3);
                }
            }
        }
    }

    private static CompactionMaintenance.SettlementSource verifiedWindowSource(Traversal transcript,
            List<CompactionPlanPage> expected, CompactionPlan plan) {
        var start = expected.get(0).cursor();
        var states = transcript.loadWindow(start, 3);
        assertThat(states).hasSize(3);
        assertThat(transcript.loadWindow(start, 2)).containsExactlyElementsOf(states.subList(0, 2));
        assertThat(transcript.loadWindow(expected.get(2).cursor(), 2)).containsExactly(states.get(2));
        var readQueries = new AtomicInteger();
        var readsAtFence = new ArrayList<Integer>();
        var settlements = CompactionSettlementReplay.reopen(plan, (cursor, limit) -> {
            readQueries.incrementAndGet();
            return transcript.loadWindow(cursor, limit);
        }, () -> readsAtFence.add(readQueries.get()));
        readQueries.set(0);
        readsAtFence.clear();
        var visited = new ArrayList<CompactionPlanPage>();
        var expectedReads = new ArrayList<Integer>();
        settlements.visit(settlement -> {
            // Each cursor step checks entry, the loaded window and the verified receipt before delivery.
            expectedReads.addAll(List.of(visited.isEmpty() ? 0 : 1, 1, 1));
            assertThat(readsAtFence).containsExactlyElementsOf(expectedReads);
            visited.add(settlement.page());
        });
        assertThat(visited).containsExactlyElementsOf(expected);
        assertThat(readQueries).hasValue(1);
        expectedReads.add(1); // The terminal cursor step rechecks the lease without another window read.
        assertThat(readsAtFence).containsExactlyElementsOf(expectedReads);
        var checks = new AtomicInteger();
        var delivering = new java.util.concurrent.atomic.AtomicBoolean();
        var revoked = new IllegalStateException("Lease lost before delivery");
        var revokedSource = CompactionSettlementReplay.reopen(plan, transcript, () -> {
            if (delivering.get() && checks.incrementAndGet() == 3) throw revoked;
        });
        var failed = revokedSource.newCursor();
        delivering.set(true);
        assertThatThrownBy(() -> failed.next(0)).isSameAs(revoked);
        assertThatThrownBy(() -> failed.next(0)).isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("not at the requested ordinal");
        assertThat(checks).hasValue(3);
        return settlements;
    }

    /** An interrupted synchronous SDK call must reopen the exact first receipt without re-staging it. */
    private record Traversal(Path directory) implements CompactionSettlementReplay.WindowReader {
        private Path file(CompactionPlanPage.Cursor cursor, String suffix) {
            return directory.resolve(cursor.ordinal() + "." + suffix);
        }

        void remember(CompactionPlanPage page) throws IOException {
            var original = file(page.cursor(), "plan");
            if (!Files.exists(original)) {
                Files.writeString(original, CompactionPlanPageCodec.toJson(page), StandardOpenOption.CREATE_NEW);
            }
            assertThat(CompactionPlanPageCodec.fromJson(Files.readString(original))).isEqualTo(page);
        }

        void stage(CompactionPlanPage page, IcebergCompactionMaintenance sdk, AtomicInteger staged) {
            try {
                remember(page);
                if (Files.exists(file(page.cursor(), "attempt"))) {
                    assertThat(read(page.cursor()).issued().page()).isEqualTo(page);
                    return;
                }
                assertThat(page.groups()).hasSize(1);
                var id = UUID.randomUUID();
                Files.writeString(file(page.cursor(), "attempt"), id.toString(), StandardOpenOption.CREATE_NEW);
                var original = attempt(page);
                assertThat(original.attemptId()).isEqualTo(id);
                var output = sdk.stage(original, () -> {});
                staged.incrementAndGet();
                Files.write(file(page.cursor(), "receipt"), CompactionStageCodec.encodeReceipt(output).toByteArray(),
                        StandardOpenOption.CREATE_NEW);
                assertThat(read(page.cursor()).settled()).contains(List.of(output));
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }

        private CompactionStage.Attempt attempt(CompactionPlanPage page) throws IOException {
            return CompactionPlanPageCodec.reconstructAttempt(page.cursor().plan(), page.groups().get(0),
                    UUID.fromString(Files.readString(file(page.cursor(), "attempt"))));
        }

        private CompactionPageAuthority.State read(CompactionPlanPage.Cursor cursor) throws IOException {
            var page = CompactionPlanPageCodec.fromJson(Files.readString(file(cursor, "plan")));
            assertThat(page.cursor()).isEqualTo(cursor);
            var attempt = attempt(page);
            var wire = CompactionStageReceipt.parseFrom(Files.readAllBytes(file(cursor, "receipt")));
            var output = CompactionPlanPageCodec.reconstructReceipt(attempt,
                    wire.getOutputInventorySha256(), wire.getReceiptReference(), wire.getOutputFiles(),
                    wire.getOutputBytes());
            assertThat(CompactionStageCodec.encodeReceipt(output)).isEqualTo(wire);
            return new CompactionPageAuthority.State(new CompactionPageAuthority.Issued(page, List.of(attempt)),
                    Optional.of(List.of(output)));
        }

        @Override
        public List<CompactionPageAuthority.State> loadWindow(CompactionPlanPage.Cursor first, int requested) {
            int limit = CompactionPageAuthority.windowPageLimit(first, requested);
            var result = new ArrayList<CompactionPageAuthority.State>();
            var cursor = Optional.of(first);
            try {
                while (cursor.isPresent() && result.size() < limit) {
                    var state = read(cursor.orElseThrow());
                    result.add(state);
                    cursor = state.issued().page().next();
                }
                return List.copyOf(result);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }

    private static CompactionPlan referenceBudgetPlan(IcebergCompactionMaintenance maintenance,
            ConnectorMaintenanceRun run, TableIdentity identity) {
        var countBudget = new CompactionPlan.Budget(1, 1_000_000, 2, 4 * MIB, 4 * MIB, 1, 4 * MIB);
        var countPlan = maintenance.plan(run, identity, countBudget, () -> {});
        int tokenBytes = maintenance.nextPage(CompactionPlanPage.Cursor.start(countPlan), () -> {})
                .next().orElseThrow().token().orElseThrow().length();
        var fullBudget = new CompactionPlan.Budget(4, 1_000_000, 2, 4 * MIB, 4 * MIB, 1, 4 * MIB);
        var fullPlan = maintenance.plan(run, identity, fullBudget, () -> {});
        var all = maintenance.nextPage(CompactionPlanPage.Cursor.start(fullPlan), () -> {});
        assertThat(all.groups()).hasSize(3);
        int largest = all.groups().stream().mapToInt(group -> group.inputReference().length()).max().orElseThrow();
        var referenceBudget = new CompactionPlan.Budget(4, largest + 2 * tokenBytes, 2, 4 * MIB, 4 * MIB, 1, 4 * MIB);
        return maintenance.plan(run, identity, referenceBudget, () -> {});
    }

    private static List<CompactionPlanPage> pointPages(IcebergCompactionMaintenance maintenance,
            CompactionPlan plan) {
        var result = new ArrayList<CompactionPlanPage>();
        var cursor = CompactionPlanPage.Cursor.start(plan);
        while (true) {
            var page = maintenance.nextPage(cursor, () -> {});
            result.add(page);
            if (page.next().isEmpty()) return List.copyOf(result);
            cursor = page.next().orElseThrow();
        }
    }

    private static void assertClean(Path spool) throws IOException {
        try (var files = Files.list(spool)) {
            assertThat(files).isEmpty();
        }
    }

    private static void writeFile(Table table, String name, long id) throws IOException {
        var row = GenericRecord.create(SCHEMA);
        row.setField("id", id);
        row.setField("name", name);
        var partition = new PartitionKey(table.spec(), SCHEMA);
        partition.partition(row);
        var output = table.io().newOutputFile(table.location() + "/data/" + UUID.randomUUID() + ".parquet");
        var writer = Parquet.writeData(output).schema(SCHEMA).createWriterFunc(GenericParquetWriter::create)
                .withSpec(table.spec()).withPartition(partition).build();
        try (writer) {
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    /** Counts real SDK metadata scans on the same independent SDK table operations. */
    private static final class ObservedTable extends BaseTable {
        private final AtomicInteger scans = new AtomicInteger();

        private ObservedTable(Table table) {
            super(((HasTableOperations) table).operations(), table.name());
        }

        @Override
        public TableScan newScan() {
            scans.incrementAndGet();
            return super.newScan();
        }
    }
}
