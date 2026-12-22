package org.pangrova.coordinator.query.execution.split;

import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.parquet.GenericParquetWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;
import org.pangrova.connector.iceberg.IcebergMetadata;
import org.pangrova.connector.iceberg.IcebergSplitManager;
import org.pangrova.connector.iceberg.read.IcebergExpressionToSubstrait;
import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.security.api.identity.UserIdentity;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SplitFetcherIcebergVisitorTest {
    @TempDir Path warehouse;

    @Test
    void actualSdkSnapshotVisitorClosesOnBudgetRefusalAndRetainsCompleteOrderOnSuccess() throws Exception {
        try (var catalog = new HadoopCatalog(new Configuration(), warehouse.toString())) {
            catalog.createNamespace(Namespace.of("raw"));
            var table = catalog.createTable(TableIdentifier.of("raw", "events"),
                    new org.apache.iceberg.Schema(Types.NestedField.required(1, "id", Types.LongType.get())));
            for (int i = 0; i < 4; i++) append(table, i);
            var metadata = new IcebergMetadata(catalog, "lake");
            var manager = new IcebergSplitManager("lake", catalog, new IcebergExpressionToSubstrait());
            var context = new QuerySession("visitor", Map.of(), new UserIdentity("reader", Set.of(), Map.of(),
                    Instant.EPOCH), "tenant", Optional.empty(),
                    new org.pangrova.observability.sdk.tracing.otel.OtelExecutionTraceContextFactory().capture(),
                    new QuerySession.SourceSelection(java.util.Map.of(), java.util.Map.of(), java.util.Map.of()),
                    java.util.Map.of(), false, java.util.OptionalLong.empty(),
                    java.util.Optional.empty(), java.util.Optional.empty(), java.util.Optional.empty());
            var session = SessionContextConverter.toConnectorSession(context, "lake", "raw");
            var handle = metadata.getTableHandle(session, new SchemaTableName("raw", "events"));
            var selected = metadata.bindRead(session, handle);
            var source = new ObservedSource(manager.getBoundSplits(ConnectorTransactionHandle.empty(), session,
                    metadata, selected, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard()));
            var visited = new ArrayList<ConnectorSplit>();
            assertThatThrownBy(() -> SplitFetcher.visitSource(source, 30_000, split -> {
                visited.add(split);
                throw new IllegalStateException("fixture plan budget");
            })).hasMessageContaining("fixture plan budget");
            assertThat(visited).hasSize(1);
            assertThat(source.closeCount).isOne();
            assertThat(source.batches).isOne();
            assertThat(source.maximumRequested).isLessThanOrEqualTo(64);
            var reopened = new ObservedSource(manager.getBoundSplits(ConnectorTransactionHandle.empty(), session,
                    metadata, selected, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard()));
            var exact = new ArrayList<ConnectorSplit>();
            SplitFetcher.visitSource(reopened, 30_000, exact::add);
            assertThat(exact).hasSize(4);
            assertThat(exact.stream().flatMap(split -> split.dataFilePaths().stream())).doesNotHaveDuplicates();
            assertThat(reopened.closeCount).isOne();
            var listed = SplitFetcher.drainSource(manager.getBoundSplits(ConnectorTransactionHandle.empty(), session,
                    metadata, selected, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard()), 30_000);
            assertThat(exact).containsExactlyElementsOf(listed);
            var interrupted = new ObservedSource(manager.getBoundSplits(ConnectorTransactionHandle.empty(), session,
                    metadata, selected, DynamicFilter.ALL, Constraint.EMPTY, SplitPlanningBudget.standard()));
            var count = new java.util.concurrent.atomic.AtomicInteger();
            try {
                assertThatThrownBy(() -> SplitFetcher.visitSource(interrupted, 30_000, split -> {
                    count.incrementAndGet();
                    Thread.currentThread().interrupt();
                })).hasCauseInstanceOf(InterruptedException.class);
                assertThat(count).hasValue(1);
                assertThat(interrupted.closeCount).isOne();
                assertThat(interrupted.batches).isOne();
            } finally {
                Thread.interrupted();
            }
        }
    }

    private static void append(Table table, int index) throws Exception {
        var writer = Parquet.<org.apache.iceberg.data.Record>writeData(table.io().newOutputFile(
                        table.location() + "/data/visitor-" + index + ".parquet"))
                .schema(table.schema()).createWriterFunc(GenericParquetWriter::create)
                .withSpec(PartitionSpec.unpartitioned()).build();
        try (writer) {
            var row = GenericRecord.create(table.schema());
            row.setField("id", (long) index);
            writer.write(row);
        }
        table.newAppend().appendFile(writer.toDataFile()).commit();
    }

    private static final class ObservedSource implements ConnectorSplitSource {
        private final ConnectorSplitSource actual;
        private int closeCount;
        private int batches;
        private int maximumRequested;

        private ObservedSource(ConnectorSplitSource actual) { this.actual = actual; }

        @Override public List<ConnectorSplit> getNextBatch(int maxSize) {
            batches++;
            maximumRequested = Math.max(maximumRequested, maxSize);
            return actual.getNextBatch(maxSize);
        }

        @Override public boolean isFinished() { return actual.isFinished(); }

        @Override public void close() {
            closeCount++;
            actual.close();
        }
    }
}
