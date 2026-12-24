package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.batch.api.page.Page;
import org.pangrova.batch.api.reader.ReadableBatch;
import org.pangrova.common.file.CopyFilePublication;
import org.pangrova.connector.api.clustering.ClusteringMaintenance;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionMaintenanceProvider;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.data.MutationPageSink;
import org.pangrova.connector.api.enums.RowMutationAction;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.data.ConnectorPageSource;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.enums.ClusteringMode;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.metadata.ConnectorIndexCapabilities;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorOutputTableHandle;
import org.pangrova.connector.api.metadata.ConnectorSplit;
import org.pangrova.connector.api.metadata.ConnectorSplitManager;
import org.pangrova.connector.api.metadata.ConnectorSplitSource;
import org.pangrova.connector.api.metadata.Constraint;
import org.pangrova.connector.api.metadata.CopyFilePublicationMetadata;
import org.pangrova.connector.api.metadata.DynamicFilter;
import org.pangrova.connector.api.metadata.HealthCheckResult;
import org.pangrova.connector.api.metadata.SplitPlanningBudget;
import org.pangrova.connector.api.metadata.table.ColumnHandle;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.api.plugin.Connector;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.transaction.ConnectorTransactionHandle;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.OptionalInt;
import java.util.UUID;

/** Connector service calls are executed from the packaged test plugin, not the host classpath. */
final class RuntimeConnectorFixture implements Connector {
    private final Metadata metadata = new Metadata();
    private CommitListener listener;
    private boolean failShutdown;

    RuntimeConnectorFixture(boolean failShutdown) {
        this.failShutdown = failShutdown;
    }

    static void requireOwner() {
        if (Thread.currentThread().getContextClassLoader() != RuntimeConnectorFixture.class.getClassLoader()
                || Thread.currentThread().getContextClassLoader().getResource("plugin-test-resource") == null) {
            throw new IllegalStateException("Wrong runtime plugin owner");
        }
    }

    @Override
    public ConnectorMetadata getMetadata(ConnectorSession session) {
        requireOwner();
        return metadata;
    }

    @Override
    public ConnectorSplitManager getSplitManager() {
        requireOwner();
        return metadata;
    }

    @Override
    public ConnectorPageSourceProvider getPageSourceProvider() {
        requireOwner();
        return (transaction, session, split, table, columns, filter) -> {
            requireOwner();
            if (!(table instanceof Handle)) {
                throw new IllegalStateException("Table handle was changed by the runtime");
            }
            return new Pages();
        };
    }

    @Override
    public ConnectorPageSinkProvider getPageSinkProvider() {
        requireOwner();
        return (transaction, session, output) -> {
            requireOwner();
            return new Sink();
        };
    }

    @Override
    public void registerCommitListener(CommitListener listener) {
        requireOwner();
        this.listener = listener;
    }

    @Override
    public HealthCheckResult healthCheck() {
        requireOwner();
        if (listener != null) {
            listener.onCommit(new CommitEvent("tenant", "catalog", "schema", "table",
                    List.of("file"), List.of(), java.time.Instant.EPOCH, "snapshot",
                    CommitEventType.APPEND, null));
            requireOwner();
        }
        return HealthCheckResult.healthy();
    }

    @Override
    public void shutdown() {
        requireOwner();
        if (failShutdown) {
            failShutdown = false;
            throw new IllegalStateException("fixture shutdown failed");
        }
    }

    private static final class MetadataCompaction implements CompactionMaintenance {
        @Override
        public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity table, CompactionPlan.Budget budget,
                Runnable checkpoint) {
            requireOwner();
            checkpoint.run();
            requireOwner();
            return new CompactionPlan(run, table, new TableVersionToken(table.format(), run.versionBefore()),
                    "1".repeat(64), budget);
        }

        @Override
        public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable checkpoint) {
            requireOwner();
            checkpoint.run();
            requireOwner();
            var scope = new CompactionPlan.Scope("2".repeat(64), "3".repeat(64), OptionalInt.empty());
            var group = new CompactionPlan.Group(cursor.ordinal(), scope,
                    cursor.ordinal() == 0 ? "4".repeat(64) : "5".repeat(64), "file-" + cursor.ordinal(),
                    2, 12, 24);
            Optional<CompactionPlanPage.Cursor> next = cursor.ordinal() == 0
                    ? Optional.of(new CompactionPlanPage.Cursor(cursor.plan(), 1, Optional.of("next")))
                    : Optional.empty();
            return new CompactionPlanPage(cursor, List.of(group), next);
        }

        @Override
        public Optional<PlanPageSource> planPages(CompactionPlan plan, Runnable checkpoint) {
            requireOwner();
            return Optional.of(visitor -> {
                requireOwner();
                var first = nextPage(CompactionPlanPage.Cursor.start(plan), checkpoint);
                visitor.accept(first);
                requireOwner();
                visitor.accept(nextPage(first.next().orElseThrow(), checkpoint));
                requireOwner();
            });
        }

        @Override
        public Optional<PlanPageCursor> openPlanCursor(CompactionPlan plan, Runnable checkpoint) {
            requireOwner();
            checkpoint.run();
            requireOwner();
            return Optional.of(new MetadataPlanCursor(this, CompactionPlanPage.Cursor.start(plan)));
        }

        @Override public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
            requireOwner();
            requireActive.run();
            requireOwner();
            return new CompactionStage.Receipt(attempt.identity(), "6".repeat(64), "fixture-output", 1, 24);
        }

        @Override public boolean settlesDurableNoRewrite() {
            requireOwner();
            return true;
        }

        @Override public void completeNoRewrite(CompactionPlan plan, CompactionPlanPage page, Runnable checkpoint) {
            requireOwner();
            if (!page.cursor().plan().equals(plan) || !page.groups().isEmpty() || page.next().isPresent()) {
                throw new AssertionError("Expected the original empty terminal fixture page");
            }
            checkpoint.run();
            requireOwner();
        }

        @Override public Publication publish(CompactionPlan plan, SettlementSource settlements, Runnable checkpoint) {
            requireOwner();
            checkpoint.run();
            var counts = new long[2];
            settlements.visit(settled -> {
                requireOwner();
                checkpoint.run();
                requireOwner();
                if (!settled.page().cursor().plan().equals(plan)
                        || settled.page().groups().size() != settled.receipts().size()) {
                    throw new AssertionError("Incorrect original fixture settlement");
                }
                for (int index = 0; index < settled.receipts().size(); index++) {
                    var group = settled.page().groups().get(index);
                    var receipt = settled.receipts().get(index);
                    if (receipt.identity().ordinal() != group.ordinal()) {
                        throw new AssertionError("Incorrect original fixture group");
                    }
                    counts[0] += group.inputFiles();
                    counts[1] += receipt.outputFiles();
                }
            });
            requireOwner();
            checkpoint.run();
            requireOwner();
            return new Publication(counts[0], counts[1], false);
        }
    }

    private static final class MetadataPlanCursor implements CompactionMaintenance.PlanPageCursor {
        private final MetadataCompaction maintenance;
        private CompactionPlanPage.Cursor cursor;

        private MetadataPlanCursor(MetadataCompaction maintenance, CompactionPlanPage.Cursor cursor) {
            this.maintenance = maintenance;
            this.cursor = cursor;
        }

        @Override public CompactionPlanPage next(Runnable checkpoint) {
            requireOwner();
            var page = maintenance.nextPage(cursor, checkpoint);
            cursor = page.next().orElse(null);
            return page;
        }

        @Override public void close() {
            requireOwner();
            cursor = null;
        }
    }

    private static final class MetadataClustering implements ClusteringMaintenance {
        @Override public void setOrder(List<String> columns, ClusteringMode mode, Runnable checkpoint) {
            requireOwner();
            checkpoint.run();
            requireOwner();
        }

        @Override public Status status() {
            requireOwner();
            return new Status(List.of("id"), ClusteringMode.LINEAR, 2, 1);
        }

        @Override public String revision() {
            requireOwner();
            return "revision";
        }

        @Override
        public OptionalLong rewrite(UUID runId, String revision, StageDispatcher dispatcher, Runnable checkpoint) {
            requireOwner();
            checkpoint.run();
            var staged = dispatcher.stage(revision, () -> {
                // The dispatcher returns to the format if it invokes this format-owned checkpoint.
                requireOwner();
                checkpoint.run();
                requireOwner();
            });
            requireOwner();
            checkpoint.run();
            requireOwner();
            return OptionalLong.of(staged.files().size());
        }

        @Override public List<String> stage(String revision, UUID attemptId, Runnable checkpoint) {
            requireOwner();
            checkpoint.run();
            requireOwner();
            return List.of("file-1", "file-2");
        }

        @Override public Recovery reconcile(UUID runId, String revision, Runnable checkpoint) {
            requireOwner();
            checkpoint.run();
            requireOwner();
            return new Recovery(OptionalLong.of(2), false);
        }
    }

    private record Handle() implements ConnectorTableHandle {
    }

    private static final class Metadata implements ConnectorMetadata, ConnectorSplitManager,
            CopyFilePublicationMetadata, CompactionMaintenanceProvider {
        @Override
        public Optional<ClusteringMaintenance> clusteringMaintenance(ConnectorSession session,
                ConnectorTableHandle table) {
            requireOwner();
            return Optional.of(new MetadataClustering());
        }

        @Override
        public Optional<CompactionMaintenance> compactionMaintenance(ConnectorSession session,
                ConnectorTableHandle table, ConnectorMaintenanceRun run) {
            requireOwner();
            if (!(table instanceof Handle)) throw new IllegalArgumentException("Unexpected compaction table");
            return Optional.of(new MetadataCompaction());
        }

        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName table) {
            requireOwner();
            return new Handle();
        }

        @Override
        public ConnectorReadDiscovery discoverRead(ConnectorSession session, SchemaTableName table) {
            var ordinary = ConnectorMetadata.super.discoverRead(session, table);
            if (!"external".equals(table.table())) return ordinary;
            var key = new QualifiedTableName("runtime", table.schema(), table.table());
            return new ConnectorReadDiscovery(this, ordinary.handle(), (caller, selector, check) -> {
                throw new AssertionError("Unexpected ordinary binding");
            }, (kind, ref) -> {
                throw new AssertionError("Unexpected external reference lookup");
            }, Optional.of((caller, selector, authorize, check) -> {
                requireOwner();
                authorize.require(caller, key);
                requireOwner();
                return ordinary.binder().bind(caller, selector, check);
            }));
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            requireOwner();
            if (!(table instanceof Handle)) {
                throw new IllegalArgumentException("plugin metadata failure");
            }
            return new ConnectorTableMetadata(new SchemaTableName("schema", "table"), List.of(), List.of(), Map.of());
        }

        @Override
        public Map<String, ColumnHandle> getColumnHandles(ConnectorSession session, ConnectorTableHandle table) {
            requireOwner();
            return Map.of();
        }

        @Override
        public TableStatistics getTableStatistics(ConnectorSession session, ConnectorTableHandle table) {
            requireOwner();
            return new TableStatistics(3, 12);
        }

        @Override
        public List<String> listSchemaNames(ConnectorSession session) {
            requireOwner();
            return List.of("schema");
        }

        @Override
        public List<SchemaTableName> listTables(ConnectorSession session, Optional<String> schemaName) {
            requireOwner();
            return List.of(new SchemaTableName("schema", "table"));
        }

        @Override
        public void createSchema(ConnectorSession session, String name, Map<String, String> properties) {
            requireOwner();
        }

        @Override
        public Optional<Map<String, String>> schemaProperties(ConnectorSession session, String name) {
            requireOwner();
            return Optional.of(Map.of());
        }

        @Override
        public OptionalLong resolveRefSnapshotId(ConnectorSession session, SchemaTableName table,
                String type, String name) {
            requireOwner();
            return OptionalLong.of(17);
        }

        @Override
        public Optional<ConnectorIndexCapabilities> getIndexSupport() {
            requireOwner();
            return Optional.of(new ReaderSupport());
        }

        @Override
        public Optional<ConnectorIndexCapabilities> getScopedIndexSupport(ConnectorSession session) {
            requireOwner();
            return Optional.of(new ReaderSupport());
        }

        @Override
        public Optional<FileSystemAccessor> getFileSystemAccessor() {
            requireOwner();
            return Optional.of(new Accessor());
        }

        @Override
        public Optional<NativeIndexEvaluator> getNativeIndexEvaluator() {
            requireOwner();
            return Optional.of((path, predicates, capabilities) -> {
                requireOwner();
                return IndexEvalResult.UNKNOWN;
            });
        }

        @Override
        public CopyFilePublication confirmCopyFilePublication(ConnectorSession session,
                ConnectorOutputTableHandle output, DistributedWriteCommitContext context) {
            requireOwner();
            throw new UnsupportedOperationException("fixture publication");
        }

        @Override
        public ConnectorSplitSource getSplits(ConnectorTransactionHandle transaction, ConnectorSession session,
                ConnectorTableHandle table, DynamicFilter filter, Constraint constraint) {
            requireOwner();
            return new Splits();
        }

        @Override
        public ConnectorSplitSource getBoundSplits(ConnectorTransactionHandle transaction,
                ConnectorSession session, ConnectorMetadata boundMetadata, ConnectorReadSelection binding,
                DynamicFilter filter, Constraint constraint, SplitPlanningBudget budget) {
            requireOwner();
            if (boundMetadata != this) {
                throw new IllegalArgumentException("Wrong catalog metadata");
            }
            return new Splits();
        }
    }

    private static final class ReaderSupport implements ConnectorIndexCapabilities {
        @Override
        public Optional<ColumnValueReader> getColumnValueReader(ConnectorReadSelection source,
                List<SnapshotDataFile> files) {
            requireOwner();
            return Optional.of(new Reader());
        }
    }

    private static final class Reader implements ColumnValueReader {
        @Override
        public RowCursor readColumns(String path, List<String> columns) {
            requireOwner();
            return new Cursor(path.equals("retry-cursor"));
        }

        @Override public void close() { requireOwner(); }
    }

    private static final class Cursor implements ColumnValueReader.RowCursor {
        private boolean closed;
        private boolean failClose;

        Cursor(boolean failClose) { this.failClose = failClose; }

        @Override public boolean isDrained() { requireOwner(); return closed; }
        @Override public boolean hasNext() { requireOwner(); return false; }
        @Override public List<Comparable<?>> next() {
            requireOwner();
            throw new java.util.NoSuchElementException();
        }
        @Override
        public void close() throws IOException {
            requireOwner();
            if (failClose) {
                failClose = false;
                throw new IOException("fixture cursor close failed");
            }
            closed = true;
        }
    }

    private static final class Splits implements ConnectorSplitSource {
        @Override public List<ConnectorSplit> getNextBatch(int count) { requireOwner(); return List.of(); }
        @Override public boolean isFinished() { requireOwner(); return true; }
        @Override public void close() { requireOwner(); }
    }

    private static final class Pages implements ConnectorPageSource {
        @Override public boolean isFinished() { requireOwner(); return true; }
        @Override public void close() { requireOwner(); }
    }

    private static final class Accessor implements FileSystemAccessor {
        @Override public InputStream openInputStream(String path) { requireOwner(); return new Input(path.equals("retry-close")); }
        @Override public OutputStream openOutputStream(String path) { requireOwner(); return new Output(); }
        @Override public void deleteFile(String path) { requireOwner(); }

        @Override
        public boolean exists(String path) throws IOException {
            requireOwner();
            if (path.equals("unavailable")) {
                throw new IOException("fixture IO failure");
            }
            return true;
        }

        @Override public long fileSize(String path) { requireOwner(); return 1; }
        @Override public List<String> listFiles(String directory) { requireOwner(); return List.of("file"); }
        @Override public void close() { requireOwner(); }
    }

    private static final class Input extends ByteArrayInputStream {
        private boolean failClose;

        Input(boolean failClose) {
            super(new byte[] {2});
            this.failClose = failClose;
        }

        @Override public synchronized byte[] readAllBytes() { requireOwner(); return super.readAllBytes(); }
        @Override public synchronized int available() { requireOwner(); return super.available(); }
        @Override
        public void close() throws IOException {
            requireOwner();
            if (failClose) {
                failClose = false;
                throw new IOException("fixture close failed");
            }
            super.close();
        }
    }

    private static final class Output extends ByteArrayOutputStream {
        @Override public void write(byte[] bytes) throws IOException { requireOwner(); super.write(bytes); }
        @Override public void flush() throws IOException { requireOwner(); super.flush(); }
        @Override public void close() throws IOException { requireOwner(); super.close(); }
    }

    private static final class Sink implements MutationPageSink {
        private byte[] metadata = {1};

        @Override public void appendPage(Page page) { requireOwner(); }

        @Override
        public void appendMutationBatch(ReadableBatch rows, java.util.function.IntFunction<RowMutationAction> actions) {
            requireOwner();
            metadata = new byte[rows.rowCount()];
            for (int row = 0; row < rows.rowCount(); row++) {
                requireOwner();
                if (!rows.columns().equals(List.of("id")) || rows.value(row, 0) == null) {
                    throw new IllegalStateException("Expected the original projected row batch");
                }
                metadata[row] = (byte) actions.apply(row).code();
                requireOwner();
            }
        }

        @Override public byte[] finishWithMetadata() { requireOwner(); return metadata.clone(); }
        @Override public void abort() { requireOwner(); }
        @Override public void close() { requireOwner(); }
    }
}
