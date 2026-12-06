package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.batch.api.page.Page;
import org.pangrova.common.file.CopyFilePublication;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.data.ConnectorPageSink;
import org.pangrova.connector.api.data.ConnectorPageSinkProvider;
import org.pangrova.connector.api.data.ConnectorPageSource;
import org.pangrova.connector.api.data.ConnectorPageSourceProvider;
import org.pangrova.connector.api.enums.IndexEvalResult;
import org.pangrova.connector.api.index.NativeIndexEvaluator;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.ConnectorIndexCapabilities;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.pangrova.connector.api.index.CommitEvent;
import org.pangrova.connector.api.index.CommitListener;
import org.pangrova.connector.api.enums.CommitEventType;
import org.pangrova.connector.api.index.FileSystemAccessor;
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
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableStatistics;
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

    private record Handle() implements ConnectorTableHandle {
    }

    private static final class Metadata implements ConnectorMetadata, ConnectorSplitManager,
            CopyFilePublicationMetadata {
        @Override
        public ConnectorTableHandle getTableHandle(ConnectorSession session, SchemaTableName table) {
            requireOwner();
            return new Handle();
        }

        @Override
        public ConnectorTableMetadata getTableMetadata(ConnectorSession session, ConnectorTableHandle table) {
            requireOwner();
            if (!(table instanceof Handle)) {
                throw new IllegalArgumentException("plugin metadata failure");
            }
            return new ConnectorTableMetadata(new SchemaTableName("schema", "table"), List.of(), Map.of());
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

    private static final class Sink implements ConnectorPageSink {
        @Override public void appendPage(Page page) { requireOwner(); }
        @Override public byte[] finishWithMetadata() { requireOwner(); return new byte[] {1}; }
        @Override public void abort() { requireOwner(); }
        @Override public void close() { requireOwner(); }
    }
}
