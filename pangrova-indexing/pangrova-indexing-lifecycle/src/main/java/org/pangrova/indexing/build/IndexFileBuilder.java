package org.pangrova.indexing.build;

import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntent;
import org.pangrova.persistence.indexing.api.build.ScalarArtifactIntents;

import java.io.Closeable;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.function.BooleanSupplier;
import org.pangrova.indexing.storage.IndexStorageLayout;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.FileSystemAccessor;
import org.pangrova.indexing.api.descriptor.IndexDescriptor;
import org.pangrova.indexing.api.strategy.IndexStrategyProvider;
import org.pangrova.indexing.api.data.IndexData;

final class IndexFileBuilder {
    private final IndexBuildContext context;
    private final IndexStorageLayout layout;
    private final ScalarArtifactIntents artifactIntents;

    IndexFileBuilder(IndexBuildContext context, ScalarArtifactIntents artifactIntents) {
        this.context = context;
        this.artifactIntents = artifactIntents;
        this.layout = new IndexStorageLayout(context.config().baseIndexPath());
    }

    BuildFileMapping build(
            IndexDescriptor descriptor,
            UUID attemptId,
            long sequenceNum,
            DataFileInfo file,
            FileSystemAccessor fileSystemAccessor,
            ColumnValueReader reader,
            BooleanSupplier cancelled,
            ReadDrain readDrain)
            throws IOException {
        return build(descriptor, attemptId, sequenceNum, file, fileSystemAccessor, reader, cancelled, readDrain, null);
    }

    BuildFileMapping build(IndexDescriptor descriptor, UUID attemptId, long sequenceNum, DataFileInfo file,
            FileSystemAccessor fileSystemAccessor, ColumnValueReader reader, BooleanSupplier cancelled,
            ReadDrain readDrain, ScalarBuildPublication.Attempt owner) throws IOException {
        requireActive(cancelled);
        IndexStrategyProvider provider = context.engineRegistry().getProvider(descriptor.indexType());
        CountingRows rows = null;
        ColumnValueReader.RowCursor acquired = null;
        IndexData data;
        Throwable failure = null;
        boolean drained = false;
        if (owner != null) owner.heartbeat();
        readDrain.begin();
        try {
            acquired = Objects.requireNonNull(
                    reader.readColumns(file.filePath(), descriptor.columnNames()), "source cursor");
            try (var source = readDrain.trackClose(acquired)) {
                rows = new CountingRows(acquired, cancelled);
                try {
                    requireActive(cancelled);
                    data = provider.build(rows, descriptor.properties());
                    if (owner != null || context.snapshotPinProvider() instanceof ScalarSnapshotPinLifecycle) {
                        rows.requireExhausted();
                        if (rows.count() != file.rowCount()) {
                            throw new IllegalStateException("Scalar source row count differs from its manifest: "
                                    + file.filePath());
                        }
                    }
                } finally {
                    // Seal the non-owning strategy iterator before closing its source.
                    rows.seal();
                }
            }
        } catch (IOException | RuntimeException | Error sourceFailure) {
            failure = sourceFailure;
            throw sourceFailure;
        } finally {
            try {
                drained = positiveDrain(acquired, rows, failure);
            } finally {
                readDrain.finish(drained);
            }
        }
        if (!drained) {
            throw new IllegalStateException("Scalar source cursor did not prove drain");
        }
        requireActive(cancelled);
        var prepared = context.serializer().prepare(data);
        requireActive(cancelled);
        String indexFilePath = layout.indexFilePath(descriptor, attemptId, file.filePath());
        var artifact = new ScalarArtifactIntent(descriptor.indexId(), descriptor.generation(),
                attemptId.toString(), file.filePath(), indexFilePath);
        if (owner != null) {
            owner.reserve(file.filePath(), indexFilePath, sequenceNum);
        } else if (artifactIntents != null) {
            artifactIntents.beginScalarArtifactWrite(artifact);
        }
        // A failed or uncertain storage close deliberately leaves WRITING evidence.
        var written = context.storageManager().writeIndex(fileSystemAccessor, indexFilePath, prepared);
        var mapping = new BuildFileMapping(
                attemptId,
                sequenceNum,
                descriptor.indexId(),
                file.filePath(),
                indexFilePath,
                rows.count(),
                written.sizeBytes(),
                written.checksum());
        if (owner != null) {
            owner.seal(mapping);
        } else if (artifactIntents != null) {
            artifactIntents.markScalarArtifactDrained(artifact);
        }
        return mapping;
    }

    private static boolean positiveDrain(ColumnValueReader.RowCursor cursor, CountingRows rows, Throwable primary) {
        if (cursor == null || rows == null || rows.readFailed()) return false;
        try {
            return cursor.isDrained();
        } catch (RuntimeException | Error failure) {
            if (primary == null) throw failure;
            if (failure != primary) primary.addSuppressed(failure);
            return false;
        }
    }

    /** Sequential attempt-local source proof; an uncertain file can never be cleared by a later file. */
    static final class ReadDrain {
        private boolean pending;
        private boolean unknown;

        void begin() {
            unknown |= pending;
            pending = true;
        }

        // A positive isDrained() cannot override a failed close, even if the
        // close exception was suppressed by an earlier strategy failure.
        Closeable trackClose(ColumnValueReader.RowCursor cursor) {
            return () -> {
                cursor.close();
                pending = false;
            };
        }

        void finish(boolean drained) {
            unknown |= pending || !drained;
            pending = false;
        }

        boolean proven() {
            return !pending && !unknown;
        }
    }

    private static void requireActive(BooleanSupplier cancelled) {
        if (cancelled.getAsBoolean()) {
            throw new CancellationException("Index build was cancelled");
        }
    }

    private static final class CountingRows implements Iterator<List<Comparable<?>>> {
        private final Iterator<List<Comparable<?>>> delegate;
        private final BooleanSupplier cancelled;
        private long count;
        private boolean exhausted;
        private boolean sealed;
        private boolean readFailed;

        private CountingRows(Iterator<List<Comparable<?>>> delegate, BooleanSupplier cancelled) {
            this.delegate = delegate;
            this.cancelled = cancelled;
        }

        @Override
        public synchronized boolean hasNext() {
            requireUnsealed();
            requireActive(cancelled);
            if (!exhausted) {
                try {
                    exhausted = !delegate.hasNext();
                } catch (RuntimeException | Error failure) {
                    readFailed = true;
                    throw failure;
                }
            }
            return !exhausted;
        }

        @Override
        public synchronized List<Comparable<?>> next() {
            if (!hasNext()) {
                throw new NoSuchElementException("No more rows in data file");
            }
            count++;
            try {
                return delegate.next();
            } catch (RuntimeException | Error failure) {
                readFailed = true;
                throw failure;
            }
        }

        private synchronized void requireExhausted() {
            if (hasNext()) {
                throw new IllegalStateException("Scalar index strategy did not consume its complete source");
            }
        }

        private synchronized void seal() {
            sealed = true;
        }

        private void requireUnsealed() {
            if (sealed) {
                throw new IllegalStateException("Scalar source cursor has been sealed");
            }
        }

        private synchronized boolean readFailed() {
            return readFailed;
        }

        private synchronized long count() {
            return count;
        }
    }
}
