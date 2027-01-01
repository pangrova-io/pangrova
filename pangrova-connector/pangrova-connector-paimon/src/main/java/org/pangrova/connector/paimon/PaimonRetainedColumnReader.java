package org.pangrova.connector.paimon;

import org.apache.paimon.fs.Path;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTableFactory;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.connector.api.index.ColumnValueReader;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.paimon.PaimonRetainedFileScan.ScalarFile;
import org.pangrova.connector.paimon.fs.PaimonColumnValueReader;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.PaimonServingCatalog;
import org.pangrova.protocol.catalog.PaimonServingCatalog.Selected;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.function.Supplier;

/** Each borrowed build cursor owns its exact FileIO and a temporary hold independent of the durable index pin. */
final class PaimonRetainedColumnReader implements ColumnValueReader {
    private final ConnectorSession session;
    private final PaimonServingCatalog host;
    private final Selected selected;
    private final ObjectLocation location;
    private final Supplier<ObjectStoreAccessorProvider> stores;
    private final Map<String, ScalarFile> files;
    private volatile boolean closed;

    PaimonRetainedColumnReader(ConnectorSession session, PaimonServingCatalog host, Selected selected,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores, Map<String, ScalarFile> files) {
        this.session = java.util.Objects.requireNonNull(session);
        this.host = host;
        this.selected = selected;
        this.location = location;
        this.stores = stores;
        this.files = files;
    }

    @Override public RowCursor readColumns(String dataFilePath, List<String> columns) throws IOException {
        if (closed) throw new IllegalStateException("Closed Paimon index reader");
        var file = files.get(dataFilePath);
        if (file == null) throw new IllegalArgumentException("Unselected Paimon index file");
        var publication = selected.publication();
        var scope = publication.root().scope();
        PaimonCatalogAppendSession.requireRetainedRoute(scope, location);
        var inventory = new PaimonRetainedObjects(scope, Map.of(dataFilePath, file.original()));
        var owner = new SnapshotPinOwner(UUID.randomUUID().toString(), 0, "scalar-file");
        PaimonRetainedScalarIndex.checkInterrupted();
        host.pin(session, publication, owner);
        var cursor = new Cursor(owner, file.file().rowCount());
        try {
            cursor.checkpoint();
            var provider = stores.get();
            try {
                cursor.io = PaimonSharedObjectFileIO.retained(scope.tableRoot(), location, provider, inventory,
                        PaimonRetainedScalarIndex::checkInterrupted);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, provider);
                throw failure;
            }
            var schema = TableSchema.fromJson(selected.seed().json());
            var table = FileStoreTableFactory.create(cursor.io, new Path(scope.tableRoot()), schema);
            cursor.rows = PaimonColumnValueReader.openCursor(table, file.split(), columns, cursor::checkpoint);
            return cursor;
        } catch (IOException | RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, cursor);
            throw failure;
        }
    }

    @Override public void close() {
        closed = true;
    }

    private final class Cursor implements RowCursor {
        private final SnapshotPinOwner owner;
        private PaimonSharedObjectFileIO io;
        private RowCursor rows;
        private boolean released;
        private long remaining;

        Cursor(SnapshotPinOwner owner, long remaining) {
            this.owner = owner;
            this.remaining = remaining;
        }

        private void checkpoint() {
            PaimonRetainedScalarIndex.checkInterrupted();
            host.validate(session, selected.publication(), owner);
        }

        @Override public boolean hasNext() {
            if (released) return false;
            try {
                PaimonRetainedScalarIndex.checkInterrupted();
                if (rows.hasNext() != (remaining > 0)) {
                    throw new IllegalStateException("Paimon index file row count differs from its accepted manifest");
                }
                if (remaining > 0) return true;
                checkpoint();
                close();
            } catch (IOException failure) {
                throw new java.io.UncheckedIOException("Cannot drain Paimon index file", failure);
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeOnFailure(failure, this);
                throw failure;
            }
            return false;
        }

        @Override public List<Comparable<?>> next() {
            if (!hasNext()) throw new java.util.NoSuchElementException();
            var row = rows.next();
            remaining--;
            return row;
        }

        @Override public boolean isDrained() {
            return released;
        }

        @Override public void close() throws IOException {
            if (released) return;
            if (rows != null) {
                rows.close();
                if (!rows.isDrained()) throw new IOException("Paimon index cursor did not drain");
            }
            if (io != null) io.close();
            host.revoke(session, selected.publication(), owner);
            released = true;
        }
    }
}
