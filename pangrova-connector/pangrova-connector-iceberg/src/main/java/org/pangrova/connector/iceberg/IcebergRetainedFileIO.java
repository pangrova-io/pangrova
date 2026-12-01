package org.pangrova.connector.iceberg;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;

import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.util.Map;
import java.util.Objects;

/** Private, retained-only local Iceberg SDK view. No current-object, write, delete or public catalog route. */
final class IcebergRetainedFileIO implements FileIO, IcebergExactInputFile.LeaseSource {
    @Serial
    private static final long serialVersionUID = 1L;

    private final transient ObjectLocation location;
    private final transient ObjectStoreAccessorProvider owner;
    private final transient ObjectStoreAccessor accessor;
    private final transient Map<String, ExactObjectRevision> members;
    private final transient IcebergExactObjectScope scope;
    private final transient int windowBytes;
    private final transient int maxStreams;
    private transient int active;
    private transient boolean draining;
    private transient boolean retired;
    private transient Throwable closeFailure;

    /** Transfers a dedicated provider owner even when validating the frozen receipt view fails. */
    static IcebergRetainedFileIO open(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner,
            Map<String, ExactObjectRevision> members, int windowBytes, int maxStreams) {
        Objects.requireNonNull(owner, "owner");
        try {
            return new IcebergRetainedFileIO(warehouse, location, owner, members, windowBytes, maxStreams);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    private IcebergRetainedFileIO(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner,
            Map<String, ExactObjectRevision> members, int windowBytes, int maxStreams) {
        this.location = Objects.requireNonNull(location, "location");
        this.owner = owner;
        scope = new IcebergExactObjectScope(warehouse, location, owner);
        IcebergExactInputFile.requireLimits(windowBytes, maxStreams);
        this.windowBytes = windowBytes;
        this.maxStreams = maxStreams;
        this.members = Map.copyOf(members);
        if (this.members.isEmpty()) {
            throw new IllegalArgumentException("Retained Iceberg view has no admitted objects");
        }
        for (var member : this.members.entrySet()) {
            scope.require(member.getKey(), member.getValue());
        }
        accessor = owner.accessor(location.profile());
        if (accessor.storageType() != owner.storageType() || !accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Retained Iceberg view requires exact historical reads");
        }
    }

    private synchronized void requireOpen() {
        if (draining) throw new IllegalStateException("Retained Iceberg view is closed or draining");
    }

    @Override
    public synchronized IcebergExactInputFile.Lease retainRead() {
        requireOpen();
        if (active == maxStreams) throw new IllegalStateException("Retained Iceberg view stream limit reached");
        var lease = new Lease();
        active++;
        return lease;
    }

    private final class Lease implements IcebergExactInputFile.Lease {
        private boolean released;

        @Override
        public void close() {
            synchronized (IcebergRetainedFileIO.this) {
                if (!released) {
                    released = true;
                    active--;
                }
            }
        }
    }

    @Override
    public InputFile newInputFile(String path) {
        requireOpen();
        String relative = scope.relative(path);
        var revision = members.get(path);
        if (revision == null) throw new IllegalArgumentException("Iceberg file is outside the retained object set");
        return new IcebergExactInputFile(path, relative, revision, location, accessor, windowBytes, this);
    }

    @Override
    public InputFile newInputFile(String path, long length) {
        var file = newInputFile(path);
        if (file.getLength() != length) throw new IllegalArgumentException("Iceberg retained file length differs");
        return file;
    }

    @Override
    public OutputFile newOutputFile(String path) {
        throw new UnsupportedOperationException("Retained Iceberg view is read-only");
    }
    @Override
    public void deleteFile(String path) {
        throw new UnsupportedOperationException("Retained Iceberg view cannot delete");
    }
    @Override
    public void initialize(Map<String, String> ignored) {
        throw new UnsupportedOperationException("Retained Iceberg authority cannot be replaced");
    }

    @Override
    public Map<String, String> properties() {
        // Iceberg's SDK manifest cache is keyed by path and may buffer the entire
        // file. This retained view must preserve exact generation/window scope.
        return Map.of(CatalogProperties.IO_MANIFEST_CACHE_ENABLED, "false");
    }

    @Override
    public synchronized void close() {
        draining = true;
        if (active != 0) throw new IllegalStateException("Retained Iceberg stream owners have not drained");
        if (!retired) {
            retired = true;
            try {
                owner.close();
            } catch (RuntimeException | Error failure) {
                closeFailure = failure;
                throw failure;
            }
        } else if (closeFailure != null) {
            throw new IllegalStateException("Retained Iceberg provider cleanup failed", closeFailure);
        }
    }

    @Serial
    private void writeObject(ObjectOutputStream ignored) throws IOException {
        throw new NotSerializableException("Retained Iceberg transport authority is local only");
    }

    @Serial
    private void readObject(ObjectInputStream ignored) throws IOException {
        throw new InvalidObjectException("Retained Iceberg transport authority is local only");
    }
}
