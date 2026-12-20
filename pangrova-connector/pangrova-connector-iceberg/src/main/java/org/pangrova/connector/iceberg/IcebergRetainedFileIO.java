package org.pangrova.connector.iceberg;

import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.io.InputFile;
import org.apache.iceberg.io.OutputFile;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;

import java.io.IOException;
import java.io.InvalidObjectException;
import java.io.NotSerializableException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serial;
import java.util.Map;
import java.util.LinkedHashMap;
import java.util.Objects;

/** Private, retained-only local Iceberg SDK view. No current-object, write, delete or public catalog route. */
final class IcebergRetainedFileIO implements IcebergOriginalFileIO, IcebergExactInputFile.LeaseSource {
    @Serial
    private static final long serialVersionUID = 1L;

    private final transient ObjectLocation location;
    private final transient ObjectStoreAccessorProvider owner;
    private final transient ObjectStoreAccessor accessor;
    private static final int MAX_PLANNING_RECEIPTS = 64;
    private static final float PLANNING_CACHE_LOAD_FACTOR = 0.75f;
    private final transient Map<String, ExactObjectRevision> members;
    private final transient IcebergCompactionAdmission.MetadataMembers metadataMembers;
    private final transient LinkedHashMap<String, ExactObjectRevision> metadataCache;
    private final transient IcebergExactObjectScope scope;
    private final transient int windowBytes;
    private final transient int maxStreams;
    private final transient Runnable readCheckpoint;
    private transient int active;
    private transient boolean draining;
    private transient boolean retired;
    private transient Throwable closeFailure;

    /** Transfers a dedicated provider owner even when validating the frozen receipt view fails. */
    static IcebergRetainedFileIO open(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner,
            Map<String, ExactObjectRevision> members, int windowBytes, int maxStreams) {
        return open(warehouse, location, owner, members, windowBytes, maxStreams, () -> {});
    }

    static IcebergRetainedFileIO open(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner,
            Map<String, ExactObjectRevision> members, int windowBytes, int maxStreams, Runnable readCheckpoint) {
        Objects.requireNonNull(owner, "owner");
        try {
            return new IcebergRetainedFileIO(warehouse, location, owner, members, null, windowBytes, maxStreams,
                    readCheckpoint);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    /** The official SDK metadata traversal uses the original retained membership point owner. */
    static IcebergRetainedFileIO openPlanning(String warehouse, ObjectLocation location,
            ObjectStoreAccessorProvider owner, IcebergCompactionAdmission.MetadataMembers metadataMembers,
            int windowBytes, int maxStreams) {
        return openPlanning(warehouse, location, owner, metadataMembers, windowBytes, maxStreams, () -> {});
    }

    static IcebergRetainedFileIO openPlanning(String warehouse, ObjectLocation location,
            ObjectStoreAccessorProvider owner, IcebergCompactionAdmission.MetadataMembers metadataMembers,
            int windowBytes, int maxStreams, Runnable readCheckpoint) {
        Objects.requireNonNull(owner, "owner");
        try {
            return new IcebergRetainedFileIO(warehouse, location, owner, Map.of(),
                    Objects.requireNonNull(metadataMembers), windowBytes, maxStreams, readCheckpoint);
        } catch (RuntimeException | Error failure) {
            ResourceCloser.closeOnFailure(failure, owner);
            throw failure;
        }
    }

    private IcebergRetainedFileIO(String warehouse, ObjectLocation location, ObjectStoreAccessorProvider owner,
            Map<String, ExactObjectRevision> members, IcebergCompactionAdmission.MetadataMembers metadataMembers,
            int windowBytes, int maxStreams, Runnable readCheckpoint) {
        this.readCheckpoint = Objects.requireNonNull(readCheckpoint);
        this.location = Objects.requireNonNull(location, "location");
        this.owner = owner;
        scope = new IcebergExactObjectScope(warehouse, location, owner);
        IcebergExactInputFile.requireLimits(windowBytes, maxStreams);
        this.windowBytes = windowBytes;
        this.maxStreams = maxStreams;
        this.members = Map.copyOf(members);
        this.metadataMembers = metadataMembers;
        this.metadataCache = metadataMembers == null ? null : new LinkedHashMap<>(MAX_PLANNING_RECEIPTS,
                PLANNING_CACHE_LOAD_FACTOR, true);
        if (this.members.isEmpty() == (metadataMembers == null)) {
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

    /** Compare only the original admitted provider revisions; neither a HEAD nor a new listing. */
    synchronized void requireRetainedMembers(CatalogWriteObjectReservation.Plan plan,
            Map<String, CatalogObjectMembership.Receipt> expected) {
        requireOpen();
        if (metadataMembers != null || expected.size() != members.size()) {
            throw new IllegalArgumentException("Iceberg retained view differs from the original membership");
        }
        for (var entry : expected.entrySet()) {
            var original = members.get(entry.getKey());
            var receipt = entry.getValue();
            if (original == null || original.provider() != plan.provider()
                    || !entry.getKey().equals(receipt.uri())
                    || !new CatalogObjectMembership.ExactReceipt(receipt.uri(), original, receipt.sha256())
                            .toMembershipReceipt(plan.scope()).equals(receipt)) {
                throw new IllegalArgumentException("Iceberg retained view differs from the original receipt");
            }
        }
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
        var revision = metadataMembers == null ? members.get(path) : planningMember(path, relative);
        if (revision == null) throw new IllegalArgumentException("Iceberg file is outside the retained object set");
        return new IcebergExactInputFile(path, relative, revision, location, accessor, windowBytes, this,
                readCheckpoint);
    }

    private ExactObjectRevision planningMember(String path, String relative) {
        if (!relative.startsWith("metadata/") || relative.length() <= "metadata/".length()) {
            throw new IllegalArgumentException("Iceberg planning may only read original retained metadata");
        }
        synchronized (this) {
            requireOpen();
            var cached = metadataCache.get(path);
            if (cached != null) return cached;
        }
        // A point lookup shares the same bounded read resource owner and must leave before close.
        try (var lookup = retainRead()) {
            var receipt = Objects.requireNonNull(metadataMembers.require(path));
            if (!path.equals(receipt.uri()) || !location.revisionScopeSha256().equals(receipt.namespaceId())) {
                throw new IllegalStateException("Iceberg planning member differs from its original retained URI");
            }
            var revision = location.exactRevision(relative, receipt.version(), receipt.bytes());
            scope.require(path, revision);
            synchronized (this) {
                requireOpen();
                metadataCache.put(path, revision);
                if (metadataCache.size() > MAX_PLANNING_RECEIPTS) {
                    var oldest = metadataCache.keySet().iterator();
                    oldest.next();
                    oldest.remove();
                }
            }
            return revision;
        }
    }

    /** Pin the exact receipt from the accepted publication, not only its path and size. */
    synchronized void requireRevision(String path, ExactObjectRevision revision) {
        requireOpen();
        if (metadataMembers != null || !revision.equals(members.get(path))) {
            throw new IllegalArgumentException("Iceberg dependency disagrees with the admitted file revision");
        }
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
            if (metadataCache != null) metadataCache.clear();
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
