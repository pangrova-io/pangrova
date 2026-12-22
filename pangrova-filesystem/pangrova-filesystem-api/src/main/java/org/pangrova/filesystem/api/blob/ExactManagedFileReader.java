package org.pangrova.filesystem.api.blob;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ExactReadDrain;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.function.LongConsumer;
import java.util.function.Supplier;

/**
 * Synchronous bounded managed FILE reader. The host retains the qualified provider owner and a
 * separate current reader authorization/budget; neither a locator nor an earlier write grants read access.
 */
@Internal
public final class ExactManagedFileReader {
    private final ExactManagedFileReference reference;
    private final ManagedFileRevision admitted;
    private final ManagedFileCapabilityKeyring keys;
    private final Supplier<ManagedFileRevision> authority;
    private final ObjectLocation location;
    private final ObjectStoreAccessor accessor;
    private final LongConsumer reserveRead;
    private final Runnable checkpoint;
    private final ExactReadDrain drain;

    private ExactManagedFileReader(ExactManagedFileReference reference, ManagedFileRevision admitted,
            ManagedFileCapabilityKeyring keys, Supplier<ManagedFileRevision> authority, ObjectLocation location,
            ObjectStoreAccessor accessor, LongConsumer reserveRead, Runnable checkpoint, ExactReadDrain drain) {
        this.reference = reference;
        this.admitted = admitted;
        this.keys = keys;
        this.authority = authority;
        this.location = location;
        this.accessor = accessor;
        this.reserveRead = reserveRead;
        this.checkpoint = checkpoint;
        this.drain = drain;
    }

    /**
     * Verifies the current selected authority and its exact reserved version before any body read.
     * The supplied accessor is borrowed from the host; all range I/O joins before a method returns.
     */
    public static ExactManagedFileReader open(ExactManagedFileReference reference, ManagedFileCapabilityKeyring keys,
            Supplier<ManagedFileRevision> authority, ObjectLocation location, ObjectStoreAccessor accessor,
            LongConsumer reserveRead, Runnable checkpoint) {
        return open(reference, keys, authority, location, accessor, reserveRead, checkpoint, null);
    }

    /** Tracks only the original provider's physical read operations for the owning task. */
    public static ExactManagedFileReader open(ExactManagedFileReference reference, ManagedFileCapabilityKeyring keys,
            Supplier<ManagedFileRevision> authority, ObjectLocation location, ObjectStoreAccessor accessor,
            LongConsumer reserveRead, Runnable checkpoint, ExactReadDrain drain) {
        Objects.requireNonNull(reference);
        Objects.requireNonNull(keys);
        Objects.requireNonNull(authority);
        Objects.requireNonNull(location);
        Objects.requireNonNull(accessor);
        Objects.requireNonNull(reserveRead);
        Objects.requireNonNull(checkpoint);
        checkpoint.run();
        var admitted = Objects.requireNonNull(authority.get(), "Current managed FILE authority");
        keys.requireExactReference(reference, admitted);
        var reader = new ExactManagedFileReader(reference, admitted, keys, authority, location,
                accessor, reserveRead, checkpoint, drain);
        reader.requireHistoricalMetadata();
        reader.requireCurrent();
        return reader;
    }

    public long sizeBytes() { return admitted.object().size(); }

    private void requireHistoricalMetadata() {
        var revision = admitted.revision();
        String path = location.requireRevisionPath(accessor.storageType(), revision);
        if (!accessor.supportsExactVersionReads()) {
            throw new IllegalArgumentException("Managed FILE provider lacks exact historical reads");
        }
        checkpoint.run();
        var stat = drain == null ? accessor.statReservedRevision(location, revision)
                : drain.metadata(() -> accessor.statReservedRevision(location, revision));
        if (!path.equals(stat.path()) || !revision.versionId().equals(stat.immutableVersionId())
                || revision.sizeBytes() != stat.size()) {
            throw new IllegalStateException(
                    "Managed FILE exact historical metadata differs from its selected revision");
        }
    }

    private void requireCurrent() {
        checkpoint.run();
        var current = Objects.requireNonNull(authority.get(), "Current managed FILE authority");
        keys.requireExactReference(reference, current);
        if (!admitted.equals(current)) {
            throw new IllegalStateException("Managed FILE selected revision changed");
        }
        checkpoint.run();
    }

    /**
     * Copies a caller-selected interval using one reusable bounded byte window and the same exact reader.
     * Each window is charged and its provider response joins before the sink receives bytes; the current
     * authority is checked again after delivery. The sink is borrowed and never flushed or closed here.
     * On failure, no completion is returned and the caller must discard any incomplete sink output.
     */
    public synchronized long copyRangeTo(long offset, long length, int windowBytes, OutputStream sink)
            throws IOException {
        long copied = ExactObjectRangeTransfer.copyTo(admitted.revision(), offset, length, windowBytes,
                this::readAt, sink, checkpoint);
        requireCurrent();
        return copied;
    }

    /**
     * Reads one bounded range into caller-owned storage with at most 64 KiB extra scratch. The
     * current authority is re-observed before any provider read and after it joins. On failure the
     * caller must discard the incomplete bytes; its buffer position is not advanced.
     */
    public synchronized void readAt(long offset, int length, ByteBuffer destination) throws IOException {
        var revision = admitted.revision();
        ExactObjectRangeTransfer.requireRange(revision, offset, length, destination);
        requireCurrent();
        reserveRead.accept(length);
        // Budget admission may wait. A retained read must still hold the same original
        // selection when it enters storage, not merely when it asked to reserve bytes.
        requireCurrent();
        int position = ExactObjectRangeTransfer.copy(accessor, location, revision, offset, length, destination,
                checkpoint, drain);
        requireCurrent();
        destination.position(position);
    }
}
