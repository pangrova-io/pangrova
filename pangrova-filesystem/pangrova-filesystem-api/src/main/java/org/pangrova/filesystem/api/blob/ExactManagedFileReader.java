package org.pangrova.filesystem.api.blob;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;

import java.io.IOException;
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
    private final ManagedFileCapabilitySigner signer;
    private final Supplier<ManagedFileRevision> authority;
    private final ObjectLocation location;
    private final ObjectStoreAccessor accessor;
    private final LongConsumer reserveRead;
    private final Runnable checkpoint;

    private ExactManagedFileReader(ExactManagedFileReference reference, ManagedFileRevision admitted,
            ManagedFileCapabilitySigner signer, Supplier<ManagedFileRevision> authority, ObjectLocation location,
            ObjectStoreAccessor accessor, LongConsumer reserveRead, Runnable checkpoint) {
        this.reference = reference;
        this.admitted = admitted;
        this.signer = signer;
        this.authority = authority;
        this.location = location;
        this.accessor = accessor;
        this.reserveRead = reserveRead;
        this.checkpoint = checkpoint;
    }

    /**
     * Verifies the current selected authority and its exact reserved version before any body read.
     * The supplied accessor is borrowed from the host; all range I/O joins before a method returns.
     */
    public static ExactManagedFileReader open(ExactManagedFileReference reference, ManagedFileCapabilitySigner signer,
            Supplier<ManagedFileRevision> authority, ObjectLocation location, ObjectStoreAccessor accessor,
            LongConsumer reserveRead, Runnable checkpoint) {
        Objects.requireNonNull(reference);
        Objects.requireNonNull(signer);
        Objects.requireNonNull(authority);
        Objects.requireNonNull(location);
        Objects.requireNonNull(accessor);
        Objects.requireNonNull(reserveRead);
        Objects.requireNonNull(checkpoint);
        checkpoint.run();
        var admitted = Objects.requireNonNull(authority.get(), "Current managed FILE authority");
        signer.requireExactReference(reference, admitted);
        var reader = new ExactManagedFileReader(reference, admitted, signer, authority, location,
                accessor, reserveRead, checkpoint);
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
        var stat = accessor.statReservedRevision(location, revision);
        if (!path.equals(stat.path()) || !revision.versionId().equals(stat.immutableVersionId())
                || revision.sizeBytes() != stat.size()) {
            throw new IllegalStateException(
                    "Managed FILE exact historical metadata differs from its selected revision");
        }
    }

    private void requireCurrent() {
        checkpoint.run();
        var current = Objects.requireNonNull(authority.get(), "Current managed FILE authority");
        signer.requireExactReference(reference, current);
        if (!admitted.equals(current)) {
            throw new IllegalStateException("Managed FILE selected revision changed");
        }
        checkpoint.run();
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
        int position = ExactObjectRangeTransfer.copy(accessor, location, revision, offset, length, destination,
                checkpoint);
        requireCurrent();
        destination.position(position);
    }
}
