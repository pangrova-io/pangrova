package org.pangrova.worker.catalog;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.data.RealtimeCdcEventStage;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ReservedObjectTransfer;
import org.pangrova.protocol.catalog.RealtimeEventStageAuthority;
import org.pangrova.protocol.catalog.RealtimeEventStageReceipts;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.InputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Objects;

/** Actual private event staging over the original provider's reserved immutable object transfer. */
final class WorkerRealtimeEventStage implements RealtimeCdcEventStage {
    private final TaskRequest request;
    private final ObjectLocation location;
    private final ObjectStoreAccessor accessor;
    private final RealtimeEventStageAuthority.Session owner;
    private long stagedBytes;

    WorkerRealtimeEventStage(TaskRequest request, ObjectLocation location, ObjectStoreAccessor accessor,
            RealtimeEventStageAuthority.Session owner) {
        this.request = Objects.requireNonNull(request);
        this.location = Objects.requireNonNull(location);
        this.accessor = Objects.requireNonNull(accessor);
        this.owner = Objects.requireNonNull(owner);
    }

    @Override public synchronized byte[] stage(Batch batch) {
        // The issuance and the final joined receipt both cover the complete logical byte extent,
        // including recovered fragments. Check it before asking custody to create a durable slot.
        chargeFragment(batch.ipc().remaining());
        var original = RealtimeEventStageReceipts.template(request, batch);
        var path = original.getRelativePath();
        var expected = ReservedObjectTransfer.preflight(
                accessor, location, path, batch.ipc().remaining(), batch.sha256());
        owner.requireCurrent();
        var fragment = RealtimeEventStageReceipts.fragment(original);
        var reserved = owner.reserve(fragment, expected.target());
        if (!reserved.slot().original().equals(fragment) || !reserved.slot().target().equals(expected.target())) {
            throw new IllegalStateException("Durable event slot differs from its original exact fragment");
        }
        var slot = new OriginalSlot(owner, reserved.slot());
        try {
            var verified = switch (reserved.state()) {
                case RESERVED -> ReservedObjectTransfer.submit(accessor, location, path, slot,
                        new ArrowInput(batch.ipc()), "application/vnd.apache.arrow.stream");
                case ACKNOWLEDGED -> ReservedObjectTransfer.recoverAcknowledged(accessor, location, path, slot);
                case VERIFIED -> new ReservedObjectTransfer.Verified(
                        reserved.revision().orElseThrow(), batch.sha256());
                case STARTED -> throw new IllegalStateException("Original event object submission remains unresolved");
            };
            return RealtimeEventStageReceipts.completed(request, original, verified.revision()).toByteArray();
        } catch (IOException failure) {
            throw new UncheckedIOException("Original realtime staging transfer failed", failure);
        }
    }

    private void chargeFragment(long bytes) {
        var grant = request.getResourceGrant();
        long limit = Math.min(grant.getObjectStoreReadBytes(), grant.getObjectStoreWriteBytes());
        if (bytes > limit - stagedBytes || bytes > RealtimeEventStageReceipts.MAX_FRAGMENT_BYTES) {
            throw new PangrovaException(PangrovaErrorCode.STREAMING_CDC_QUOTA_EXCEEDED,
                    "Realtime event fragment exceeds the original task staging budget");
        }
        stagedBytes += bytes;
    }

    @Override public byte[] empty() {
        owner.requireCurrent();
        return RealtimeEventStageReceipts.empty(request).toByteArray();
    }

    @Override public void close() { owner.close(); }

    private record OriginalSlot(RealtimeEventStageAuthority.Session owner, RealtimeEventStageAuthority.Slot slot)
            implements ReservedObjectTransfer.OriginalReservation {
        @Override public ReservedObjectTransfer.Intent intent() {
            return new ReservedObjectTransfer.Intent(slot.target(),
                    slot.original().contentSha256());
        }
        @Override public void requireCurrent() { owner.requireCurrent(); }
        @Override public void start() { owner.start(slot); }
        @Override public void acknowledge(ExactObjectRevision original) { owner.acknowledge(slot, original); }
        @Override public ExactObjectRevision acknowledged() { return owner.acknowledged(slot); }
        @Override public ReservedObjectTransfer.Verified confirm(ExactObjectRevision original, String observedSha256) {
            var verified = owner.confirm(slot, original, observedSha256);
            return new ReservedObjectTransfer.Verified(verified.revision(), verified.sha256());
        }
    }

    private static final class ArrowInput extends InputStream {
        private final ByteBuffer bytes;

        ArrowInput(ByteBuffer bytes) { this.bytes = bytes; }
        @Override public int read() { return bytes.hasRemaining() ? Byte.toUnsignedInt(bytes.get()) : -1; }
        @Override public int read(byte[] destination, int offset, int length) {
            Objects.checkFromIndexSize(offset, length, destination.length);
            if (length == 0) return 0;
            if (!bytes.hasRemaining()) return -1;
            int count = Math.min(length, bytes.remaining());
            bytes.get(destination, offset, count);
            return count;
        }
    }
}
