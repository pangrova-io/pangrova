package org.pangrova.worker.maintenance;

import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.catalog.NativeLanceRewriteLease.Budget;
import org.pangrova.protocol.catalog.NativeLanceRewriteLease.Resources;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantLock;

/** Original Worker scoped Native rewrite and durable physical transfer; no publication or independent task. */
final class WorkerLanceRewriteResources implements Resources, AutoCloseable {
    private static final int TRANSFER_WINDOW = 64 * 1024;
    private final Budget budget;
    private final TaskRequest original;
    private final CompactionStageCodec.Work work;
    private final LanceOrdinaryRewriteGroup binding;
    private final ObjectStoreExecutionBinding storage;
    private final String spill;
    private final NodeMemoryPool node;
    private final MemoryArbitrator arbitrator;
    private final ObjectStoreAccessorFactory stores;
    private final AtomicBoolean cancelled = new AtomicBoolean();
    private final ReentrantLock ownership = new ReentrantLock();
    private long handle;
    private boolean entered;
    private boolean arbitratorReleased;
    private boolean nodeReleased;

    private WorkerLanceRewriteResources(Budget budget, TaskRequest original,
            CompactionStageCodec.Work work, LanceOrdinaryRewriteGroup binding,
            ObjectStoreExecutionBinding storage, String spill, NodeMemoryPool node,
            MemoryArbitrator arbitrator, ObjectStoreAccessorFactory stores) {
        this.budget = budget;
        this.original = original;
        this.work = work;
        this.binding = binding;
        this.storage = storage;
        this.spill = spill;
        this.node = node;
        this.arbitrator = arbitrator;
        this.stores = stores;
    }

    static WorkerLanceRewriteResources open(Budget budget, TaskRequest original,
            ObjectStoreExecutionBinding storage, String spill, NodeMemoryPool node,
            MemoryArbitrator arbitrator, ObjectStoreAccessorFactory stores) {
        budget.requireWithin(original.getResourceGrant());
        var work = CompactionStageCodec.decodeTask(original);
        var binding = LanceOrdinaryRewriteGroup.fromAttempt(work.attempt());
        if (binding.profile().nativeBytes() != budget.nativeBytes() || !storage.hasS3()
                || !storage.getCatalog().equals(work.catalog())
                || !storage.getTenantId().equals(original.getSecurity().getTenantId())
                || spill == null || !Path.of(spill).isAbsolute()) {
            throw new IllegalArgumentException("Native rewrite differs from the original Worker scope");
        }
        Objects.requireNonNull(node);
        Objects.requireNonNull(arbitrator);
        Objects.requireNonNull(stores, "Original Worker filesystem SPI is not installed");
        long bytes = budget.nativeBytes();
        long nodeGranted = node.tryReserve(bytes);
        if (nodeGranted != bytes) {
            node.free(nodeGranted);
            throw new IllegalStateException("Native rewrite memory is unavailable from the original node");
        }
        long sharedGranted = 0;
        try {
            sharedGranted = arbitrator.reserve(node, bytes);
            if (sharedGranted != bytes) {
                throw new IllegalStateException("Native rewrite memory is unavailable from the shared budget");
            }
            return new WorkerLanceRewriteResources(budget, original, work, binding, storage, spill,
                    node, arbitrator, stores);
        } catch (RuntimeException | Error failure) {
            arbitrator.release(node, sharedGranted);
            node.free(nodeGranted);
            throw failure;
        }
    }

    /** The provider supplies only the original V249-bounded source/V306 session; no local credentials cross SPI. */
    @Override public CompactionStage.Receipt rewrite(LanceCompactionAuthority.Stage stage, Runnable requireActive) {
        Objects.requireNonNull(stage);
        Objects.requireNonNull(requireActive);
        var source = stage.source();
        binding.requireOriginal(source, work.attempt(), original.getResourceGrant());
        var accepted = source.accepted();
        if (!accepted.getCatalog().equals(work.catalog())
                || !accepted.getTenantId().equals(original.getSecurity().getTenantId())
                || !accepted.getDatasetUri().equals(work.attempt().plan().table().location())) {
            throw new IllegalArgumentException("Original Native rewrite source differs from the Worker task");
        }
        var location = WorkerStorageRevisionScope.sourceLocation(accepted.getDatasetUri(),
                accepted.getExactRevisionScopeSha256(), storage);
        var accessor = stores.accessor(location.profile());
        Runnable checkpoint = () -> {
            requireActive.run();
            if (cancelled.get() || System.currentTimeMillis() >= original.getDeadlineEpochMs()) {
                throw new IllegalStateException("Original Native rewrite was retired");
            }
        };
        stage.objects().requireActive();
        long originalHandle = openNative(source, checkpoint);
        checkpoint.run();
        nativePrepare0(originalHandle);
        checkpoint.run();
        stage.objects().requireActive();
        return WorkerLanceRewriteTransfer.transfer(work.attempt(), stage.objects(), accepted.getDatasetUri(),
                location, accessor, new WorkerLanceRewriteTransfer.ClosedOutput() {
                    @Override public int count() { return nativeCount0(originalHandle); }
                    @Override public WorkerLanceRewriteTransfer.Member member(int index) {
                        return nativeMember0(originalHandle, index);
                    }
                    @Override public SeekableByteChannel open(int index, long bytes, Runnable active) {
                        return new MemberChannel(originalHandle, index, bytes, active);
                    }
                }, checkpoint);
    }

    private long openNative(LanceCompactionAuthority.StageSource source, Runnable checkpoint) {
        checkpoint.run();
        ownership.lock();
        try {
            if (entered || cancelled.get()) {
                throw new IllegalStateException("Original Native rewrite scope is terminal");
            }
            entered = true;
            handle = nativeOpen0(original.toByteArray(), source.accepted().toByteArray(),
                    source.orderedReceipts().stream().map(v -> v.toByteArray()).toArray(byte[][]::new),
                    HexFormat.of().parseHex(source.completeMembershipSha256()), storage.toByteArray(),
                    spill.getBytes(StandardCharsets.UTF_8));
            if (handle == 0) throw new IllegalStateException("Original Native rewrite owner is absent");
            return handle;
        } finally {
            ownership.unlock();
        }
    }

    /** Bounded synchronous SDK member stream; no output bytes or temporary path outlive Native ownership. */
    private static final class MemberChannel implements SeekableByteChannel {
        private final long handle;
        private final int index;
        private final long bytes;
        private final Runnable checkpoint;
        private final byte[] scratch = new byte[TRANSFER_WINDOW];
        private long position;
        private boolean open = true;

        private MemberChannel(long handle, int index, long bytes, Runnable checkpoint) {
            this.handle = handle;
            this.index = index;
            this.bytes = bytes;
            this.checkpoint = checkpoint;
        }
        private void requireOpen() throws IOException { if (!open) throw new ClosedChannelException(); }
        @Override public int read(ByteBuffer destination) throws IOException {
            requireOpen();
            checkpoint.run();
            if (!destination.hasRemaining()) return 0;
            if (position == bytes) return -1;
            int count = (int) Math.min(Math.min(bytes - position, destination.remaining()), scratch.length);
            nativeRead0(handle, index, position, scratch, count);
            destination.put(scratch, 0, count);
            position += count;
            return count;
        }
        @Override public int write(ByteBuffer source) { throw new NonWritableChannelException(); }
        @Override public long position() throws IOException {
            requireOpen();
            return position;
        }
        @Override public SeekableByteChannel position(long value) throws IOException {
            requireOpen();
            if (value < 0 || value > bytes) throw new IllegalArgumentException("Original output position is invalid");
            position = value;
            return this;
        }
        @Override public long size() throws IOException {
            requireOpen();
            return bytes;
        }
        @Override public SeekableByteChannel truncate(long size) { throw new NonWritableChannelException(); }
        @Override public boolean isOpen() { return open; }
        @Override public void close() { open = false; }
    }

    void cancel() {
        cancelled.set(true);
        if (!ownership.tryLock()) return;
        try {
            if (handle != 0) nativeCancel0(handle);
        } finally {
            ownership.unlock();
        }
    }

    void joinNative() {
        ownership.lock();
        try {
            if (handle != 0) {
                nativeClose0(handle);
                handle = 0;
            }
        } finally {
            ownership.unlock();
        }
    }

    @Override public synchronized void close() {
        joinNative();
        if (!arbitratorReleased) {
            arbitrator.release(node, budget.nativeBytes());
            arbitratorReleased = true;
        }
        if (!nodeReleased) {
            node.free(budget.nativeBytes());
            nodeReleased = true;
        }
    }

    private static native long nativeOpen0(byte[] original, byte[] accepted, byte[][] receipts,
            byte[] complete, byte[] storage, byte[] spill);
    private static native void nativePrepare0(long handle);
    private static native int nativeCount0(long handle);
    private static native WorkerLanceRewriteTransfer.Member nativeMember0(long handle, int index);
    private static native void nativeRead0(long handle, int index, long offset, byte[] destination, int count);
    private static native void nativeCancel0(long handle);
    private static native void nativeClose0(long handle);
}
