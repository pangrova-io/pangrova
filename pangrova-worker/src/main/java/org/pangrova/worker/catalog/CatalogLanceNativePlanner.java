package org.pangrova.worker.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryPlanResult;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;

import java.util.HexFormat;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/** Real original Worker metadata-only Native planner. No issued stage, spill, output or publication authority. */
@Internal
public final class CatalogLanceNativePlanner implements AutoCloseable {
    private final CompactionPlanningRequest request;
    private final LanceCompactionAuthority.StageSource original;
    private final LanceOrdinaryRewriteGroup.Profile profile;
    private final ObjectStoreExecutionBinding storage;
    private final NodeMemoryPool node;
    private final MemoryArbitrator arbitrator;
    private final ReentrantLock ownership = new ReentrantLock();
    private boolean entered;
    private boolean running;
    private volatile boolean cancelled;
    private long handle;
    private boolean arbitratorReleased;
    private boolean nodeReleased;

    private CatalogLanceNativePlanner(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource original,
            LanceOrdinaryRewriteGroup.Profile profile, ObjectStoreExecutionBinding storage,
            NodeMemoryPool node, MemoryArbitrator arbitrator) {
        this.request = request;
        this.original = original;
        this.profile = profile;
        this.storage = storage;
        this.node = node;
        this.arbitrator = arbitrator;
    }

    /** Borrow the existing Worker node/shared resource limits, bounded by the original admitted maintenance budget. */
    public static CatalogLanceNativePlanner open(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource original, LanceOrdinaryRewriteGroup.Profile profile,
            ObjectStoreExecutionBinding storage, NodeMemoryPool node, MemoryArbitrator arbitrator) {
        Objects.requireNonNull(request);
        Objects.requireNonNull(original);
        Objects.requireNonNull(profile);
        Objects.requireNonNull(node);
        Objects.requireNonNull(arbitrator);
        requireScope(request, original, storage);
        requireBudget(request, profile);
        long bytes = profile.nativeBytes();
        long nodeGranted = node.tryReserve(bytes);
        if (nodeGranted != bytes) {
            node.free(nodeGranted);
            throw new IllegalStateException("Original Native planning memory is unavailable on this Worker");
        }
        long sharedGranted = 0;
        try {
            sharedGranted = arbitrator.reserve(node, bytes);
            if (sharedGranted != bytes) {
                throw new IllegalStateException("Original Native planning shared memory unavailable");
            }
            return new CatalogLanceNativePlanner(request, original, profile, storage, node, arbitrator);
        } catch (RuntimeException | Error failure) {
            arbitrator.release(node, sharedGranted);
            node.free(nodeGranted);
            throw failure;
        }
    }

    private static void requireScope(CompactionPlanningRequest request,
            LanceCompactionAuthority.StageSource original, ObjectStoreExecutionBinding storage) {
        var accepted = original.accepted();
        if (!storage.getCatalog().equals(request.catalog())
                || !storage.getTenantId().equals(request.tenant()) || !request.catalog().equals(accepted.getCatalog())
                || !request.tenant().equals(accepted.getTenantId())
                || !request.table().location().equals(accepted.getDatasetUri())
                || !request.table().formatTableUuid().equals(accepted.getTableId())) {
            throw new IllegalArgumentException("Original Native metadata planning requires its admitted source");
        }
        WorkerStorageRevisionScope.requireOrdinaryMaintenanceSource(accepted, storage);
    }

    private static void requireBudget(CompactionPlanningRequest request, LanceOrdinaryRewriteGroup.Profile profile) {
        var budget = request.budget();
        if (budget.maxInputBytesPerGroup() == Long.MAX_VALUE
                || budget.maxWorkingSetBytesPerGroup() == Long.MAX_VALUE
                || profile.nativeBytes() > budget.maxWorkingSetBytesPerGroup()
                || profile.maxSourceFragments() > budget.maxInputFilesPerGroup()
                || profile.maxSourceBytes() > budget.maxInputBytesPerGroup()
                || profile.maxFileBytes() > budget.maxOutputBytesPerGroup()) {
            throw new IllegalArgumentException("Original Native metadata planning exceeds its admitted finite budget");
        }
    }

    /** Execute the actual official SDK planner and freeze its typed original V300 page sequence. */
    LanceOrdinaryPlanResult.Prepared prepare(Runnable requireOwned) {
        checkpoint(requireOwned);
        long originalHandle = openNative();
        try {
            checkpoint(requireOwned);
            LanceOrdinaryPlanResult actual = Objects.requireNonNull(nativePlan0(originalHandle));
            checkpoint(requireOwned);
            return actual.prepare(request, original, profile);
        } finally {
            ownership.lock();
            try {
                running = false;
            } finally {
                ownership.unlock();
            }
        }
    }

    private void checkpoint(Runnable requireOwned) {
        requireOwned.run();
        if (cancelled || System.currentTimeMillis() >= request.deadlineEpochMs()) {
            throw new IllegalStateException("Original Native metadata planning was retired");
        }
    }

    private long openNative() {
        ownership.lock();
        try {
            if (entered || cancelled) {
                throw new IllegalStateException("Original metadata plan already entered or retired");
            }
            entered = true;
            handle = nativeOpen0(original.accepted().toByteArray(),
                    original.orderedReceipts().stream().map(v -> v.toByteArray()).toArray(byte[][]::new),
                    HexFormat.of().parseHex(original.completeMembershipSha256()), storage.toByteArray(),
                    profileOptions(), request.deadlineEpochMs(), request.budget().maxInputBytesPerGroup(),
                    original.btreeContributor()
                            .map(LanceCompactionAuthority.StageSource.BTreeContributor::nativeEvidence).orElse(null));
            if (handle == 0) throw new IllegalStateException("Original Native planning scope is absent");
            running = true;
            return handle;
        } finally {
            ownership.unlock();
        }
    }

    private long[] profileOptions() {
        return new long[] {profile.rowBound(), profile.metadataBytes(), profile.decodedBytes(), profile.targetRows(),
                profile.rowsPerGroup(), profile.maxFileBytes(), profile.minFileBytes(), profile.batchRows(),
                profile.ioBufferBytes(), profile.dataCacheBytes(), profile.maxSourceFragments(),
                profile.maxSourceRows(),
                profile.maxSourceBytes(), Integer.toUnsignedLong(profile.deletionThresholdBits())};
    }

    /** Cancels the real shared read lease, never freeing the handle while the SDK is running. */
    public void cancel() {
        cancelled = true;
        if (!ownership.tryLock()) return;
        try {
            if (handle != 0) nativeCancel0(handle);
        } finally {
            ownership.unlock();
        }
    }

    /** Only successful physical cleanup releases the actual already borrowed Worker resources. */
    @Override public void close() {
        ownership.lock();
        try {
            cancelled = true;
            if (running) {
                if (handle != 0) nativeCancel0(handle);
                throw new IllegalStateException("Original SDK metadata planning has not joined");
            }
            if (handle != 0) {
                nativeClose0(handle);
                handle = 0;
            }
            if (!arbitratorReleased) {
                arbitrator.release(node, profile.nativeBytes());
                arbitratorReleased = true;
            }
            if (!nodeReleased) {
                node.free(profile.nativeBytes());
                nodeReleased = true;
            }
        } finally {
            ownership.unlock();
        }
    }

    private static native long nativeOpen0(byte[] accepted, byte[][] receipts, byte[] complete, byte[] storage,
            long[] profile, long deadline, long readBytes, byte[] recordedBTree);
    private static native LanceOrdinaryPlanResult nativePlan0(long handle);
    private static native void nativeCancel0(long handle);
    private static native void nativeClose0(long handle);
}
