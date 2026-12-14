package org.pangrova.worker.catalog;

import org.pangrova.protocol.catalog.enums.LanceFinalizationRole;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceFinalizationReadPlan;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure.Observed;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.memory.NodeMemoryPool;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/** One local Native finalization session; a registered Worker host retains publication and drain authority. */
final class LanceFinalizationSession implements AutoCloseable {

    record Run(LanceFinalizationReadPlan admission, LanceCompactionAuthority.StageSource original,
            LanceCompactionAuthority.FinalIdentity identity, LanceOrdinaryRewriteGroup.Profile profile,
            ObjectStoreExecutionBinding storage, long deadline, long readBytes, long memoryBytes,
            LanceFinalizationRole role) {
        Run {
            Objects.requireNonNull(role);
            var accepted = original.accepted();
            var reference = admission.source();
            var plan = admission.plan();
            if (!accepted.equals(SourceSnapshotCodec.encode(reference, storage.getCatalog()))
                    || !storage.hasS3() || storage.hasOss() || storage.hasOrdinaryOssWritePolicy()
                    || !storage.getTenantId().equals(reference.tenant())
                    || !identity.root().equals(reference.datasetUri())
                    || !identity.scopeSha256().equals(reference.exactRevisionScopeSha256())
                    || !identity.transactionId().equals(plan.run().runId())
                    || deadline <= 0 || readBytes <= 0 || readBytes == Long.MAX_VALUE
                    || memoryBytes < profile.nativeBytes()
                    || profile.nativeBytes() > plan.budget().maxWorkingSetBytesPerGroup()
                    || profile.maxFileBytes() > plan.budget().maxOutputBytesPerGroup()
                    || profile.maxSourceBytes() > plan.budget().maxInputBytesPerGroup()
                    || profile.maxSourceFragments() > plan.budget().maxInputFilesPerGroup()) {
                throw new IllegalArgumentException("Finalization differs from the original admitted Lance run");
            }
            WorkerStorageRevisionScope.requireSourceSnapshot(accepted, storage);
        }

        long[] nativeProfile() {
            return new long[] {profile.rowBound(), profile.metadataBytes(), profile.decodedBytes(),
                    profile.targetRows(), profile.rowsPerGroup(), profile.maxFileBytes(), profile.minFileBytes(),
                    profile.batchRows(),
                    profile.ioBufferBytes(), profile.dataCacheBytes(), profile.maxSourceFragments(),
                    profile.maxSourceRows(), profile.maxSourceBytes(),
                    Integer.toUnsignedLong(profile.deletionThresholdBits())};
        }
    }

    record JoinedReads(long requested, long returned, long payloads, long metadata, long failures) {}

    private static final HexFormat HEX = HexFormat.of();
    private static final int UUID_BYTES = 16;
    private static final int COUNTER_COUNT = 5;

    private final Run run;
    private final Runnable requireOwned;
    private final NodeMemoryPool node;
    private final MemoryArbitrator arbitrator;
    private final ReentrantLock lifecycle = new ReentrantLock();
    private long handle;
    private int settledGroups;
    private int generatedMembers;
    private boolean began;
    private boolean running;
    private boolean memoryReleased;
    private volatile boolean cancelled;
    private JoinedReads joined;

    private LanceFinalizationSession(Run run, long handle, Runnable requireOwned, NodeMemoryPool node,
            MemoryArbitrator arbitrator) {
        this.run = run;
        this.handle = handle;
        this.requireOwned = requireOwned;
        this.node = node;
        this.arbitrator = arbitrator;
    }

    /** Invoke only inside the existing selected Worker owner with its one original cumulative I/O grant. */
    static LanceFinalizationSession open(Run run, Runnable requireOwned, NodeMemoryPool node,
            MemoryArbitrator arbitrator) {
        requireOwned.run();
        if (System.currentTimeMillis() >= run.deadline()) {
            throw new IllegalStateException("Original Lance finalization deadline expired");
        }
        long bytes = run.profile().nativeBytes();
        long nodeGranted = node.tryReserve(bytes);
        if (nodeGranted != bytes) {
            node.free(nodeGranted);
            throw new IllegalStateException("Original Lance finalization node memory unavailable");
        }
        long shared = 0;
        try {
            shared = arbitrator.reserve(node, bytes);
            if (shared != bytes) {
                throw new IllegalStateException("Original Lance finalization shared memory unavailable");
            }
            requireOwned.run();
            var original = run.original();
            long handle = LanceFinalizationNativeCalls.open(original.accepted().toByteArray(),
                    original.orderedReceipts().stream().map(v -> v.toByteArray()).toArray(byte[][]::new),
                    HEX.parseHex(original.completeMembershipSha256()), run.storage().toByteArray(),
                    run.nativeProfile(), run.deadline(), run.readBytes(), run.role() == LanceFinalizationRole.OBSERVER);
            if (handle == 0) throw new IllegalStateException("Original Native finalization scope is absent");
            return new LanceFinalizationSession(run, handle, requireOwned, node, arbitrator);
        } catch (RuntimeException | Error failure) {
            arbitrator.release(node, shared);
            node.free(nodeGranted);
            throw failure;
        }
    }

    void begin() {
        call(() -> {
            if (began) throw new IllegalStateException("Original finalization already began");
            LanceFinalizationNativeCalls.begin(handle, HEX.parseHex(run.admission().plan().fingerprint()));
            began = true;
            return null;
        });
    }

    void reopen(CompactionStage.Attempt attempt, MaintenanceStageObjectAuthority.Settled settled) {
        call(() -> {
            var plan = run.admission().plan();
            var identity = settled.receipt().identity();
            var group = LanceOrdinaryRewriteGroup.fromAttempt(attempt);
            var parent = HEX.formatHex(run.admission().source().manifestSha256());
            if (!began || identity.ordinal() != settledGroups || !group.profile().equals(run.profile())
                    || !group.sourceManifestSha256().equals(parent)
                    || settled.receipt().outputFiles() > plan.budget().maxOutputFilesPerGroup()
                    || settled.receipt().outputBytes() > plan.budget().maxOutputBytesPerGroup()) {
                throw new IllegalArgumentException("Finalization differs from its exact original settled stage");
            }
            var members = LanceCompactionAuthority.stageReadbackReceipts(run.admission(), attempt, settled);
            int cumulative = Math.addExact(generatedMembers, settled.data().size());
            LanceFinalizationNativeCalls.reopen(handle, HEX.parseHex(group.planSha256()),
                    HEX.parseHex(group.sdkTaskSha256()), HEX.parseHex(group.inventorySha256()), group.ordinal(),
                    group.inputFiles(), group.inputBytes(), group.physicalRows(), uuid(identity.attemptId()),
                    wire(members), plan.budget().maxOutputFilesPerGroup(), plan.budget().maxOutputBytesPerGroup());
            settledGroups++;
            generatedMembers = cumulative;
            return null;
        });
    }

    void freeze() {
        call(() -> {
            requireRole(LanceFinalizationRole.PRODUCER);
            var id = run.identity();
            LanceFinalizationNativeCalls.freeze(handle, HEX.parseHex(id.intentSha256()),
                    uuid(id.transactionId()), id.timestampEpochNanos());
            return null;
        });
    }

    LanceFinalizationNativeCalls.FrozenOutput output(int index) {
        return call(() -> {
            requireRole(LanceFinalizationRole.PRODUCER);
            return Objects.requireNonNull(LanceFinalizationNativeCalls.output(handle, index));
        });
    }

    void read(int index, long offset, byte[] target) {
        call(() -> {
            requireRole(LanceFinalizationRole.PRODUCER);
            LanceFinalizationNativeCalls.read(handle, index, offset, target);
            return null;
        });
    }

    void beginProviderRead(long bytes) {
        call(() -> {
            requireRole(LanceFinalizationRole.PRODUCER);
            LanceFinalizationNativeCalls.beginProviderRead(handle, bytes);
            return null;
        });
    }

    void finishProviderRead(long verifiedBytes) {
        call(() -> {
            requireRole(LanceFinalizationRole.PRODUCER);
            LanceFinalizationNativeCalls.finishProviderRead(handle, verifiedBytes);
            return null;
        });
    }

    // Failure never claims a successful read. Close also releases this attempt before draining.
    void abortProviderRead() {
        lifecycle.lock();
        try {
            if (handle != 0) LanceFinalizationNativeCalls.abortProviderRead(handle);
        } finally {
            lifecycle.unlock();
        }
    }

    Observed observe(LanceCompactionAuthority.FinalMetadataReceipts receipts) {
        return call(() -> {
            requireRole(LanceFinalizationRole.OBSERVER);
            var id = run.identity();
            if (!id.equals(receipts.identity())) {
                throw new IllegalArgumentException("Readback differs from its original final metadata reservation");
            }
            var observed = Objects.requireNonNull(LanceFinalizationNativeCalls.observe(handle,
                    HEX.parseHex(id.intentSha256()), uuid(id.transactionId()), id.timestampEpochNanos(),
                    wire(receipts.observationReceipts()),
                    run.original().orderedReceipts().size() - 1, generatedMembers));
            return new Observed(observed.version(), observed.rows(), settledGroups,
                    HEX.formatHex(observed.originalManifest()), HEX.formatHex(observed.schema()),
                    HEX.formatHex(observed.manifest()), HEX.formatHex(observed.transaction()),
                    membership(observed.retained()), membership(observed.generated()));
        });
    }

    private static byte[][] wire(List<LanceReadObjectReceipt> members) {
        return members.stream().map(r -> r.toByteArray()).toArray(byte[][]::new);
    }

    private List<Required> membership(LanceFinalizationNativeCalls.Member[] members) {
        return Arrays.stream(members).map(member -> new Required(run.identity().root() + "/" + member.path(),
                member.bytes())).toList();
    }

    private static byte[] uuid(UUID value) {
        return ByteBuffer.allocate(UUID_BYTES).putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits()).array();
    }

    private void requireRole(LanceFinalizationRole expected) {
        if (run.role() != expected) throw new IllegalStateException("Wrong original Lance finalization role");
    }

    private <T> T call(Supplier<T> operation) {
        lifecycle.lock();
        try {
            if (handle == 0 || cancelled || running) {
                throw new IllegalStateException("Original Native owner unavailable");
            }
            running = true;
        } finally {
            lifecycle.unlock();
        }
        try {
            checkpoint();
            T result = operation.get();
            checkpoint();
            return result;
        } catch (RuntimeException | Error failure) {
            try {
                cancel();
            } catch (RuntimeException | Error cancellationFailure) {
                failure.addSuppressed(cancellationFailure);
            }
            throw failure;
        } finally {
            lifecycle.lock();
            try {
                running = false;
            } finally {
                lifecycle.unlock();
            }
        }
    }

    private void checkpoint() {
        requireOwned.run();
        if (cancelled || System.currentTimeMillis() >= run.deadline()) {
            throw new IllegalStateException("Original Lance finalization retired");
        }
    }

    void cancel() {
        lifecycle.lock();
        try {
            cancelled = true;
            if (handle != 0) LanceFinalizationNativeCalls.cancel(handle);
        } finally {
            lifecycle.unlock();
        }
    }

    /** Local accounting after genuine Native join; never a durable acknowledgement. */
    JoinedReads join() {
        lifecycle.lock();
        try {
            cancelled = true;
            if (running) {
                LanceFinalizationNativeCalls.cancel(handle);
                throw new IllegalStateException("Original Lance Native owner still running");
            }
            if (handle != 0) {
                long[] read = LanceFinalizationNativeCalls.close(handle);
                handle = 0;
                if (read == null || read.length != COUNTER_COUNT || read[0] > run.readBytes()
                        || Arrays.stream(read).anyMatch(value -> value < 0) || read[1] > read[0]) {
                    releaseMemory();
                    throw new IllegalStateException("Final Native accounting differs from its original grant");
                }
                joined = new JoinedReads(read[0], read[1], read[2], read[3], read[4]);
            }
            releaseMemory();
            return Objects.requireNonNull(joined, "No valid original local join");
        } finally {
            lifecycle.unlock();
        }
    }

    private void releaseMemory() {
        if (!memoryReleased) {
            long bytes = run.profile().nativeBytes();
            arbitrator.release(node, bytes);
            node.free(bytes);
            memoryReleased = true;
        }
    }

    @Override public void close() { join(); }
}
