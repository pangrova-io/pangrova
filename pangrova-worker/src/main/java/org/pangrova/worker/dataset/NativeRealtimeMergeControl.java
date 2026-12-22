package org.pangrova.worker.dataset;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.catalog.NativeRealtimeMergeCodec;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.LanceRealtimeMergePlan;
import org.pangrova.protocol.v2.LanceRealtimeMergeRequest;
import org.pangrova.protocol.v2.LanceRealtimeMergeResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.exception.ControlAdmissionRejectedException;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.memory.AllocationListener;

import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

/** Serialized by the registered event control. A live spill and its original memory owner retire together. */
final class NativeRealtimeMergeControl implements AutoCloseable {
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener allocation;
    private final NativeRealtimeEventControl.OriginalProof authority;
    private final Consumer<LanceRealtimeMergeRequest> fence;
    private final Timer timer;
    private final ReentrantLock lock = new ReentrantLock();
    private Runnable cancel;
    private Held active;
    private ByteString retiredPlan;

    NativeRealtimeMergeControl(WorkerCatalogRuntime catalogs, AllocationListener allocation,
            NativeRealtimeEventControl.OriginalProof authority, Consumer<LanceRealtimeMergeRequest> fence,
            Timer timer) {
        this.catalogs = catalogs;
        this.allocation = allocation;
        this.authority = authority;
        this.fence = fence;
        this.timer = timer;
    }

    byte[] execute(RuntimeCommand command) throws InvalidProtocolBufferException {
        lock.lock();
        try {
            expireCurrent();
            return executeLocked(command);
        } finally {
            lock.unlock();
        }
    }

    private byte[] executeLocked(RuntimeCommand command) throws InvalidProtocolBufferException {
        var request = command.getPayload().unpack(LanceRealtimeMergeRequest.class);
        if (command.getCommandType() != RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_MERGE
                || !command.getPayload().getValue().equals(request.toByteString())) {
            throw new IllegalArgumentException("Realtime merge requires a canonical original request");
        }
        var original = NativeRealtimeMergeCodec.requireRequest(request);
        var plan = request.getPlan();
        fence.accept(request);
        authority.requireOriginal(command, plan.getDeadlineEpochMs());
        fence.accept(request);
        if (request.hasObserve()) {
            var held = acquire(request, original);
            try {
                return invoke(command, request, held.lease());
            } finally {
                release(held);
            }
        }
        var id = NativeRealtimeMergeCodec.digest(plan);
        if (active == null && request.getPrepare() && !id.equals(retiredPlan)) {
            var held = acquire(request, original);
            try {
                cancel = timer.arm(plan.getDeadlineEpochMs(),
                        new Deadline(lock, plan.getDeadlineEpochMs(), () -> {
                            if (active == held) expireCurrent();
                        }));
                active = held;
            } finally {
                if (active != held) release(held);
            }
        }
        if (active == null || !active.plan().equals(plan)) {
            throw new IllegalStateException("Missing original realtime merge stage owner");
        }
        if (request.hasPut()) {
            active.lease().requireDatasetLocation(original.source().datasetUri() + "/"
                    + request.getPut().getData().getRelativePath());
        }
        byte[] response = invoke(command, request, active.lease());
        if (request.hasRetirePreparationSha256()) {
            releaseCurrent();
        }
        return response;
    }

    private byte[] invoke(RuntimeCommand command, LanceRealtimeMergeRequest request, CatalogControlLease lease)
            throws InvalidProtocolBufferException {
        fence.accept(request);
        byte[] response = NativeRealtimeEventControl.callNative(command, lease);
        var result = NativeRealtimeEventControl.response(command, response)
                .getPayload().unpack(LanceRealtimeMergeResult.class);
        NativeRealtimeMergeCodec.requireResult(request, result);
        // A genuine provider version or joined retirement must reach the
        // original durable owner even when the issuing deadline just expired.
        if (!request.hasPut() && !request.hasRetirePreparationSha256()) fence.accept(request);
        return response;
    }

    private Held acquire(LanceRealtimeMergeRequest request, NativeRealtimeHistoryReadCodec.ReadSelection original) {
        var plan = request.getPlan();
        var base = plan.getSelection().getStage().getAcceptedBase();
        var lease = catalogs.leaseControl(base.getCatalog(), plan.getSecurity(), Optional.empty());
        boolean acquired = false;
        long granted = 0;
        try {
            var storage = lease.storageBinding();
            if (!storage.hasS3() || storage.hasOss() || storage.hasOrdinaryOssWritePolicy()
                    || storage.hasQualifiedLanceOssBlobWrite()) {
                throw new IllegalArgumentException("Original realtime merge requires an exact managed S3 deployment");
            }
            WorkerStorageRevisionScope.requireSourceSnapshot(base, storage);
            lease.requireDatasetLocation(base.getDatasetUri());
            lease.requireDatasetLocation(original.manifest().uri());
            lease.requireDatasetLocation(original.originalStage().uri());
            for (var member : original.members()) lease.requireDatasetLocation(member.uri());
            if (request.hasObserve()) {
                var observed = request.getObserve();
                String root = base.getDatasetUri() + "/";
                lease.requireDatasetLocation(root + observed.getManifest().getRelativePath());
                lease.requireDatasetLocation(root + observed.getTransaction().getRelativePath());
                lease.requireDatasetLocation(root + observed.getData().getRelativePath());
            }
            long bytes = Math.addExact(plan.getNativeMemoryBytes(), Math.multiplyExact(plan.getMetadataBytes(), 4L));
            granted = allocation.reserve(bytes);
            if (granted != bytes) throw new ControlAdmissionRejectedException();
            acquired = true;
            return new Held(plan, lease, granted);
        } finally {
            if (!acquired) release(new Held(plan, lease, granted));
        }
    }

    private void release(Held held) {
        try {
            if (held.granted() > 0) allocation.unreserve(held.granted());
        } finally {
            held.lease().close();
        }
    }

    @Override
    public void close() {
        lock.lock();
        try {
            if (active != null) drain(false);
        } finally {
            lock.unlock();
        }
    }

    private void expireCurrent() {
        if (active != null && active.plan().getDeadlineEpochMs() <= System.currentTimeMillis()) drain(true);
    }

    private void drain(boolean expiry) {
        var command = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_MERGE);
        if (expiry) command.setPayload(Any.pack(active.plan()));
        var drain = command.build();
        try {
            var result = RuntimeCommandResponse.parseFrom(NativeRuntime.nativeCommand(0, drain.toByteArray()));
            if (!result.getSuccess() || result.hasError() || result.hasPayload()
                    || !result.getUnknownFields().asMap().isEmpty()) {
                throw new IllegalStateException("Original realtime merge local drain is unconfirmed");
            }
        } catch (InvalidProtocolBufferException error) {
            throw new IllegalStateException("Original realtime merge drain response is malformed", error);
        }
        releaseCurrent();
    }

    private void releaseCurrent() {
        var held = active;
        retiredPlan = NativeRealtimeMergeCodec.digest(held.plan());
        cancel.run();
        cancel = null;
        active = null;
        release(held);
    }

    interface Timer {
        Runnable arm(long deadline, Runnable task);
    }

    /** Never hold up task cleanup while a synchronous SDK call is running. */
    record Deadline(ReentrantLock lock, long deadline, Runnable localDrain) implements Runnable {
        private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(Deadline.class);

        @Override public void run() {
            if (System.currentTimeMillis() < deadline || !lock.tryLock()) return;
            try {
                localDrain.run();
            } catch (IllegalStateException failure) {
                // Retain the original owner for the next local cleanup sweep. No RPC or PUT is issued.
                LOG.warn("event=realtime_merge_local_drain_pending", failure);
            } finally {
                lock.unlock();
            }
        }
    }

    private record Held(LanceRealtimeMergePlan plan, CatalogControlLease lease, long granted) {}
}
