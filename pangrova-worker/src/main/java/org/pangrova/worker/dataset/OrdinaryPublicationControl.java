package org.pangrova.worker.dataset;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.http.OrdinaryInitialCandidate;
import org.pangrova.protocol.http.OriginalOrdinaryPublicationProof;
import org.pangrova.protocol.rest.task.OrdinaryPublicationWire;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.PrepareDistributedWriteRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.WritePreparationOutcome;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.exception.ControlAdmissionRejectedException;
import org.pangrova.worker.memory.AllocationListener;

import java.net.URI;
import java.util.Objects;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Worker-owned private metadata computation; only the original Coordinator may write or publish the result. */
@Internal
public final class OrdinaryPublicationControl implements AutoCloseable {
    static final long NATIVE_RESERVATION_BYTES = 64L * 1024 * 1024;

    public record Confirmed(SourcePrepareInvocation invocation, LanceOrdinaryPublication publication,
            OriginalOrdinaryPublicationProof wire) {
        public Confirmed {
            Objects.requireNonNull(invocation);
            Objects.requireNonNull(publication);
            wire = Objects.requireNonNull(wire).toBuilder().build();
        }
        /** Returns the original immutable wire facts without exposing the retained message object. */
        @Override public OriginalOrdinaryPublicationProof wire() {
            return wire.toBuilder().build();
        }
    }

    /** Both calls use the same registered, authenticated Worker service channel; do not fall back to HTTP. */
    public interface Transport {
        Confirmed reopen(PrepareDistributedWriteRequest request);
        PrepareDistributedWriteResult complete(PrepareDistributedWriteRequest request,
                OrdinaryInitialCandidate candidate);
    }

    @FunctionalInterface
    public interface NativePreparation {
        /** Return only after the official SDK and all exact-version readers have joined. No remote writes. */
        OrdinaryInitialCandidate prepareOrdinaryInitialCandidate(PrepareDistributedWriteRequest request,
                OriginalOrdinaryPublicationProof original, ObjectStoreExecutionBinding localStorage);
    }

    private final String workerId;
    private final Predicate<WorkerExecutionIdentity> admittedWorker;
    private final Supplier<URI> registeredEndpoint;
    private final Transport transport;
    private final NativePreparation nativePreparation;
    private final AllocationListener memory;
    private final ConcurrentLinkedQueue<CatalogControlLease> unconfirmed = new ConcurrentLinkedQueue<>();

    /** Uses the original registered Worker process, its private transport, and its native memory owner. */
    public OrdinaryPublicationControl(String workerId, WorkerExecutionIdentity workerIdentity,
            Supplier<URI> registeredEndpoint, Transport transport, NativePreparation nativePreparation,
            AllocationListener memory) {
        this.workerId = Objects.requireNonNull(workerId);
        this.admittedWorker = Objects.requireNonNull(workerIdentity)::equals;
        this.registeredEndpoint = Objects.requireNonNull(registeredEndpoint);
        this.transport = Objects.requireNonNull(transport);
        this.nativePreparation = Objects.requireNonNull(nativePreparation);
        this.memory = Objects.requireNonNull(memory);
    }

    /** Only for the enrolled Worker; official SDK metadata never leaves the private callback or process-local JNI. */
    public static OrdinaryInitialCandidate nativeCandidate(PrepareDistributedWriteRequest request,
            OriginalOrdinaryPublicationProof proof, ObjectStoreExecutionBinding storage) {
        byte[] bytes = org.pangrova.worker.jni.NativeRuntime.prepareOrdinaryInitialCandidate(
                request.toByteArray(), proof.toByteArray(), storage.toByteArray());
        if (bytes == null || bytes.length == 0 || bytes.length > OrdinaryPublicationWire.MAX_CANDIDATE_BYTES + 1024) {
            throw new IllegalStateException("Native returned no bounded original ordinary publication candidate");
        }
        try {
            return OrdinaryInitialCandidate.parseFrom(bytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Invalid original Native publication candidate", malformed);
        }
    }

    PrepareDistributedWriteResult prepare(WorkerCatalogRuntime catalogs, PrepareDistributedWriteRequest request,
            Runnable requireFence) {
        requireFence.run();
        if (!unconfirmed.isEmpty()) throw new IllegalStateException("Original Native preparation drain is unconfirmed");
        if (!request.hasOrdinaryTargetWorker() || !admittedWorker.test(request.getOrdinaryTargetWorker())
                || !workerId.equals(request.getOrdinaryTargetWorkerId()) || workerId.isBlank()) {
            throw new IllegalArgumentException("Original preparation did not select this registered Worker process");
        }
        var confirmed = transport.reopen(request);
        var wire = confirmed.wire();
        var originalOutput = request.getOutputBinding().getLance().getOrdinaryFile();
        if (confirmed.publication().baseManifest().isPresent() != wire.hasBaseManifest()
                || originalOutput.hasBaseManifest() != wire.hasBaseManifest()
                || (originalOutput.hasBaseManifest()
                        && !originalOutput.getBaseManifest().equals(wire.getBaseManifest()))) {
            throw new IllegalArgumentException("Original Coordinator proof differs from the admitted base receipt");
        }
        requireFence.run();
        var lease = catalogs.leaseConfirmedOrdinaryPublication(registeredEndpoint.get(), confirmed.invocation(),
                confirmed.publication(), request);
        long granted = 0;
        boolean joined = true;
        try {
            granted = memory.reserve(NATIVE_RESERVATION_BYTES);
            if (granted != NATIVE_RESERVATION_BYTES) throw new ControlAdmissionRejectedException();
            requireFence.run();
            var local = lease.storageBinding();
            joined = false;
            var candidate = nativePreparation.prepareOrdinaryInitialCandidate(request, wire, local);
            joined = true;
            if (OrdinaryPublicationWire.requireCandidate(candidate).getRows() != confirmed.publication().rows()) {
                throw new IllegalStateException("SDK output differs from original bounded publication");
            }
            requireFence.run();
            var settled = transport.complete(request, candidate);
            return receiptOnly(request, settled);
        } finally {
            if (joined) {
                try {
                    if (granted > 0) memory.unreserve(granted);
                } finally {
                    lease.close();
                }
            } else {
                // An interrupted unjoined SDK may still own the exact reads and their reserved memory.
                unconfirmed.add(lease);
            }
        }
    }

    /** Never copy native bytes, metadata pages, unknown fields or untrusted response payloads into the HTTP result. */
    private static PrepareDistributedWriteResult receiptOnly(PrepareDistributedWriteRequest request,
            PrepareDistributedWriteResult settled) {
        if (!settled.getSdkJoined()
                || settled.getOutcome() != WritePreparationOutcome.WRITE_PREPARATION_OUTCOME_PREPARED
                || !request.getCommitFingerprint().equals(settled.getCommitFingerprint())
                || !request.getInvocationId().equals(settled.getInvocationId())) {
            throw new IllegalStateException("Original Coordinator did not confirm settlement of this invocation");
        }
        return PrepareDistributedWriteResult.newBuilder().setSdkJoined(true).setOutcome(settled.getOutcome())
                .setInvocationId(request.getInvocationId())
                .setCommitFingerprint(request.getCommitFingerprint()).build();
    }

    @Override public void close() {
        if (!unconfirmed.isEmpty()) {
            throw new IllegalStateException("Native preparation has not proved joined shutdown");
        }
    }
}
