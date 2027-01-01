package org.pangrova.worker.dataset;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.NativeRealtimeHistoryReadCodec;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveRequest;
import org.pangrova.protocol.v2.LanceRealtimeHistoryObserveResult;
import org.pangrova.protocol.v2.LanceRealtimeHistoryPhysicalMember;
import org.pangrova.protocol.v2.LanceRealtimeHistoryRequirement;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.worker.catalog.CatalogControlLease;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.exception.ControlAdmissionRejectedException;
import org.pangrova.worker.exception.ControlDeadlineExceededException;
import org.pangrova.worker.file.ObjectStoreAccessorFactory;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.memory.AllocationListener;
import org.pangrova.worker.task.TaskManager;

import java.io.IOException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.function.Predicate;

/** Separate private read-only owner. The native SDK derives fixed physical names;
 * the existing shared filesystem independently observes their exact provider versions. */
@Internal
@ThreadSafe
public final class NativeRealtimeHistoryControl implements AutoCloseable {
    private static final int HASH_WINDOW = 64 * 1024;

    private final String workerId;
    private final NativeDatasetTaskAuthority taskAuthority;
    private final NativeRealtimeEventControl.OriginalProof authority;
    private final WorkerCatalogRuntime catalogs;
    private final AllocationListener allocation;
    private final ObjectStoreAccessorFactory readStores;
    private final Predicate<AcceptedSourceSnapshot> qualified;
    private CatalogControlLease unconfirmed;

    /** Independently trusted release evidence, bound to the exact advertised Worker inventory. */
    public record Qualification(String acceptanceEvidenceSha256, String nativeInventorySha256) {
        public Qualification {
            if (!Sha256Digests.isSha256Hex(acceptanceEvidenceSha256)
                    || !Sha256Digests.isSha256Hex(nativeInventorySha256)) {
                throw new IllegalArgumentException("Expected original retained event release evidence");
            }
        }

        /** Requires the exact independently accepted registered Native inventory. */
        public void requireInventory(String advertised) {
            var inventory = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(advertised);
            if (!Sha256Digests.matchesSha256(inventory.toByteArray(), nativeInventorySha256)) {
                throw new IllegalStateException("Retained event release differs from the registered Native inventory");
            }
        }

        public boolean supports(AcceptedSourceSnapshot source) {
            return source.datasetUri().startsWith("s3://")
                    && Sha256Digests.isSha256Hex(source.exactRevisionScopeSha256());
        }
    }

    /** Only the actual independently qualified read-only release owner installs this role. */
    public NativeRealtimeHistoryControl(String workerId, TaskManager tasks, WorkerCatalogRuntime catalogs,
            AllocationListener allocation, ObjectStoreAccessorFactory readStores,
            Predicate<AcceptedSourceSnapshot> qualified, NativeRealtimeEventControl.OriginalProof authority) {
        if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Actual Worker ID required");
        this.workerId = workerId;
        this.taskAuthority = new NativeDatasetTaskAuthority(tasks);
        this.catalogs = Objects.requireNonNull(catalogs);
        this.allocation = Objects.requireNonNull(allocation);
        this.readStores = Objects.requireNonNull(readStores);
        this.qualified = Objects.requireNonNull(qualified);
        this.authority = Objects.requireNonNull(authority);
        if (!CanonicalProtocolIdentity.current().equals(NativeCapabilityLoader.loadInventory().inventory()
                .getProtocol())) {
            throw new IllegalStateException("Retained event history requires the actual matching Native inventory");
        }
    }

    synchronized byte[] observe(RuntimeCommand command) throws InvalidProtocolBufferException {
        if (unconfirmed != null) {
            throw new IllegalStateException("Original retained event read drain is unconfirmed");
        }
        var original = requireRequest(command);
        var source = NativeRealtimeHistoryReadCodec.requireObservation(original, false);
        if (!qualified.test(source)) {
            throw new IllegalStateException("Original retained event read profile is not independently qualified");
        }
        // An independently enrolled reader may have seen no ordinary task.
        // Confirm the original command before learning its epoch or opening storage.
        requireTarget(original);
        long deadline = original.getDeadlineEpochMs();
        long epoch = original.getControlEpoch();
        taskAuthority.confirmOriginalCommand(() -> authority.requireOriginal(command, deadline), deadline, epoch);
        requireCurrent(original);
        var accepted = original.getStage().getAcceptedBase();
        var lease = catalogs.leaseControl(accepted.getCatalog(), original.getSecurity(), Optional.empty());
        long reserved = 0;
        var state = new ReadState(original.getPhysicalReadBytes());
        try {
            requireStorage(source, original, lease);
            var location = WorkerStorageRevisionScope.sourceLocation(source.datasetUri(),
                    accepted.getExactRevisionScopeSha256(), lease.storageBinding());
            var accessor = readStores.accessor(location.profile());
            if (!accessor.supportsExactVersionReads()) {
                throw new IllegalStateException("Original event read has no immutable provider reader");
            }
            long requested = Math.addExact(original.getMetadataBytes(), original.getNativeMemoryBytes());
            reserved = allocation.reserve(requested);
            if (reserved != requested) throw new ControlAdmissionRejectedException();
            return observeSteps(command, original, source, lease, location, accessor, state);
        } finally {
            if (state.joined) {
                try {
                    if (reserved > 0) allocation.unreserve(reserved);
                } finally {
                    lease.close();
                }
            } else {
                unconfirmed = lease;
            }
        }
    }

    private byte[] observeSteps(RuntimeCommand command, LanceRealtimeHistoryObserveRequest original,
            AcceptedSourceSnapshot source, CatalogControlLease lease, ObjectLocation location,
            ObjectStoreAccessor accessor, ReadState state) throws InvalidProtocolBufferException {
        var roster = new TreeMap<String, LanceRealtimeHistoryPhysicalMember>();
        for (var pinned : original.getObservedMembersList()) {
            roster.put(pinned.getReceipt().getRelativePath(), pinned);
        }
        for (int step = 0; step < NativeRealtimeHistoryReadCodec.MAX_STEPS; step++) {
            requireCurrent(original);
            var request = original.toBuilder().clearObservedMembers().setPhysicalReadBytes(state.remaining)
                    .addAllObservedMembers(roster.values()).build();
            NativeRealtimeHistoryReadCodec.requireObservation(request, true);
            var response = call(command, request, lease, state);
            if (!response.getSuccess()) return response.toByteArray();
            var result = response.getPayload().unpack(LanceRealtimeHistoryObserveResult.class);
            NativeRealtimeHistoryReadCodec.requireNativeResult(request, result);
            // Successful Native command joined its actual original async callbacks before reporting bytes.
            state.joined = true;
            state.charge(result.getRequestedPhysicalReadBytes());
            requireCurrent(original);
            if (result.getComplete()) {
                return complete(original, request, result, state, lease, location, accessor);
            }
            for (var need : result.getRequirementsList()) {
                var member = observeMember(original, source, need, lease, location, accessor, state);
                if (roster.putIfAbsent(member.getReceipt().getRelativePath(), member) != null) {
                    throw new IllegalStateException("Original history SDK repeated a frozen dependency");
                }
            }
        }
        throw new IllegalStateException("Official history planning did not close within its original bounded steps");
    }

    private static RuntimeCommandResponse call(RuntimeCommand command,
            LanceRealtimeHistoryObserveRequest request, CatalogControlLease lease, ReadState state)
            throws InvalidProtocolBufferException {
        state.joined = false;
        byte[] bytes = NativeRuntime.nativeCommand(0, command.toBuilder().setPayload(Any.pack(request))
                .addWorkerLocalStorageBindings(lease.storageBinding()).build().toByteArray());
        if (bytes == null || bytes.length == 0 || bytes.length > NativeDatasetControlService.MAX_REQUEST_BYTES) {
            throw new IllegalStateException("Retained event Native response exceeds its canonical bound");
        }
        var response = RuntimeCommandResponse.parseFrom(bytes);
        if (!response.getSuccess() && !response.hasError()) {
            throw new IllegalStateException("Retained event Native result has no joined outcome");
        }
        return response;
    }

    private byte[] complete(LanceRealtimeHistoryObserveRequest original, LanceRealtimeHistoryObserveRequest step,
            LanceRealtimeHistoryObserveResult result, ReadState state, CatalogControlLease lease,
            ObjectLocation location, ObjectStoreAccessor accessor) {
        var through = Instant.ofEpochMilli(original.getRetentionUntilEpochMs());
        Instant minimum = Instant.MAX;
        for (var receipt : NativeRealtimeHistoryReadCodec.completedOriginalObjects(step, result)) {
            requireCurrent(original);
            lease.requireDatasetLocation(receipt.uri());
            var retained = accessor.requireImmutableRetentionThrough(location, receipt.revision(), through);
            if (retained.isBefore(through)) {
                throw new IllegalStateException("Original history version does not cover its fixed retention");
            }
            if (retained.isBefore(minimum)) minimum = retained;
        }
        requireCurrent(original);
        var completed = result.toBuilder().setRequestSha256(ProtocolChecksums.sha256(original.toByteArray())
                .getDigest()).setRequestedPhysicalReadBytes(original.getPhysicalReadBytes() - state.remaining)
                .setImmutableRetentionUntilEpochMs(minimum.toEpochMilli()).build();
        return RuntimeCommandResponse.newBuilder().setSuccess(true).setPayload(Any.pack(completed))
                .build().toByteArray();
    }

    private LanceRealtimeHistoryPhysicalMember observeMember(LanceRealtimeHistoryObserveRequest original,
            AcceptedSourceSnapshot source, LanceRealtimeHistoryRequirement need, CatalogControlLease lease,
            ObjectLocation location, ObjectStoreAccessor accessor, ReadState state) {
        requireCurrent(original);
        String path = need.getRelativePath();
        lease.requireDatasetLocation(source.datasetUri() + "/" + path);
        var first = observeExact(accessor, location, path);
        if (need.hasAlternateRelativePath()) {
            String alternate = need.getAlternateRelativePath();
            lease.requireDatasetLocation(source.datasetUri() + "/" + alternate);
            var second = observeExact(accessor, location, alternate);
            if (first.isPresent() == second.isPresent()) {
                throw new IllegalStateException("Original official v1 metadata has no unique exact location");
            }
            if (second.isPresent()) {
                path = alternate;
                first = second;
            }
        }
        var exact = first.orElseThrow(() -> new IllegalStateException(
                "Original official retained history member is unavailable"));
        if (exact.sizeBytes() <= 0 || (need.hasExpectedBytes() && exact.sizeBytes() != need.getExpectedBytes())) {
            throw new IllegalStateException("Original official history extent differs from its observed provider");
        }
        state.charge(exact.sizeBytes());
        String hash = hashExact(original, accessor, location, path, exact);
        requireCurrent(original);
        var member = new CatalogObjectMembership.ExactReceipt(source.datasetUri() + "/" + path, exact, hash);
        return NativeRealtimeHistoryReadCodec.member(source, member, need.getFormatMetadata());
    }

    private static Optional<ExactObjectRevision> observeExact(ObjectStoreAccessor accessor,
            ObjectLocation location, String path) {
        try {
            return Optional.of(accessor.headExactVersion(location, path));
        } catch (PangrovaException e) {
            if (e.getErrorCode() == PangrovaErrorCode.FILE_OBJECT_NOT_FOUND) return Optional.empty();
            throw e;
        }
    }

    private String hashExact(LanceRealtimeHistoryObserveRequest original, ObjectStoreAccessor accessor,
            ObjectLocation location, String path, ExactObjectRevision exact) {
        var digest = Sha256Digests.sha256();
        byte[] scratch = new byte[HASH_WINDOW];
        long offset = 0;
        while (offset < exact.sizeBytes()) {
            requireCurrent(original);
            int count = (int) Math.min(exact.sizeBytes() - offset, scratch.length);
            try (var input = accessor.openRevisionRange(location, exact, offset, count)) {
                if (input.readNBytes(scratch, 0, count) != count || input.read() != -1) {
                    throw new IllegalStateException("Original history exact range differs from its immutable extent");
                }
            } catch (IOException error) {
                throw new IllegalStateException("Original history independent read remains unconfirmed", error);
            }
            digest.update(scratch, 0, count);
            offset += count;
        }
        var actual = accessor.statRevision(location, exact);
        if (!path.equals(actual.path()) || actual.size() != exact.sizeBytes()
                || !exact.versionId().equals(actual.immutableVersionId())) {
            throw new IllegalStateException("Original history object revision changed during observation");
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private LanceRealtimeHistoryObserveRequest requireRequest(RuntimeCommand command)
            throws InvalidProtocolBufferException {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getWorkerLocalStorageBindingsCount() != 0
                || !command.getUnknownFields().asMap().isEmpty()
                || command.getCommandType() != RuntimeCommandType.RUNTIME_COMMAND_TYPE_LANCE_REALTIME_HISTORY_OBSERVE
                || !command.getPayload().getUnknownFields().asMap().isEmpty()
                || !command.getPayload().is(LanceRealtimeHistoryObserveRequest.class)) {
            throw new IllegalArgumentException(
                    "Retained event observation requires the original private query envelope");
        }
        return command.getPayload().unpack(LanceRealtimeHistoryObserveRequest.class);
    }

    private void requireStorage(AcceptedSourceSnapshot source, LanceRealtimeHistoryObserveRequest original,
            CatalogControlLease lease) {
        var storage = lease.storageBinding();
        if (!storage.hasS3() || storage.hasOss() || storage.hasOrdinaryOssWritePolicy()
                || storage.hasQualifiedLanceOssBlobWrite()) {
            throw new IllegalArgumentException("Retained event observation requires its original read-only S3 scope");
        }
        lease.requireDatasetLocation(source.datasetUri());
        WorkerStorageRevisionScope.requireSourceSnapshot(original.getStage().getAcceptedBase(), storage);
        lease.requireDatasetLocation(source.datasetUri() + "/" + original.getManifest().getRelativePath());
        lease.requireDatasetLocation(source.datasetUri() + "/" + original.getStage().getStagedFragment()
                .getRelativePath());
    }

    private void requireTarget(LanceRealtimeHistoryObserveRequest original) {
        if (!workerId.equals(original.getTargetWorkerId())
                || !taskAuthority.workerExecutionIdentity().toProto().equals(original.getTargetWorker())) {
            throw new IllegalArgumentException("Retained event observation differs from the actual registered Worker");
        }
        if (original.getDeadlineEpochMs() <= System.currentTimeMillis()) {
            throw new ControlDeadlineExceededException();
        }
    }

    private void requireCurrent(LanceRealtimeHistoryObserveRequest original) {
        requireTarget(original);
        taskAuthority.verifyControlEpochForAdmission(original.getControlEpoch());
        taskAuthority.verifyExecutionOwnerForControl(original.getExecutionId(), original.getExecutionOwner());
    }

    private static final class ReadState {
        private long remaining;
        private boolean joined = true;

        private ReadState(long bytes) { this.remaining = bytes; }

        private void charge(long bytes) {
            if (bytes <= 0 || bytes > remaining) {
                throw new IllegalStateException("Original retained event physical read budget is exhausted");
            }
            remaining -= bytes;
        }
    }

    @Override public synchronized void close() {
        if (unconfirmed != null) {
            throw new IllegalStateException("Original retained event observer has not confirmed its drain");
        }
        readStores.close();
    }
}
