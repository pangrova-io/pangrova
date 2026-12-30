package org.pangrova.coordinator.metadata;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.exception.NativeDatasetWorkerUnavailableException;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.NativeObservation;
import org.pangrova.protocol.catalog.RealtimeEventPublicationAuthority.TerminalReceipt;
import org.pangrova.protocol.catalog.RealtimeEventTaskContract;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.LanceRealtimeEventPublishRequest;
import org.pangrova.protocol.v2.LanceRealtimeEventPublishResult;
import org.pangrova.protocol.v2.LanceRealtimeEventStoreObserveRequest;
import org.pangrova.protocol.v2.LanceRealtimeEventStoreObserveResult;
import org.pangrova.protocol.v2.LanceRealtimeMergedBase;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import java.net.URI;
import java.net.URISyntaxException;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Original coordinator/catalog-side realtime operation over the existing Native control and registered Worker. */
@Internal
public final class WorkerRealtimeEventPublisher {
    private static final long NATIVE_EVENT_BYTES = 64L * 1024 * 1024;
    private static final long TIMEOUT_MS = 60_000;
    private final WorkerNativeDatasetControl.Dependencies dependencies;
    private final NativeDatasetControlClient client;
    private final RealtimeEventPublicationAuthority authority;
    private final java.util.concurrent.ConcurrentMap<String, RealtimeEventPublicationAuthority.Claim> callbacks =
            new java.util.concurrent.ConcurrentHashMap<>();
    private final Qualification qualification;
    private final java.util.function.Predicate<WorkerInfo> readyForPrivateControl;

    /** Separate same-version original release owner; ordinary, Blob, scalar and Dataset evidence is not used. */
    public record Qualification(String coordinatorArtifactSha256, String acceptanceEvidenceSha256,
            String nativeInventorySha256) {
        public Qualification {
            Sha256Digests.requireSha256(coordinatorArtifactSha256, "coordinatorArtifactSha256");
            Sha256Digests.requireSha256(acceptanceEvidenceSha256, "acceptanceEvidenceSha256");
            Sha256Digests.requireSha256(nativeInventorySha256, "nativeInventorySha256");
        }

        boolean qualified(List<WorkerInfo> workers) {
            // A heartbeat gap cannot disprove the installed release or its pending journal receipt.
            if (workers.stream().noneMatch(Qualification::activeCdcWorker)) {
                throw new NativeDatasetWorkerUnavailableException();
            }
            return workers.stream().anyMatch(this::eligible);
        }

        private static boolean activeCdcWorker(WorkerInfo worker) {
            return worker.healthState() == HealthState.ACTIVE && worker.cdcIngestSupported();
        }

        private boolean eligible(WorkerInfo worker) {
            return activeCdcWorker(worker) && worker.workerExecutionIdentity() != null
                    && Sha256Digests.equalSha256(nativeInventorySha256,
                            Sha256Digests.sha256Hex(worker.capabilityInventory().toByteArray()));
        }
    }

    /** The release installer supplies the independently observed running artifact, never a process default. */
    public WorkerRealtimeEventPublisher(String runningCoordinatorArtifactSha256, Qualification qualification,
            WorkerNativeDatasetControl.Dependencies dependencies, NativeDatasetControlClient client,
            RealtimeEventPublicationAuthority authority,
            java.util.function.Predicate<WorkerInfo> readyForPrivateControl) {
        if (!Sha256Digests.equalSha256(runningCoordinatorArtifactSha256, qualification.coordinatorArtifactSha256())) {
            throw new IllegalArgumentException("Realtime event qualification belongs to another running artifact");
        }
        this.qualification = qualification;
        this.readyForPrivateControl = Objects.requireNonNull(readyForPrivateControl);
        this.dependencies = Objects.requireNonNull(dependencies);
        this.client = Objects.requireNonNull(client);
        this.authority = Objects.requireNonNull(authority);
    }

    /** The same registered event channel; independent catalog authorization is required for every merge call. */
    public WorkerRealtimeMerge mergeControl() {
        return new WorkerRealtimeMerge(dependencies, client, worker ->
                qualification.eligible(worker) && readyForPrivateControl.test(worker));
    }

    /** Only an independently qualified active registered Native Worker can perform this separate operation. */
    public boolean qualified() {
        return qualification.qualified(dependencies.workers().get());
    }

    String observe(CatalogExecutionBinding catalog, SecurityContext security, AcceptedSourceSnapshot base,
            WriteAuthorizationReceipt authorization) {
        return observeStore(catalog, security, base, authorization).incarnation();
    }

    private record ObservedStore(String incarnation, Optional<LanceRealtimeMergedBase> mergedBase) { }

    private Optional<LanceRealtimeMergedBase> authorizedBase(AcceptedSourceSnapshot base, SecurityContext security,
            WriteAuthorizationReceipt authorization) {
        var proof = new RealtimeEventPublicationAuthority.Observation(base, security.getPrincipal(), authorization);
        return RealtimeEventPublicationAuthority.MergedBase.encode(base, authority.requireObservation(proof));
    }

    private ObservedStore observeStore(CatalogExecutionBinding catalog, SecurityContext security,
            AcceptedSourceSnapshot base, WriteAuthorizationReceipt authorization) {
        var original = authorizedBase(base, security, authorization);
        var worker = select();
        long deadline = deadline();
        var builder = LanceRealtimeEventStoreObserveRequest.newBuilder()
                .setAcceptedBase(SourceSnapshotCodec.encode(base, catalog)).setSecurity(security)
                .setTargetWorkerId(worker.workerId()).setTargetWorker(worker.workerExecutionIdentity().toProto())
                .setDeadlineEpochMs(deadline)
                .setWriteAuthorizationScope(ByteString.copyFrom(authorization.authorizationScope()));
        original.ifPresent(builder::setMergedBase);
        var request = builder.build();
        try {
            var result = client.call(endpoint(worker),
                    command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_REALTIME_EVENT_STORE_OBSERVE, request), deadline)
                    .getPayload().unpack(LanceRealtimeEventStoreObserveResult.class);
            if (!ProtocolChecksums.sha256(request.toByteArray()).getDigest().equals(result.getRequestSha256())
                    || result.getEventStoreIncarnation().isBlank()
                    || result.getEventStoreIncarnation().length() > 1024) {
                throw new IllegalStateException("Official event observation differs from its original request");
            }
            requireSameBase(authorizedBase(base, security, authorization), request.hasMergedBase(),
                    request.getMergedBase());
            return new ObservedStore(result.getEventStoreIncarnation(), original);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Original event observation is unconfirmed", malformed);
        }
    }

    CommittedWrite publish(CatalogExecutionBinding catalog, SecurityContext security,
            RealtimeCdcEventAllocation allocation, List<byte[]> fragments, DistributedWriteCommitContext context) {
        var owner = dependencies.fencer().get().currentAnchor(context.executionId());
        requireCurrent(owner);
        if (!security.getTenantId().equals(context.tenantId())
                || !security.getPrincipal().equals(context.principal())) {
            throw new IllegalStateException("Original current event journal publication is not available");
        }
        var claim = new RealtimeEventPublicationAuthority.Claim(owner, allocation, context);
        authority.begin(claim);
        if (callbacks.putIfAbsent(owner.executionId(), claim) != null) {
            throw new IllegalStateException("Concurrent realtime publication");
        }
        try {
            return publishOriginal(catalog, security, fragments, claim);
        } finally {
            callbacks.remove(owner.executionId(), claim);
        }
    }

    private CommittedWrite publishOriginal(CatalogExecutionBinding catalog, SecurityContext security,
            List<byte[]> fragments, RealtimeEventPublicationAuthority.Claim claim) {
        var context = claim.context();
        var owner = claim.owner();
        var allocation = claim.allocation();
        var staged = authority.requireVerifiedStages(claim);
        requireSameFragments(staged, fragments);
        // Empty source tasks still prove the actual original official event-store identity.
        var observed = observeStore(catalog, security, allocation.acceptedBase(), context.authorizationReceipt());
        if (!allocation.eventStoreIncarnation().equals(observed.incarnation())) {
            throw new IllegalStateException("Original event store incarnation changed before publication");
        }
        var output = RealtimeEventTaskContract.publication(claim,
                context.authorizationReceipt().declaration().table().toString()).wire();
        long rows = 0;
        for (var prepared : staged) {
            if (!prepared.stage().empty()) {
                requireCurrent(owner);
                rows = Math.addExact(rows,
                        publishStage(security, claim, output, prepared, observed));
            }
        }
        requireCurrent(owner);
        // Reobserve all exact immutable source evidence and current authority before the ordinary journal can ACK.
        var terminal = authority.requireVerifiedStages(claim);
        requireSameFragments(terminal, fragments);
        long terminalRows = 0;
        for (var prepared : terminal) {
            if (!prepared.stage().empty()) {
                terminalRows = Math.addExact(terminalRows, prepared.terminal().orElseThrow(() ->
                        new IllegalStateException("Original event publication lacks its complete terminal cohort"))
                        .matchedRows());
            }
        }
        if (terminalRows != rows) {
            throw new IllegalStateException("Original terminal event cohort differs from its observed rows");
        }
        if (!observed.equals(observeStore(catalog, security, allocation.acceptedBase(),
                context.authorizationReceipt()))) {
            throw new IllegalStateException("Original event store incarnation changed during publication");
        }
        requireCurrent(owner);
        authority.commit(claim);
        return CommittedWrite.append(rows);
    }

    private long publishStage(SecurityContext security, RealtimeEventPublicationAuthority.Claim claim,
            org.pangrova.protocol.v2.RealtimeEventOutputAllocation output,
            RealtimeEventPublicationAuthority.VerifiedStage prepared, ObservedStore observed) {
        var owner = claim.owner();
        String fingerprint = claim.context().commitFingerprint();
        var worker = select();
        long deadline = Math.min(deadline(), owner.expiresAt().toEpochMilli());
        if (deadline <= System.currentTimeMillis()) {
            throw new IllegalStateException("Original event publication deadline expired");
        }
        var stage = prepared.stage();
        var builder = LanceRealtimeEventPublishRequest.newBuilder().setOutput(output).setStage(stage.wire())
                .setSecurity(security).setExecutionId(owner.executionId())
                .setCommitFingerprint(ByteString.copyFrom(HexFormat.of().parseHex(fingerprint)))
                .setCurrentOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()))
                .setControlEpoch(dependencies.controlEpoch().getAsLong()).setTargetWorkerId(worker.workerId())
                .setTargetWorker(worker.workerExecutionIdentity().toProto()).setDeadlineEpochMs(deadline)
                .setNativeMemoryBytes(NATIVE_EVENT_BYTES)
                .setOriginalObjectReadBytes(prepared.originalObjectReadBytes());
        observed.mergedBase().ifPresent(builder::setMergedBase);
        prepared.terminal().ifPresent(terminal -> builder.setRetainedShardVersion(terminal.shardVersion())
                .setRetainedWriterEpoch(terminal.writerEpoch()));
        var request = builder.build();
        try {
            var result = client.call(endpoint(worker),
                    command(RuntimeCommandType.RUNTIME_COMMAND_TYPE_REALTIME_EVENT_PUBLISH, request), deadline)
                    .getPayload().unpack(LanceRealtimeEventPublishResult.class);
            if (!ProtocolChecksums.sha256(request.toByteArray()).getDigest().equals(result.getRequestSha256())
                    || !request.getStage().getContentSha256().equals(result.getFragmentSha256())
                    || output.getAcceptedBase().getVersion() != result.getBaseVersion()
                    || prepared.stage().original().rows() != result.getMatchedRows() || result.getWriterEpoch() <= 0
                    || result.getShardVersion() <= 0 || result.getInsertedRows() < 0
                    || result.getInsertedRows() > result.getMatchedRows()) {
                throw new IllegalStateException("Original official Native event freeze remains unconfirmed");
            }
            if (prepared.terminal().isPresent()) {
                var retained = prepared.terminal().orElseThrow();
                if (result.getShardVersion() != retained.shardVersion()
                        || result.getWriterEpoch() != retained.writerEpoch() || result.getInsertedRows() != 0) {
                    throw new IllegalStateException(
                            "Original terminal event requires its exact historical Native read");
                }
            } else {
                requireCurrent(owner);
                authority.recordTerminal(claim, request, terminalReceipt(claim, worker, stage, result));
            }
            return result.getMatchedRows();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Original Native event publication is unconfirmed", malformed);
        }
    }

    private static TerminalReceipt terminalReceipt(RealtimeEventPublicationAuthority.Claim claim, WorkerInfo worker,
            org.pangrova.protocol.catalog.RealtimeEventStageReceipts.PublicationStage stage,
            LanceRealtimeEventPublishResult result) {
        var owner = claim.owner();
        var workerIdentity = worker.workerExecutionIdentity();
        var observation = new NativeObservation(owner.ownerId(), owner.ownerIncarnation(), owner.fencingToken(),
                worker.workerId(), workerIdentity.admissionDomainId(), workerIdentity.incarnationId(),
                HexFormat.of().formatHex(result.getRequestSha256().toByteArray()), result.getInsertedRows());
        return new TerminalReceipt(claim.context().commitFingerprint(), stage.taskId(),
                Sha256Digests.sha256Hex(stage.encoded()), stage.original().contentSha256(),
                claim.allocation().eventStoreIncarnation(), stage.original().shardHex(), result.getBaseVersion(),
                result.getShardVersion(), result.getWriterEpoch(), result.getMatchedRows(), observation);
    }

    /** Existing registered mTLS endpoint verifies the same original command before any local Native I/O. */
    public RuntimeCommand requireProof(String workerId, WorkerExecutionIdentity peer, RuntimeCommand command)
            throws InvalidProtocolBufferException {
        if (!CanonicalProtocolIdentity.current().equals(command.getProtocol()) || command.hasAttempt()
                || command.getWorkerLocalStorageBindingsCount() != 0 || !command.getUnknownFields().asMap().isEmpty()
                || !command.getPayload().getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Original event proof needs a canonical local-free command");
        }
        switch (command.getCommandType()) {
            case RUNTIME_COMMAND_TYPE_REALTIME_EVENT_STORE_OBSERVE -> proveObservation(workerId, peer,
                    command.getPayload().unpack(LanceRealtimeEventStoreObserveRequest.class));
            case RUNTIME_COMMAND_TYPE_REALTIME_EVENT_PUBLISH -> provePublication(workerId, peer,
                    command.getPayload().unpack(LanceRealtimeEventPublishRequest.class));
            default -> throw new IllegalArgumentException("Not an original realtime event command");
        }
        return command;
    }

    private void proveObservation(String workerId, WorkerExecutionIdentity peer,
            LanceRealtimeEventStoreObserveRequest request) {
        requirePeer(workerId, peer, request.getTargetWorkerId(), request.getTargetWorker(),
                request.getDeadlineEpochMs());
        var base = SourceSnapshotCodec.decode(request.getAcceptedBase(), request.getAcceptedBase().getCatalog());
        if (!request.getUnknownFields().asMap().isEmpty()
                || !request.getSecurity().getTenantId().equals(base.tenant())) {
            throw new IllegalArgumentException("Original event observation differs from its accepted source");
        }
        var receipt = DeferredAuthorizationScopeCodec.decodeWriteReceipt(
                request.getWriteAuthorizationScope().toByteArray());
        requireSameBase(authorizedBase(base, request.getSecurity(), receipt),
                request.hasMergedBase(), request.getMergedBase());
    }

    static void requireSameBase(Optional<LanceRealtimeMergedBase> original, boolean present,
            LanceRealtimeMergedBase supplied) {
        if (original.isPresent() != present || (present && !original.orElseThrow().equals(supplied))) {
            throw new IllegalArgumentException("Realtime request differs from the authorized base revisions");
        }
    }

    private void provePublication(String workerId, WorkerExecutionIdentity peer,
            LanceRealtimeEventPublishRequest request) {
        requirePeer(workerId, peer, request.getTargetWorkerId(), request.getTargetWorker(),
                request.getDeadlineEpochMs());
        var owner = dependencies.fencer().get().currentAnchor(request.getExecutionId());
        requireCurrent(owner);
        var actual = request.getCurrentOwner();
        if (!request.getUnknownFields().asMap().isEmpty() || !owner.ownerId().equals(actual.getOwnerId())
                || !owner.ownerIncarnation().equals(actual.getOwnerIncarnation())
                || owner.fencingToken() != actual.getFencingToken()
                || dependencies.controlEpoch().getAsLong() != request.getControlEpoch()) {
            throw new IllegalStateException("Original event control owner changed");
        }
        var claim = callbacks.get(owner.executionId());
        if (claim == null || !claim.owner().ownerId().equals(owner.ownerId())
                || !claim.owner().ownerIncarnation().equals(owner.ownerIncarnation())
                || claim.owner().fencingToken() != owner.fencingToken()) {
            throw new IllegalStateException("No active original event invocation");
        }
        var context = claim.context();
        var output = request.getOutput();
        var base = claim.allocation().acceptedBase();
        var expected = RealtimeEventTaskContract.publication(claim,
                context.authorizationReceipt().declaration().table().toString()).wire();
        if (!output.equals(expected) || request.getNativeMemoryBytes() != NATIVE_EVENT_BYTES
                || !request.getCommitFingerprint().equals(
                        ByteString.copyFrom(HexFormat.of().parseHex(context.commitFingerprint())))
                || !request.getSecurity().getTenantId().equals(context.tenantId())
                || !request.getSecurity().getPrincipal().equals(context.principal())) {
            throw new IllegalArgumentException("Original event control differs from its exact immutable intent");
        }
        requireSameBase(authorizedBase(base, request.getSecurity(), claim.context().authorizationReceipt()),
                request.hasMergedBase(), request.getMergedBase());
        var verified = authority.requireVerifiedStages(claim);
        var selected = verified.stream().filter(stage -> !stage.stage().empty()
                && stage.stage().wire().equals(request.getStage())
                && stage.originalObjectReadBytes() == request.getOriginalObjectReadBytes()).findFirst()
                .orElseThrow(() -> new IllegalStateException(
                        "Original event stage has no exact durable VERIFIED receipt"));
        var retained = selected.terminal();
        if (retained.isPresent() ? request.getRetainedShardVersion() != retained.orElseThrow().shardVersion()
                || request.getRetainedWriterEpoch() != retained.orElseThrow().writerEpoch()
                : request.getRetainedShardVersion() != 0 || request.getRetainedWriterEpoch() != 0) {
            throw new IllegalStateException("Original terminal event request differs from its exact retained version");
        }
        requireCurrent(owner);
        if (retained.isEmpty()) authority.enterPublication(claim, request);
    }

    private void requirePeer(String workerId, WorkerExecutionIdentity peer, String target,
            org.pangrova.protocol.v2.WorkerExecutionIdentity identity, long deadline) {
        if (!workerId.equals(target) || !peer.toProto().equals(identity) || deadline <= System.currentTimeMillis()
                || dependencies.workers().get().stream().noneMatch(worker -> qualification.eligible(worker)
                        && workerId.equals(worker.workerId()) && peer.equals(worker.workerExecutionIdentity()))) {
            throw new IllegalStateException("Original event control requires its actual qualified registered Worker");
        }
    }

    private void requireCurrent(ExecutionAnchor owner) {
        if (owner.expiresAt().toEpochMilli() <= System.currentTimeMillis()
                || !dependencies.fencer().get().isCurrent(owner.executionId(), owner.fencingToken())) {
            throw new IllegalStateException("Original current event publication owner changed");
        }
    }

    private WorkerInfo select() {
        return dependencies.workers().get().stream().filter(qualification::eligible)
                .filter(readyForPrivateControl)
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(NativeDatasetWorkerUnavailableException::new);
    }

    private static URI endpoint(WorkerInfo worker) {
        try {
            return new URI("http", null, worker.host(), worker.httpPort(), "/v1/native-dataset/control", null, null);
        } catch (URISyntaxException malformed) {
            throw new IllegalArgumentException("Invalid registered event Worker endpoint", malformed);
        }
    }

    private static RuntimeCommand command(RuntimeCommandType type, com.google.protobuf.Message payload) {
        return RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setCommandType(type).setPayload(Any.pack(payload)).build();
    }

    private static long deadline() { return Math.addExact(System.currentTimeMillis(), TIMEOUT_MS); }

    private static void requireSameFragments(List<RealtimeEventPublicationAuthority.VerifiedStage> actual,
            List<byte[]> original) {
        if (actual.size() != original.size()) throw new IllegalArgumentException("Original event roster changed");
        for (int i = 0; i < original.size(); i++) {
            if (!Arrays.equals(actual.get(i).stage().encoded(), original.get(i))) {
                throw new IllegalArgumentException("Original event roster differs from the journaled publication");
            }
        }
    }
}
