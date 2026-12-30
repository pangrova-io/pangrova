package org.pangrova.coordinator.file.importing;

import org.pangrova.protocol.stage.ExactStagePreparationQualification;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;

import org.pangrova.coordinator.scheduler.contract.ManagedFilePreparationTransport;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.blob.ManagedFileRevision;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageImportPublication;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.rest.copy.preparation.PrepareStageImportRequest;
import org.pangrova.protocol.rest.file.StageImportSourceHttp;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.SecurityContext;
import org.pangrova.protocol.v2.SourcePreparationRequest;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.scheduler.api.enums.HealthState;

import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Objects;
import java.util.UUID;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import static org.pangrova.persistence.file.api.importing.ExactStagePreparation.preparationOwner;

/** One durable source admission, one private Worker owner, one actual I/O joined receipt. */
public final class StageImportPreparationDispatcher implements StageImportJobService.Preparation {
    private static final java.time.Duration PREPARATION_DEADLINE = java.time.Duration.ofMinutes(10);
    private final StageImportPublication imports;
    private final PreparationJournal journal;

    /** Persist the original before issuing a private capability. Read it under the recovering parent. */
    public interface PreparationJournal {
        StageImportStore.State confirmed(StageImportStore.State state, UserIdentity actor, ExecutionAnchor anchor);

        List<StageImportManifest.JoinedExactCopy> confirmedExact(StageImportManifest manifest,
                List<StageImportManifest.JoinedExactCopy> copies, UserIdentity actor, ExecutionAnchor anchor);

        StageImportAccess.Ticket reserve(StageImportManifest manifest, StageImportManifest.Source source,
                StageImportAccess.Attempt attempt,
                TaskStateEvent event, int copyTlsPort, UserIdentity actor, ExecutionAnchor anchor);

        List<StageImportAccess.Attempt> open(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor anchor);

        void joined(StageImportAccess.Request request, byte[] result, boolean success,
                UserIdentity actor, ExecutionAnchor anchor);

        void drained(StageImportManifest manifest, StageImportAccess.Attempt attempt, byte[] receipt,
                UserIdentity actor, ExecutionAnchor anchor);

        StageImportAccess.PredecessorIssuance predecessor(StageImportManifest manifest,
                StageImportAccess.Attempt attempt, UserIdentity actor, ExecutionAnchor anchor);
    }

    private final Supplier<List<WorkerInfo>> activeWorkers;
    private final ManagedFilePreparationTransport dispatcher;
    private final LongSupplier epoch;
    private final Optional<ExactStagePreparationQualification> exactQualification;

    /** Binds normal task-journal issuance and existing private Worker transport. */
    public StageImportPreparationDispatcher(StageImportStore imports, QueryStateJournal journal,
            WorkerManager workers, ManagedFilePreparationTransport dispatcher, LongSupplier epoch) {
        this(imports, journal, workers, dispatcher, epoch, Optional.empty());
    }

    /** Retains the original journal and transport while constraining placement to the accepted release. */
    public StageImportPreparationDispatcher(StageImportStore imports, QueryStateJournal journal,
            WorkerManager workers, ManagedFilePreparationTransport dispatcher, LongSupplier epoch,
            Optional<ExactStagePreparationQualification> exactQualification) {
        this(imports, workers, dispatcher, epoch, exactQualification, new Ordinary(imports, journal));
    }

    private record Ordinary(StageImportStore imports, QueryStateJournal journal) implements PreparationJournal {
        private Ordinary {
            Objects.requireNonNull(journal);
        }

        @Override
        public StageImportStore.State confirmed(StageImportStore.State state, UserIdentity actor,
                ExecutionAnchor anchor) {
            return state;
        }

        @Override
        public List<StageImportManifest.JoinedExactCopy> confirmedExact(StageImportManifest manifest,
                List<StageImportManifest.JoinedExactCopy> copies, UserIdentity actor, ExecutionAnchor anchor) {
            return copies;
        }

        @Override
        public StageImportAccess.Ticket reserve(StageImportManifest manifest, StageImportManifest.Source source,
                StageImportAccess.Attempt attempt, TaskStateEvent event, int copyTlsPort,
                UserIdentity actor, ExecutionAnchor anchor) {
            journal.appendTaskIssuancesSync(List.of(event));
            return imports.issue(manifest.importId(), manifest.sha256(), source.sha256(), attempt, actor, anchor);
        }

        @Override
        public List<StageImportAccess.Attempt> open(StageImportManifest manifest,
                UserIdentity actor, ExecutionAnchor anchor) {
            return imports.openAttempts(manifest.importId(), manifest.sha256(), actor, anchor);
        }

        @Override
        public void joined(StageImportAccess.Request request, byte[] result, boolean success,
                UserIdentity actor, ExecutionAnchor anchor) {
            imports.join(request, result, success, actor, anchor);
        }

        @Override
        public void drained(StageImportManifest manifest, StageImportAccess.Attempt attempt, byte[] receipt,
                UserIdentity actor, ExecutionAnchor anchor) {
            imports.closePredecessor(manifest.importId(), manifest.sha256(), attempt, receipt, actor, anchor);
        }

        @Override
        public StageImportAccess.PredecessorIssuance predecessor(StageImportManifest manifest,
                StageImportAccess.Attempt attempt, UserIdentity actor, ExecutionAnchor anchor) {
            return imports.predecessorIssuance(manifest.importId(), manifest.sha256(), attempt, actor, anchor);
        }
    }

    /** Private preparation uses its own durable original and the existing Worker transport. */
    public StageImportPreparationDispatcher(StageImportPublication imports, WorkerManager workers,
            ManagedFilePreparationTransport dispatcher, LongSupplier epoch,
            Optional<ExactStagePreparationQualification> exactQualification, PreparationJournal journal) {
        this.exactQualification = Objects.requireNonNull(exactQualification);
        this.imports = Objects.requireNonNull(imports);
        this.journal = Objects.requireNonNull(journal);
        this.activeWorkers = Objects.requireNonNull(workers)::getActiveWorkers;
        this.dispatcher = Objects.requireNonNull(dispatcher);
        this.epoch = Objects.requireNonNull(epoch);
    }

    @Override
    public StageImportStore.State confirmed(StageImportStore.State state, UserIdentity actor, ExecutionAnchor anchor) {
        return journal.confirmed(state, actor, anchor);
    }

    @Override
    public List<StageImportManifest.JoinedExactCopy> confirmedExact(StageImportManifest manifest,
            List<StageImportManifest.JoinedExactCopy> copies, UserIdentity actor, ExecutionAnchor anchor) {
        return journal.confirmedExact(manifest, copies, actor, anchor);
    }

    @Override
    public void recoverPredecessors(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor anchor) {
        recover(manifest, actor, anchor, true);
    }

    @Override
    public void signalCancellation(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor anchor) {
        recover(manifest, actor, anchor, false);
    }

    private void recover(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor anchor,
            boolean includeCleanup) {
        for (var attempt : journal.open(manifest, actor, anchor)) {
            if (!includeCleanup && attempt.cleanupOnly()) continue;
            var original = journal.predecessor(manifest, attempt, actor, anchor);
            if (!attempt.equals(original.attempt())) throw new IllegalStateException("Stage predecessor changed");
            var issued = issuance(original);
            var drain = dispatcher.recoverTaskDrain(issued).join();
            if (!drain.isSuccess()) throw new IllegalStateException("Stage preparation remains owned");
            journal.drained(manifest, attempt,
                    drain.executionDrainReceipt().toByteArray(), actor, anchor);
        }
    }

    @Override
    public StageImportManifest.VerifiedCopy prepare(StageImportManifest manifest, StageImportManifest.Source source,
            UserIdentity actor, ExecutionAnchor anchor) {
        dispatch(manifest, source, actor, anchor, StagePublicationMode.GOVERNED_CONTENT, false);
        var state = imports.read(manifest.importId(), manifest.sha256(), actor, anchor);
        return journal.confirmed(state, actor, anchor).verified().stream()
                .filter(copy -> copy.receipt().sourceSha256().equals(source.sha256())).findFirst()
                .orElseThrow(() -> new IllegalStateException("Joined Stage receipt is not durable"));
    }

    /** Private exact-only preparation; a joined revision is not a child write or public FILE read permit. */
    @Override
    public ManagedFileRevision prepareExact(StageImportManifest manifest, StageImportManifest.Source source,
            UserIdentity actor, ExecutionAnchor anchor) {
        var request = dispatch(manifest, source, actor, anchor, StagePublicationMode.EXACT_VERSIONED, false);
        return preparationOwner(imports).requireJoinedExactFile(request, actor, anchor);
    }

    @Override
    public void cleanupPending(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor anchor) {
        for (var pending : imports.pendingMultipart(manifest.importId(), manifest.sha256(), actor, anchor)) {
            dispatch(manifest, manifest.requireSource(pending.sourceSha256()), actor, anchor,
                    StagePublicationMode.GOVERNED_CONTENT, true);
        }
        if (!imports.pendingMultipart(manifest.importId(), manifest.sha256(), actor, anchor).isEmpty()) {
            throw new IllegalStateException("Managed multipart cleanup remains unresolved");
        }
    }

    private StageImportAccess.Request dispatch(StageImportManifest manifest, StageImportManifest.Source source,
            UserIdentity actor, ExecutionAnchor anchor, StagePublicationMode mode, boolean cleanupOnly) {
        if (manifest.publicationMode() != mode) {
            throw new IllegalArgumentException("Stage preparation mode differs from immutable manifest");
        }
        long heap = StageImportManifest.preparationHeapBytes(source.sizeBytes(), cleanupOnly);
        var worker = selectWorker(activeWorkers.get(), manifest.backendSha256(), mode, heap, source, cleanupOnly,
                exactQualification);
        var target = ManagedFilePreparationTransport.Target.from(worker);
        var taskId = "stage-source-" + UUID.randomUUID();
        long deadline = java.time.Instant.now().plus(PREPARATION_DEADLINE).toEpochMilli();
        var scope = new StageImportSourceHttp.Scope(manifest.tenantId(), manifest.principal(),
                manifest.importId(),
                manifest.sha256(), source.sha256(), manifest.executionId(), taskId, target.workerId(),
                target.workerExecutionIdentity().admissionDomainId(),
                target.workerExecutionIdentity().incarnationId(),
                anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                epoch.getAsLong(), deadline, mode, cleanupOnly);
        var command = command(scope, target, cleanupOnly ? 0 : source.sizeBytes());
        var checksum = ProtocolChecksums.sha256(command.toByteArray());
        var seal = TaskAdmissionSealRequest.newBuilder().setProtocol(command.getProtocol())
                .setAttempt(command.getAttempt()).setDeadlineEpochMs(deadline).setCanonicalRequestChecksum(checksum)
                .build();
        var attempt = new StageImportAccess.Attempt(manifest.executionId(), taskId, target.workerId(),
                scope.workerAdmissionDomain(), scope.workerIncarnation(), anchor.ownerId(), anchor.ownerIncarnation(),
                anchor.fencingToken(), scope.controlEpoch(), deadline,
                HexFormat.of().formatHex(checksum.getDigest().toByteArray()), scope.publicationMode(), cleanupOnly);
        var event = new TaskStateEvent(
                JournalEventContext.create(System.currentTimeMillis(), anchor.ownerId()),
                manifest.executionId(), taskId, target.workerId(), "SCHEDULED", 0, 0,
                new TaskIssuance(target.host(), worker.httpPort(), anchor.ownerIncarnation(),
                        anchor.fencingToken(), seal.toByteArray()));
        // No HTTP admission until both original journal issuance and the private nonce are durably committed.
        var ticket = journal.reserve(manifest, source, attempt, event, target.copyTaskTlsPort(), actor, anchor);
        var request = new StageImportAccess.Request(manifest.importId(), manifest.sha256(), source.sha256(),
                attempt, ticket);
        var response = dispatcher.prepareManagedFile(PrepareStageImportRequest.from(command,
                new StageImportSourceHttp.Request(ticket.bearer(), scope, attempt.admissionSha256())), target);
        if (!response.getIoJoined()) throw new IllegalStateException("Stage preparation has not joined I/O");
        journal.joined(request, response.toByteArray(), response.hasSource(), actor, anchor);
        if (cleanupOnly) {
            if (response.hasSource() || imports.pendingMultipart(manifest.importId(), manifest.sha256(), actor, anchor)
                    .stream().anyMatch(value -> value.sourceSha256().equals(source.sha256()))) {
                throw new IllegalStateException("Managed multipart cleanup outcome is not established");
            }
        } else if (!response.hasSource()) {
            throw new IllegalStateException("Stage source preparation did not succeed");
        }
        return request;
    }

    /** Current durable membership must establish the exact Java operation and root, never just a TLS port. */
    static WorkerInfo selectWorker(List<WorkerInfo> workers, String backendSha256,
            StagePublicationMode mode, long heapBytes, StageImportManifest.Source source, boolean cleanupOnly) {
        return selectWorker(workers, backendSha256, mode, heapBytes, source, cleanupOnly, Optional.empty());
    }

    static WorkerInfo selectWorker(List<WorkerInfo> workers, String backendSha256, StagePublicationMode mode,
            long heapBytes, StageImportManifest.Source source, boolean cleanupOnly,
            Optional<ExactStagePreparationQualification> exactQualification) {
        if (exactQualification.isPresent() && (mode != StagePublicationMode.EXACT_VERSIONED
                || !Sha256Digests.equalSha256(exactQualification.orElseThrow().backendSha256(), backendSha256))) {
            throw new IllegalStateException("Stage manifest differs from the accepted exact FILE destination");
        }
        String mimeType = StageImportManifest.mimeType(source.relativePath());
        return workers.stream()
                .filter(w -> w.healthState() == HealthState.ACTIVE
                        && w.copyTaskTlsPort() > 0 && w.availableMemoryBytes() >= heapBytes
                        && w.stagePreparation() != null && w.stagePreparation().matches(mode, backendSha256)
                        && (cleanupOnly || w.stagePreparation().supportsSource(source.sizeBytes(), mimeType)))
                .filter(w -> exactQualification.isEmpty()
                        || exactQualification.orElseThrow().matchesInventory(w.capabilityInventory()))
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(() -> new IllegalStateException("No matching private Stage preparation Worker available"));
    }

    static SourcePreparationRequest command(StageImportSourceHttp.Scope scope,
            ManagedFilePreparationTransport.Target target, long bytes) {
        long read = Math.multiplyExact(bytes, 2);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(scope.executionId()).setTaskId(scope.taskId())
                .setPlanEpoch(1).setFencingToken((1L << 32) | 1L).setControlEpoch(scope.controlEpoch())
                .setWorkerExecutionIdentity(target.workerExecutionIdentity().toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(scope.ownerId())
                        .setOwnerIncarnation(scope.ownerIncarnation())
                        .setFencingToken(scope.ownerFencingToken()));
        return SourcePreparationRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setSecurity(SecurityContext.newBuilder()
                        .setTenantId(scope.tenantId()).setPrincipal(scope.principal()))
                .setSourceCommandSha256(Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                        .setDigest(com.google.protobuf.ByteString.copyFrom(
                                HexFormat.of().parseHex(scope.commandSha256()))))
                .setResourceGrant(StageResourceGrant.newBuilder().setGrantId(scope.taskId() + ":prepare")
                        .setCpuSlots(1)
                        .setJvmHeapBytes(StageImportManifest.preparationHeapBytes(bytes, scope.cleanupOnly()))
                        .setObjectStoreReadBytes(read)
                        .setObjectStoreWriteBytes(bytes).setSpillBytes(bytes))
                .setDeadlineEpochMs(scope.deadlineEpochMs())
                .build();
    }

    private static TaskStateEvent issuance(StageImportAccess.PredecessorIssuance previous) {
        var attempt = previous.attempt();
        var original = previous.original();
        return new TaskStateEvent(new JournalEventContext(original.eventId(), previous.timestampMs(),
                attempt.ownerId()), attempt.executionId(), attempt.taskId(), attempt.workerId(),
                "SCHEDULED", 0, 0, new TaskIssuance(previous.workerHost(), previous.workerHttpPort(),
                        attempt.ownerIncarnation(), attempt.fencingToken(), original.admissionSeal()));
    }
}
