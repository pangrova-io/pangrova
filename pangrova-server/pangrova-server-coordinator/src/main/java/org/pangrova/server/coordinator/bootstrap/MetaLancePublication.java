package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.coordinator.exception.NativeDatasetControlRpcException;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.OrdinaryPublicationDispatch;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.LanceApproval;
import org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.StageApproval;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metastore.client.LanceOrdinarySlotClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.WriteQualityRules.Permit;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Candidate;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects.Session;
import org.pangrova.protocol.catalog.LanceOrdinaryPreparationRequest.Authenticated;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.scheduler.api.enums.HealthState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.Comparator;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority.FrozenStagePreparation;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/** Routes private callbacks only while the original Meta-issued Native invocation is in flight. */
@ThreadSafe
final class MetaLancePublication implements OrdinaryFileCustodyExchange.Publications {
    private static final Logger LOG = LoggerFactory.getLogger(MetaLancePublication.class);
    private static final Duration BUDGET = Duration.ofMinutes(1);
    private final CoordinatorMetaRuntime runtime;
    private final WorkerManager workers;
    private volatile OrdinaryFileDeployment.Roster roster;
    @FunctionalInterface
    interface PrepareTransport {
        void send(OrdinaryPublicationDispatch dispatch, NativeDatasetControlClient client);
    }

    private final Supplier<NativeDatasetControlClient> controls;
    private final PrepareTransport prepareTransport;
    private final ConcurrentMap<String, Pending> active = new ConcurrentHashMap<>();

    MetaLancePublication(CoordinatorMetaRuntime runtime, WorkerManager workers,
            Supplier<NativeDatasetControlClient> controls) {
        this(runtime, workers, controls, OrdinaryPublicationDispatch::send);
    }

    MetaLancePublication(CoordinatorMetaRuntime runtime, WorkerManager workers,
            Supplier<NativeDatasetControlClient> controls, PrepareTransport prepareTransport) {
        this.prepareTransport = Objects.requireNonNull(prepareTransport);
        this.runtime = Objects.requireNonNull(runtime);
        this.workers = Objects.requireNonNull(workers);
        this.controls = Objects.requireNonNull(controls);
    }

    boolean enrolled() {
        var selected = roster;
        return selected != null && !selected.peers().isEmpty();
    }

    /** Only compares the actual immutable roster installed on this running publication owner. */
    boolean matchesRoster(OrdinaryFileDeployment.Roster expected) {
        var selected = roster;
        return selected != null && selected.equals(expected) && !selected.peers().isEmpty();
    }

    org.pangrova.metastore.client.SourcePublicationIntentCodec.StageWorker originalReaderWorker(WorkerInfo actual,
            org.pangrova.coordinator.metadata.WorkerNativeDatasetControl.GenesisRole role,java.time.Instant deadline){
        var peers=java.util.Objects.requireNonNull(roster,"No enrolled original Native dataset Workers");
        var candidates=peers.peers().entrySet().stream().filter(e->NativeDatasetControlBootstrap.matchesRegisteredPeer(e.getValue(),actual)).toList();
        if(candidates.size()!=1 || role.workers().stream().noneMatch(w->w.workerExecutionIdentity().equals(actual.workerExecutionIdentity())))
            throw new SecurityException("No unique enrolled original Blob reader Worker");
        var e=candidates.get(0);return runtime.workerRegistry().existingNativeStage(
            com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(e.getKey())),e.getValue(),
            com.google.protobuf.ByteString.copyFrom(java.util.HexFormat.of().parseHex(role.release().inventorySha256())),deadline);
    }
    synchronized void enroll(OrdinaryFileDeployment.Roster peers) {
        if (roster != null) throw new IllegalStateException("Private Lance enrollment cannot be replaced");
        roster = Objects.requireNonNull(peers);
    }

    CommittedWrite publish(Permit permit, LanceApproval approval, WriteCommitEntry intent,
            MetaWriteJournal.Selected selected) {
        if (!selected.permit().equals(permit)) throw new SecurityException("Changed Lance write authorization");
        selected.requireCommit(intent.commitContext());
        if (approval instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval genesis) {
            try (var client=controls.get()) {
                var stage=MetaLanceInsert.accepted(approval).genesisStage(runtime,intent,roster,client);
                return stage.publish(stage.prepare(),genesis,selected);
            } catch (java.io.IOException unresolved) {
                throw new java.io.UncheckedIOException("Original GENESIS publication could not be confirmed", unresolved);
            }
        }
        var frozen = frozenStage(approval, intent);
        var owner = permit.original().owner().anchor();
        var limit = MetaCallDeadline.absoluteAfter(BUDGET);
        var deadline = owner.expiresAt().isBefore(limit) ? owner.expiresAt() : limit;
        var workflow = MetaCallDeadline.start(deadline, BUDGET);
        var verified = MetaLanceWinners.require(runtime, approval, intent);
        var worker = select(verified, frozen);
        var dispatch = OrdinaryPublicationDispatch.elected(worker, verified.security(), intent, owner,
                deadline.toEpochMilli(), runtime.executionAuthorityEpoch(), verified.publication().reservation(), frozen);
        var original = new LanceOrdinaryPublicationInvocation(dispatch.invocation(), verified.publication(), frozen);
        var descriptor = approval.catalog().getDescriptor();
        var deployment = new SourceCatalogDeployment(descriptor.name(), descriptor.incarnationId(),
                descriptor.revision());
        var pending = new Pending(permit, approval, original, verified, worker,
                deployment, deadline, workflow);
        pending.issue();
        var id = original.issuance().invocationId();
        if (active.putIfAbsent(id, pending) != null) throw new SecurityException("Duplicate Native invocation");
        try (var client = controls.get()) {
            pending.requireCurrent();
            try {
                prepareTransport.send(dispatch, client);
            } catch (NativeDatasetControlRpcException uncertain) {
                // A lost marker cannot revoke the sealed pair. Never issue a second Native command.
                if (pending.sealed == null) throw uncertain;
                LOG.warn("event=lance_sealed_marker_missing queryId={}", intent.queryId(), uncertain);
            }
        } finally {
            pending.phase.set(Phase.CLOSED);
            active.remove(id, pending);
        }
        return pending.publish(selected);
    }

    private Optional<FrozenStagePreparation> frozenStage(LanceApproval approval, WriteCommitEntry intent) {
        if (!(approval instanceof StageApproval stage) || stage.permit().frozenNativeWriter().isEmpty()) {
            return Optional.empty();
        }
        var permit = stage.permit();
        var row = new MetaStageImportIntents(runtime).owned(permit.importId(), permit.parentAnchor());
        var child = row.stored().publication().child();
        var original = MetaStageNativePlacement.selected(child).orElseThrow(
                () -> new SecurityException("Missing original Stage native writer"));
        var manifest = row.job().manifest().orElseThrow();
        var writer = permit.frozenNativeWriter().orElseThrow();
        if (row.stored().cancelRequested() || row.stored().aborted() || row.job().terminal().isPresent()
                || !child.getStarted() || !child.getNativeDispatchAuthorized() || !child.hasInspectedTableVersion()
                || child.getInspectedTableVersion() != permit.baseVersion() || child.getBaseVersion() != permit.baseVersion()
                || !manifest.sha256().equals(permit.manifestSha256()) || !manifest.tenantId().equals(intent.tenantId())
                || !manifest.principal().equals(intent.principal()) || !original.childExecutionId().equals(intent.queryId())
                || !original.rowManifestSha256().equals(permit.rowManifestSha256())
                || !MetaStageChildCommits.hex(child.getSqlSha256()).equals(permit.sqlSha256())
                || !row.job().submission().destination().target().fileColumn().equals(permit.fileColumn())
                || !original.workerId().equals(writer.workerId()) || !original.workerInventorySha256().equals(writer.inventorySha256())
                || !original.workerAdmissionDomainId().toString().equals(writer.admissionDomainId())
                || !original.workerIncarnationId().toString().equals(writer.incarnationId())) {
            throw new SecurityException("Native append differs from its original fenced Stage input");
        }
        return Optional.of(FrozenStagePreparation.fromPersisted(permit.fileColumn(), manifest.sources().size(),
                original.physicalProjectionSha256(), writer.workerId(), writer.admissionDomainId(),
                writer.incarnationId(), writer.inventorySha256()));
    }

    private WorkerInfo select(MetaLanceWinners.Verified verified, Optional<FrozenStagePreparation> frozen) {
        var attempts = verified.publication().winners().stream().map(winner -> winner.attempt()).toList();
        long epoch = runtime.executionAuthorityEpoch();
        if (attempts.stream().anyMatch(attempt -> attempt.getControlEpoch() != epoch)) {
            throw new SecurityException("Lance winner belongs to another execution epoch");
        }
        var enrolled = roster;
        if (enrolled == null) throw new SecurityException("Lance requires private Worker custody");
        return workers.getActiveWorkers().stream()
                .filter(worker -> worker.healthState() == HealthState.ACTIVE && worker.workerExecutionIdentity() != null)
                .filter(worker -> attempts.stream().anyMatch(attempt ->
                        worker.workerExecutionIdentity().toProto().equals(attempt.getWorkerExecutionIdentity())))
                .filter(worker -> enrolled.peers().values().stream().anyMatch(peer ->
                        NativeDatasetControlBootstrap.matchesRegisteredPeer(peer, worker)))
                .filter(workers::readyForPrivateControl)
                .filter(worker -> frozen.isEmpty() || frozen.filter(stage -> stage.workerId().equals(worker.workerId())
                        && stage.worker().equals(worker.workerExecutionIdentity())
                        && stage.matchesInventory(worker.capabilityInventory())).isPresent())
                .min(Comparator.comparingInt(WorkerInfo::inFlightTaskCount).thenComparing(WorkerInfo::workerId))
                .orElseThrow(() -> new IllegalStateException("No active original Lance writer"));
    }

    private Pending require(Authenticated authenticated) {
        var call = authenticated.original();
        var pending = active.get(call.invocationId());
        if (pending == null || !pending.workerId.equals(call.workerId())
                || !pending.worker.admissionDomainId().equals(call.workerDomain())
                || !pending.worker.incarnationId().equals(call.workerIncarnation())
                || !MessageDigest.isEqual(pending.original.issuance().requestSha256(), call.digest())) {
            throw new SecurityException("Missing exact original Lance preparation");
        }
        pending.requireCurrent();
        return pending;
    }

    @Override public LanceOrdinaryPublicationInvocation reopen(Authenticated authenticated) {
        var pending = require(authenticated);
        pending.advance(Phase.ISSUED, Phase.REOPENED);
        return pending.original;
    }

    @Override public void complete(Authenticated authenticated, Candidate candidate,
            OrdinaryFileCustodyExchange.Completion storage) throws IOException {
        var pending = require(authenticated);
        authenticated.original().requireObservedProjection(candidate);
        pending.complete(candidate, storage);
    }

    private enum Phase { ISSUED, REOPENED, TRANSFERRING, CLOSED }

    private final class Pending {
        private final Permit permit;
        private final LanceApproval approval;
        private final LanceOrdinaryPublicationInvocation original;
        private final MetaLanceWinners.Verified verified;
        private final String workerId;
        private final WorkerExecutionIdentity worker;
        private final SourceCatalogDeployment deployment;
        private final Instant deadline;
        private final MetaCallDeadline workflow;
        private final LanceOrdinarySlotClient slots;
        private final AtomicReference<Phase> phase = new AtomicReference<>(Phase.ISSUED);
        private volatile Session sealed;

        private Pending(Permit permit, LanceApproval approval, LanceOrdinaryPublicationInvocation original,
                MetaLanceWinners.Verified verified, WorkerInfo selected, SourceCatalogDeployment deployment,
                Instant deadline, MetaCallDeadline workflow) {
            this.permit = permit;
            this.approval = approval;
            this.original = original;
            this.verified = verified;
            this.workerId = selected.workerId();
            this.worker = selected.workerExecutionIdentity();
            this.deployment = deployment;
            this.deadline = deadline;
            this.workflow = workflow;
            this.slots = runtime.sourcePublicationAuthority().ordinarySlots();
        }

        private void advance(Phase expected, Phase next) {
            if (!phase.compareAndSet(expected, next)) throw new SecurityException("Out-of-order Lance callback");
        }

        private void requireCurrent() {
            workflow.requireLive();
            approval.requireCurrent();
            workflow.requireLive();
        }

        private void issue() {
            requireCurrent();
            slots.issue(permit, original, verified.winnerSealSha256(), workerId, worker, deployment, deadline,
                    workflow, verified.nextPayloadSha256());
        }

        private void complete(Candidate candidate, OrdinaryFileCustodyExchange.Completion storage) throws IOException {
            candidate.outputs(original.publication());
            advance(Phase.REOPENED, Phase.TRANSFERRING);
            var owner = slots.finalObjects(permit, original, candidate, verified.winnerSealSha256(),
                    workerId, worker, deployment, deadline, workflow, verified.nextPayloadSha256());
            storage.finish(owner, candidate);
            sealed = owner;
        }

        private CommittedWrite publish(MetaWriteJournal.Selected selected) {
            var session = sealed;
            if (session == null) throw new IllegalStateException("Lance preparation has no sealed metadata");
            requireCurrent();
            var committed = slots.publication(session, proposal -> selected.candidate(proposal, deadline, workflow));
            selected.confirm();
            return committed;
        }
    }
}
