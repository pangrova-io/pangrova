package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordinator.enums.ScheduledTaskState;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.CommittedTaskIssuanceReader;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.IcebergMixedReadQualification;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.scheduler.api.enums.HealthState;

import java.io.IOException;
import java.security.MessageDigest;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Verifies prior exact issuance; performs no HTTP authentication, placement or Worker admission. */
final class ExternalIcebergIssuedReadVerifier {
    private final CommittedTaskIssuanceReader journal;
    private final Function<String, Optional<ExecutionAnchor>> currentAnchor;
    private final CoordinatorTaskTracker tracker;
    private final Supplier<List<WorkerInfo>> registeredWorkers;
    private final LongSupplier controlEpoch;
    private final IcebergMixedReadQualification qualification;
    private final CatalogRegistry catalogs;
    private final ExternalTableMetadataControl metadata;

    ExternalIcebergIssuedReadVerifier(CommittedTaskIssuanceReader journal,
            Function<String, Optional<ExecutionAnchor>> currentAnchor,
            CoordinatorTaskTracker tracker, Supplier<List<WorkerInfo>> registeredWorkers,
            LongSupplier controlEpoch, IcebergMixedReadQualification qualification,
            CatalogRegistry catalogs, ExternalTableMetadataControl metadata) {
        this.journal = Objects.requireNonNull(journal);
        this.currentAnchor = Objects.requireNonNull(currentAnchor);
        this.tracker = Objects.requireNonNull(tracker);
        this.registeredWorkers = Objects.requireNonNull(registeredWorkers);
        this.controlEpoch = Objects.requireNonNull(controlEpoch);
        this.qualification = qualification;
        if (qualification == null && metadata.paimonReader().isEmpty() && metadata.lanceReader().isEmpty()) {
            throw denied();
        }
        this.catalogs = Objects.requireNonNull(catalogs);
        this.metadata = Objects.requireNonNull(metadata);
    }

    /**
     * The existing private transport must authenticate the peer independently. The prepared READ must already
     * have passed the original SELECT and frozen external-source policy; this verifier cannot grant either.
     */
    void requireOriginal(WorkerRegistrationIdentity authenticated, TaskAdmissionSealRequest locator)
            throws IOException {
        Objects.requireNonNull(authenticated, "authenticated registered Worker");
        Objects.requireNonNull(locator, "exact original task seal");
        var attempt = locator.getAttempt();
        CanonicalTaskAdmissionSeals.validate(locator, attempt.getTaskId());
        var worker = requireRegistered(authenticated);
        var entered = requireEntered(locator, worker);
        var context = tracker.scheduledJournalEvent(attempt.getTaskId());
        var owner = currentAnchor.apply(attempt.getQueryOrJobId())
                .orElseThrow(ExternalIcebergIssuedReadVerifier::denied);
        var authority = attempt.getExecutionOwner();
        if (authority.getFencingToken() != owner.fencingToken() || !authority.getOwnerId().equals(owner.ownerId())
                || !authority.getOwnerIncarnation().equals(owner.ownerIncarnation())) {
            throw denied();
        }
        var committed = journal.findCommittedTaskIssuance(owner, context.context().eventId(),
                attempt.getTaskId(), worker.workerId(), locator.toByteArray())
                .orElseThrow(ExternalIcebergIssuedReadVerifier::denied);
        requireSameIssuedFact(context, committed, worker, locator);
        // Only the tracker-owned full request may name the protected query and current registration.
        metadata.requireCurrentIssuedIcebergRead(catalogs, owner, entered.request().taskRequest());
        // Recheck the Worker and exact entered attempt after both durable lookups.
        var currentWorker = requireRegistered(authenticated);
        var current = requireEntered(locator, currentWorker);
        var latestOwner = currentAnchor.apply(attempt.getQueryOrJobId())
                .orElseThrow(ExternalIcebergIssuedReadVerifier::denied);
        if (!current.request().equals(entered.request()) || latestOwner.fencingToken() != owner.fencingToken()
                || !latestOwner.ownerId().equals(owner.ownerId())
                || !latestOwner.ownerIncarnation().equals(owner.ownerIncarnation())) {
            throw denied();
        }
        requireSameIssuedFact(context, committed, currentWorker, locator);
    }

    private CoordinatorTaskTracker.IssuedTask requireEntered(TaskAdmissionSealRequest locator, WorkerInfo worker) {
        var attempt = locator.getAttempt();
        var entered = tracker.enteredRetainedReadTarget(attempt.getQueryOrJobId(), attempt.getTaskId());
        if (entered == null || !entered.worker().workerId().equals(worker.workerId())
                || !entered.worker().workerExecutionIdentity().equals(worker.workerExecutionIdentity())
                || locator.getDeadlineEpochMs() <= System.currentTimeMillis()
                || attempt.getControlEpoch() != controlEpoch.getAsLong()) {
            throw denied();
        }
        var state = tracker.getTaskState(attempt.getQueryOrJobId(), attempt.getTaskId());
        if (state != ScheduledTaskState.SCHEDULED && state != ScheduledTaskState.RUNNING) {
            throw denied();
        }
        var original = entered.request().taskRequest();
        requireExactLocator(original, locator);
        if (original.getSplitsList().stream().anyMatch(split ->
                split.getFileDetail().getScanPartition().hasExternalLance())) {
            var role = metadata.lanceReader().orElseThrow(ExternalIcebergIssuedReadVerifier::denied);
            if (!role.inventoryMatches(worker.capabilityInventory())) throw denied();
            role.requireTask(original, worker.workerExecutionIdentity());
        } else if (original.getSplitsList().stream().anyMatch(split -> split.hasExternalPaimonRead())) {
            var role = metadata.paimonReader().orElseThrow(ExternalIcebergIssuedReadVerifier::denied);
            if (!role.inventoryMatches(worker.capabilityInventory())) throw denied();
            role.requireTask(original, worker.workerExecutionIdentity());
        } else {
            if (qualification == null || !qualification.inventoryMatches(worker.capabilityInventory())) throw denied();
            qualification.requireOriginalExternalTask(original, worker.workerExecutionIdentity());
        }
        return entered;
    }

    private WorkerInfo requireRegistered(WorkerRegistrationIdentity peer) {
        var live = registeredWorkers.get().stream().filter(worker -> worker.workerId().equals(peer.workerId()))
                .limit(2).toList();
        if (live.size() != 1) {
            throw denied();
        }
        var worker = live.get(0);
        // The authenticated Worker initiates this proof on the Coordinator's mTLS listener.
        // Its optional inbound COPY listener is unrelated to the original READ.
        if (!NativeDatasetControlBootstrap.matchesRegisteredPeer(peer, worker)
                || worker.healthState() != HealthState.ACTIVE
                || ((qualification == null || !qualification.inventoryMatches(worker.capabilityInventory()))
                        && metadata.lanceReader().filter(reader -> reader.inventoryMatches(
                                worker.capabilityInventory())).isEmpty()
                        && metadata.paimonReader().filter(reader -> reader.inventoryMatches(
                                worker.capabilityInventory())).isEmpty())) {
            throw denied();
        }
        return worker;
    }

    static void requireExactLocator(TaskRequest original, TaskAdmissionSealRequest locator) {
        if (!locator.getAttempt().equals(original.getAttempt()) || !locator.getProtocol().equals(original.getProtocol())
                || locator.getDeadlineEpochMs() != original.getDeadlineEpochMs()
                || !MessageDigest.isEqual(locator.getCanonicalRequestChecksum().getDigest().toByteArray(),
                        CanonicalTaskAdmissionSeals.digest(original))) {
            throw denied();
        }
    }

    private static void requireSameIssuedFact(TaskStateEvent prepared, TaskStateEvent committed, WorkerInfo worker,
            TaskAdmissionSealRequest locator) {
        var issuance = committed.issuance();
        if (issuance == null || !prepared.context().equals(committed.context())
                || !prepared.queryId().equals(committed.queryId()) || !prepared.taskId().equals(committed.taskId())
                || !prepared.workerId().equals(committed.workerId()) || !"SCHEDULED".equals(committed.state())
                || committed.reportSequence() != 0 || prepared.stageId() != committed.stageId()
                || committed.stageId() != locator.getAttempt().getStageId()
                || committed.context().timestampMs() >= locator.getDeadlineEpochMs()
                || !worker.host().equals(issuance.workerHost()) || worker.httpPort() != issuance.workerHttpPort()) {
            throw denied();
        }
    }

    private static IllegalStateException denied() {
        return new IllegalStateException("Exact original external Iceberg READ issuance is unavailable");
    }
}
