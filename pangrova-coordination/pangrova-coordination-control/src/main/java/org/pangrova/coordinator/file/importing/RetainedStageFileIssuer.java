package org.pangrova.coordinator.file.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.RetainedStageFileAdmission;
import org.pangrova.protocol.stage.RetainedStageFileQualification;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.ManagedSourceReadSet;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.scheduler.api.enums.HealthState;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Persists an exact retained FILE source root before dispatch, using the original fenced query owner. */
@Internal
public final class RetainedStageFileIssuer {
    private static final Duration WINDOW_LIMIT = Duration.ofMinutes(2);
    @FunctionalInterface
    public interface Journal {
        void issue(Issued issued, int copyTlsPort, String inventorySha256);
    }

    private final Journal appendIssuance;
    private final Clock clock;

    public RetainedStageFileIssuer(Journal appendIssuance, Clock clock) {
        this.appendIssuance = Objects.requireNonNull(appendIssuance);
        this.clock = Objects.requireNonNull(clock);
    }

    /** Selected from an independent, same-version installation by the private Coordinator host. */
    public record Installed(String workerId, WorkerExecutionIdentity identity, RetainedStageFileQualification role) {
        public Installed {
            if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Missing FILE Worker");
            Objects.requireNonNull(identity);
            Objects.requireNonNull(role);
        }
    }

    public record Issued(TaskStateEvent event, RetainedStageFileAdmission assignment) {}

    /** The caller must hold its query operation permit through the authenticated Worker response. */
    public Issued issue(ConnectorQueryAuthority query, StageFileSnapshotAuthority catalog,
            StageFileSnapshotAuthority.Selection selected, long offset, int bytes,
            Installed installed, List<WorkerInfo> active, long controlEpoch, Runnable requireUntransformedRead) {
        var owner = selected.owner();
        if (query.isClosed() || !query.queryId().equals(owner.executionId()) || controlEpoch <= 0) {
            throw new IllegalArgumentException("Retained FILE requires its original open query owner");
        }
        var matches = active.stream().filter(worker -> installed.workerId().equals(worker.workerId())
                && installed.identity().equals(worker.workerExecutionIdentity())
                && worker.healthState() == HealthState.ACTIVE && worker.copyTaskTlsPort() > 0).toList();
        if (matches.size() != 1) throw new IllegalStateException("Retained FILE original Worker is unavailable");
        var worker = matches.get(0);
        long deadline = Math.min(owner.expiresAt().toEpochMilli(),
                owner.acquiredAt().plus(WINDOW_LIMIT).toEpochMilli());
        if (deadline <= clock.millis()) throw new IllegalStateException("Retained FILE owner expired");
        requireUntransformedRead.run();
        var exact = catalog.pinRetainedStageFile(selected);
        installed.role().requireMatches(exact.scopeSha256(), worker.capabilityInventory());
        var identity = new RetainedStageFileAdmission.Identity(selected.snapshot().deployment(), selected.key(),
                SourceRetentionIdentity.from(selected.snapshot()), selected.field(), selected.publicationId(),
                selected.locatorSha256(), selected.contentSha256(), exact, offset, bytes);

        // One original bounded window per admitted query. A changed retry conflicts with the durable issuance.
        String domain = "retained-stage-file-v1:" + query.queryId();
        UUID eventId = UUID.nameUUIDFromBytes(domain.getBytes(StandardCharsets.UTF_8));
        String taskId = "retained-stage-file-" + Sha256Digests.sha256Hex(domain);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(query.queryId()).setTaskId(taskId)
                .setPlanEpoch(1).setFencingToken((1L << 32) | 1L).setControlEpoch(controlEpoch)
                .setWorkerExecutionIdentity(installed.identity().toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()));
        var draft = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(deadline).build();
        var seal = draft.toBuilder()
                .setCanonicalRequestChecksum(RetainedStageFileAdmission.checksum(draft, identity)).build();
        var assignment = new RetainedStageFileAdmission(seal, identity);
        var window = assignment.window(eventId);
        var root = new ManagedSourceReadSet(window.admissionSha256(),
                List.of(ManagedSourceReadSet.Membership.from(selected.snapshot())));
        var event = new TaskStateEvent(
                new JournalEventContext(eventId, owner.acquiredAt().toEpochMilli(), owner.ownerId()),
                owner.executionId(), taskId, worker.workerId(), "SCHEDULED", 0, 0,
                new TaskIssuance(worker.host(), worker.httpPort(), owner.ownerIncarnation(), owner.fencingToken(),
                        seal.toByteArray(), null, root,
                        new TaskIssuance.DrainIdentity(window.admissionSha256(), false)));
        requireUntransformedRead.run();
        var issued = new Issued(event, assignment);
        appendIssuance.issue(issued, worker.copyTaskTlsPort(), installed.role().nativeInventorySha256());
        return issued;
    }
}
