package org.pangrova.coordinator.file.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportAccess.FrozenReadIdentity;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.persistence.file.api.importing.StageFrozenReads;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadQualification;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskAttemptId;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskIssuance;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.scheduler.api.enums.HealthState;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/** Issues one independently admitted read of the original exact FILE selection before any network I/O. */
@Internal
public final class FrozenStageReadIssuer {
    private static final Duration READ_LIMIT = Duration.ofMinutes(10);
    private static final long FIRST_ATTEMPT_FENCE = (1L << 32) | 1L;
    private final StageFrozenReads imports;
    private final Consumer<TaskStateEvent> recordIssuance;
    private final Clock clock;

    /** Production issuance is committed by the same Stage authority later used to claim and join. */
    public FrozenStageReadIssuer(StageFrozenReads imports, Clock clock) {
        this.imports = Objects.requireNonNull(imports);
        this.clock = Objects.requireNonNull(clock);
        this.recordIssuance = null;
    }

    public FrozenStageReadIssuer(StageFrozenReads imports, Consumer<TaskStateEvent> recordIssuance, Clock clock) {
        this.imports = Objects.requireNonNull(imports);
        this.recordIssuance = Objects.requireNonNull(recordIssuance);
        this.clock = Objects.requireNonNull(clock);
    }

    /** Trusted deployment pins one installed read owner; inventory alone is not selection evidence. */
    public record AcceptedWorker(String id, WorkerExecutionIdentity execution) {
        public AcceptedWorker {
            if (id == null || id.isBlank()) throw new IllegalArgumentException("Missing installed read Worker");
            Objects.requireNonNull(execution);
        }
    }

    public record Issued(TaskStateEvent event, FrozenStageReadAssignment assignment) {}

    /** Keeps a single deterministic event for this immutable selection, including across Coordinator retries. */
    public Issued issue(StageImportManifest manifest, UserIdentity actor, ExecutionAnchor owner,
            FrozenStageReadQualification role, AcceptedWorker installed, List<WorkerInfo> registered,
            long controlEpoch, long maxReadBytes) {
        if (!manifest.executionId().equals(owner.executionId())
                || manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED || maxReadBytes < 0
                || controlEpoch <= 0 || !Sha256Digests.equalSha256(role.backendSha256(), manifest.backendSha256())) {
            throw new IllegalArgumentException("Expected original exact Stage read owner and explicit byte limit");
        }
        WorkerInfo worker = requireWorker(installed, registered, role);
        var roster = imports.requireFrozenExactRoster(manifest.importId(), manifest.sha256(), actor, owner);
        if (roster.isEmpty() || roster.size() != manifest.sources().size()) {
            throw new IllegalStateException("Cannot issue an incomplete frozen FILE roster");
        }
        String rows = roster.get(0).rowManifestSha256();
        long remaining = maxReadBytes;
        for (var file : roster) {
            long size = file.revision().object().size();
            if (!file.importId().equals(manifest.importId()) || !file.manifestSha256().equals(manifest.sha256())
                    || !file.rowManifestSha256().equals(rows)
                    || !file.revision().revision().scopeSha256().equals(role.backendSha256())
                    || size > remaining) {
                throw new IllegalStateException("Frozen FILE member does not fit its original scope or budget");
            }
            remaining -= size;
        }
        long deadline = Math.min(owner.expiresAt().toEpochMilli(), owner.acquiredAt().plus(READ_LIMIT).toEpochMilli());
        if (clock.millis() >= deadline) throw new IllegalStateException("Original frozen FILE issuance expired");
        var eventId = FrozenReadIdentity.issue(manifest.importId(), manifest.sha256(), rows);
        var taskId = FrozenReadIdentity.task(eventId);
        var attempt = TaskAttemptId.newBuilder().setQueryOrJobId(owner.executionId()).setTaskId(taskId)
                .setPlanEpoch(1).setFencingToken(FIRST_ATTEMPT_FENCE).setControlEpoch(controlEpoch)
                .setWorkerExecutionIdentity(installed.execution().toProto())
                .setExecutionOwner(ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                        .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()));
        var draft = TaskAdmissionSealRequest.newBuilder().setProtocol(CanonicalProtocolIdentity.current())
                .setAttempt(attempt).setDeadlineEpochMs(deadline).build();
        var checksum = FrozenStageReadAssignment.checksum(draft, manifest.importId(), manifest.sha256(), rows,
                role.backendSha256(), roster.size(), maxReadBytes);
        var seal = draft.toBuilder().setCanonicalRequestChecksum(checksum).build();
        var assignment = new FrozenStageReadAssignment(seal, owner, manifest.importId(), manifest.sha256(),
                rows, role.backendSha256(), roster.size(), maxReadBytes);
        var event = new TaskStateEvent(new JournalEventContext(eventId, owner.acquiredAt().toEpochMilli(),
                owner.ownerId()), owner.executionId(), taskId, worker.workerId(), "SCHEDULED", 0, 0,
                new TaskIssuance(worker.host(), worker.httpPort(), owner.ownerIncarnation(),
                        owner.fencingToken(), seal.toByteArray()));
        // Journal replays reconcile the exact immutable payload; replacement attempts cannot share this event ID.
        if (recordIssuance != null) {
            recordIssuance.accept(event);
        } else {
            var original = new org.pangrova.file.api.importing.StageImportAccess.OriginalIssuance(eventId,
                    java.util.HexFormat.of().formatHex(checksum.getDigest().toByteArray()), seal.toByteArray());
            var issue = new org.pangrova.file.api.importing.StageImportAccess.FrozenReadIssue(worker.workerId(),
                    taskId, maxReadBytes, original);
            imports.issueFrozenRead(manifest.importId(), manifest.sha256(), rows, new StageFrozenReads.Original(issue,
                    event.context().timestampMs(), worker.host(), worker.httpPort(), worker.copyTaskTlsPort(),
                    role.acceptanceEvidenceSha256(), role.nativeInventorySha256()), actor, owner);
        }
        return new Issued(event, assignment);
    }

    private static WorkerInfo requireWorker(AcceptedWorker installed, List<WorkerInfo> registered,
            FrozenStageReadQualification role) {
        var matches = registered.stream().filter(worker -> worker.workerId().equals(installed.id())
                && worker.workerExecutionIdentity().equals(installed.execution())).toList();
        if (matches.size() != 1) throw new IllegalStateException("Original frozen FILE Worker is not registered");
        var worker = matches.get(0);
        if (worker.healthState() != HealthState.ACTIVE || worker.copyTaskTlsPort() <= 0) {
            throw new IllegalStateException("Original frozen FILE Worker is unavailable");
        }
        role.requireMatches(role.backendSha256(), worker.capabilityInventory());
        return worker;
    }
}
