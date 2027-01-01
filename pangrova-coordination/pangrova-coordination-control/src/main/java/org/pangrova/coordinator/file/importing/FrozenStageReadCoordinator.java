package org.pangrova.coordinator.file.importing;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.file.api.importing.StageImportAccess;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.StageFrozenReads;
import org.pangrova.protocol.stage.FrozenStageReadAssignment;
import org.pangrova.protocol.stage.FrozenStageReadCommand;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.identity.UserIdentity;

import java.util.Arrays;
import java.util.Objects;

/** Reconciles an already-issued private read with durable evidence; it never submits a Stage child. */
@Internal
public final class FrozenStageReadCoordinator {
    @FunctionalInterface
    public interface Transport {
        /** Dispatches one exact already-issued read and returns only the joined observation. */
        FrozenStageReadCommand.Observation read(TaskStateEvent issued, FrozenStageReadAssignment assignment);
    }

    private final StageFrozenReads imports;
    private final Transport transport;

    /** Binds the fenced store and the existing private physical transport. */
    public FrozenStageReadCoordinator(StageFrozenReads imports, Transport transport) {
        this.imports = Objects.requireNonNull(imports);
        this.transport = Objects.requireNonNull(transport);
    }

    /** Uses the exact original live task. If the transport outcome is unknown, never reissue here. */
    public FrozenStageReadCommand.Observation executeRecorded(TaskStateEvent issued, FrozenStageReadAssignment read,
            UserIdentity actor) {
        if (issued.issuance() == null || !"SCHEDULED".equals(issued.state())
                || !issued.queryId().equals(read.parent().executionId())
                || !issued.taskId().equals(read.seal().getAttempt().getTaskId())
                || !Arrays.equals(issued.issuance().admissionSeal(), read.seal().toByteArray())) {
            throw new IllegalArgumentException("Stage FILE read lacks its original durable issuance");
        }
        var command = FrozenStageReadCommand.from(issued.context().eventId(), read);
        var original = new StageImportAccess.OriginalIssuance(command.issuanceEventId(),
                command.admissionSha256(), issued.issuance().admissionSeal());
        var issue = new StageImportAccess.FrozenReadIssue(issued.workerId(), issued.taskId(),
                read.maxReadBytes(), original);
        imports.requireIssuedFrozenExactRoster(read.importId(), read.manifestSha256(), issue, actor, read.parent());
        FrozenStageReadCommand.Observation observed;
        try {
            observed = transport.read(issued, read);
        } catch (RuntimeException deliveryFailure) {
            // The Worker may have durably reported completion before losing its HTTP response.
            // Reobserve the one original event; never transfer the assignment or repeat storage I/O.
            try {
                var state = imports.observeFrozenRead(read.importId(), read.manifestSha256(), actor, read.parent());
                if (state instanceof StageImportStore.FrozenReadObservation.Joined joined
                        && joined.issued().equals(command.issuanceEventId())
                        && joined.workerId().equals(issued.workerId())
                        && joined.rowManifestSha256().equals(read.rowManifestSha256())) {
                    var recovered = new FrozenStageReadCommand.Observation(command.issuanceEventId(),
                            command.admissionSha256(), joined.bytes());
                    recovered.require(command, read.maxReadBytes());
                    return recovered;
                }
            } catch (RuntimeException reconciliationFailure) {
                if (reconciliationFailure != deliveryFailure) deliveryFailure.addSuppressed(reconciliationFailure);
            }
            throw deliveryFailure;
        }
        observed.require(command, read.maxReadBytes());
        imports.recordFrozenReadback(read.importId(), read.manifestSha256(), issue, observed.verifiedBytes(),
                actor, read.parent());
        return observed;
    }
}
