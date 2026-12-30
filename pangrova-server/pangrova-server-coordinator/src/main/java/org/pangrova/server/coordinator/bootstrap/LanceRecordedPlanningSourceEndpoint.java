package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CompactionStageFrames;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryRewriteGroup;
import org.pangrova.protocol.catalog.LanceRecordedPlanningCommand;
import org.pangrova.protocol.catalog.LanceRecordedPlanningExchange;

import java.util.Objects;
import java.util.function.Function;

/** Registers a read-only command on the existing independently authenticated Worker HTTPS channel. */
@Internal
public final class LanceRecordedPlanningSourceEndpoint {
    private LanceRecordedPlanningSourceEndpoint() {}

    /** Not taken from a request: the original current run is resolved by the installed Coordinator. */
    @FunctionalInterface
    public interface AssignedSource {
        LanceCompactionAuthority.AssignedPlanningSource openAssignedPlanningSource(
                LanceCompactionAuthority.PlanningAdmission admission, LanceRecordedPlanningCommand locator,
                LanceOrdinaryRewriteGroup.Profile profile, String workerId,
                org.pangrova.protocol.execution.identity.WorkerExecutionIdentity worker);
    }

    public record Assignment(AssignedSource authority, LanceCompactionAuthority.PlanningAdmission original,
            LanceOrdinaryRewriteGroup.Profile profile) {
        public Assignment(LanceCompactionAuthority source, LanceCompactionAuthority.PlanningAdmission original,
                LanceOrdinaryRewriteGroup.Profile profile) {
            this(source::openAssignedPlanningSource, original, profile);
        }

        public Assignment {
            Objects.requireNonNull(authority);
            Objects.requireNonNull(original);
            Objects.requireNonNull(profile);
        }
    }

    /** Looks up only the assigned source under the authenticated live Worker, never a caller-provided Worker ID. */
    public static CompactionStageControlTransport.Endpoint<LanceRecordedPlanningCommand> bind(
            Function<LanceRecordedPlanningCommand, Assignment> originalRuns) {
        Objects.requireNonNull(originalRuns);
        return new CompactionStageControlTransport.Endpoint<>(LanceRecordedPlanningExchange.PATH,
                LanceRecordedPlanningCommand.class, (peer, locator) -> {
                    var selected = Objects.requireNonNull(originalRuns.apply(locator));
                    var original = selected.original();
                    if (!locator.run().equals(original.request().run().runId())) {
                        throw new IllegalArgumentException("Lookup differs from the original recorded Lance run");
                    }
                    var proof = selected.authority().openAssignedPlanningSource(original, locator, selected.profile(),
                            peer.id(), peer.identity());
                    return CompactionStageFrames.encode(LanceRecordedPlanningExchange.Opened.from(original.request(),
                            selected.profile(), proof), CompactionStageFrames.MAX_REPLY_BYTES);
                });
    }
}
