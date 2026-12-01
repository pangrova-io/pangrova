package org.pangrova.materialization.api.port;

import java.util.List;
import java.util.Map;
import org.pangrova.connector.api.materialization.PinnedSource;
import java.util.Optional;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.RefreshPlan;

/**
 * Data-plane execution request for one reserved attempt.
 *
 * <p>The request carries the attempt, its exact definition revision, the
 * narrow write capability, and the resolved refresh plan. It never carries row
 * data and never exposes a coordinator-side row API; the adapter maps it to the
 * canonical v2 task plan executed by workers and native operators.</p>
 *
 * @param attempt reserved refresh attempt
 * @param definition definition revision being executed
 * @param capability internal write capability bound to the attempt
 * @param options connector and strategy options
 * @param plan resolved refresh plan producing the canonical SQL
 * @param heldSources original physical holds consumed by the exact plan
 * @param retainedRead explicit original role-owned member set, when enrolled
 */
public record ExecutionRequest(
        RefreshAttempt attempt,
        DefinitionRevision definition,
        MaterializationWriteCapability capability,
        Map<String, String> options,
        Optional<RefreshPlan> plan, List<PinnedSource> heldSources,
        Optional<MaterializationRetainedReadHolds> retainedRead) {

    public ExecutionRequest {
        if (attempt == null || definition == null || capability == null) {
            throw new IllegalArgumentException("attempt, definition, and capability must not be null");
        }
        if (!attempt.object().equals(definition.object())) {
            throw new IllegalArgumentException("attempt and definition belong to different objects");
        }
        if (attempt.definitionRevision() != definition.revision()) {
            throw new IllegalArgumentException("attempt and definition revisions differ");
        }
        if (!attempt.id().equals(capability.attempt())) {
            throw new IllegalArgumentException("write capability belongs to a different attempt");
        }
        if (!attempt.candidateTable().sameTable(capability.candidateTable())) {
            throw new IllegalArgumentException("write capability is bound to a different candidate table");
        }
        options = options == null ? Map.of() : Map.copyOf(options);
        heldSources = List.copyOf(heldSources);
        retainedRead = java.util.Objects.requireNonNull(retainedRead, "retainedRead");
        if (retainedRead.isPresent()) {
            requireOriginalRead(attempt, heldSources, retainedRead.orElseThrow());
        } else {
            for (var held : heldSources) {
                if (!attempt.object().tenant().value().equals(held.tenant())
                        || !attempt.id().value().toString().equals(held.pinOwner())) {
                    throw new IllegalArgumentException("Execution input hold belongs to a different attempt");
                }
            }
        }
        plan = plan == null ? Optional.empty() : plan;
        plan.ifPresent(resolved -> {
            if (!resolved.kind().equals(attempt.refreshKind())) {
                throw new IllegalArgumentException(
                        "refresh plan kind " + resolved.kind() + " differs from the reserved attempt");
            }
        });
    }

    /** Membership describes the request, not a permit; the execution authority must verify the durable HELD receipt. */
    private static void requireOriginalRead(RefreshAttempt attempt, List<PinnedSource> held,
            MaterializationRetainedReadHolds original) {
        var scope = original.scope();
        var target = original.selection(MaterializationRetainedReadHolds.Role.TARGET);
        if ((attempt.refreshKind() != RefreshKind.FULL
                    && attempt.refreshKind() != RefreshKind.INCREMENTAL_PARTITION_REPLACE
                    && attempt.refreshKind() != RefreshKind.INCREMENTAL_APPEND_ONLY)
                || scope.kind() != attempt.refreshKind()
                || !scope.base().map(MaterializationRetainedReadHolds.Base::generation).equals(attempt.baseGeneration())
                || !scope.attempt().equals(attempt.id()) || !scope.tenant().equals(attempt.object().tenant().value())
                || !scope.owner().executionId().equals(attempt.fence().executionAnchor())
                || scope.controlEpoch() != attempt.fence().controlEpoch()
                || attempt.sourceVector().snapshots().size() != 1
                || attempt.sourceVector().snapshotOf(target.source()).filter(target.snapshot()::equals).isEmpty()
                || held.size() != original.selections().size()
                || !new java.util.HashSet<>(held).equals(original.selections().stream()
                        .map(member -> member.expectedPin(scope)).collect(java.util.stream.Collectors.toSet()))) {
            throw new IllegalArgumentException("Execution holds differ from their original retained read set");
        }
    }
}
