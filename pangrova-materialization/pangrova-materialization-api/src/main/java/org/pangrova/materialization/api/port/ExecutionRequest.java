package org.pangrova.materialization.api.port;

import java.util.List;
import java.util.Map;
import org.pangrova.connector.api.materialization.PinnedSource;
import java.util.Optional;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationWriteCapability;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds;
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
 * @param generation the actual candidate persisted with this attempt, never reconstructed from the write capability
 * @param definition definition revision being executed
 * @param capability internal write capability bound to the attempt
 * @param options connector and strategy options
 * @param plan resolved refresh plan producing the canonical SQL
 * @param heldSources original physical holds consumed by the exact plan
 * @param retainedRead explicit original role-owned member set, when enrolled
 */
public record ExecutionRequest(
        RefreshAttempt attempt,
        Generation generation,
        DefinitionRevision definition,
        MaterializationWriteCapability capability,
        Map<String, String> options,
        Optional<RefreshPlan> plan, List<PinnedSource> heldSources,
        Optional<MaterializationRetainedReadHolds> retainedRead) {

    public ExecutionRequest {
        if (attempt == null || generation == null || definition == null || capability == null) {
            throw new IllegalArgumentException("attempt, generation, definition, and capability must not be null");
        }
        PublicationVerification.requireOriginalAllocation(generation, attempt);
        if (!generation.id().equals(capability.generation())
                || generation.state() != org.pangrova.materialization.api.enums.GenerationState.CANDIDATE
                || generation.evidence().isPresent()) {
            throw new IllegalArgumentException("write capability does not belong to the original candidate generation");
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
            retainedRead.orElseThrow().requireExecutionInput(attempt, heldSources);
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

}
