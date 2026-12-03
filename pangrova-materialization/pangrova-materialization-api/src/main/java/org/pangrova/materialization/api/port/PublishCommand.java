package org.pangrova.materialization.api.port;

import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.connector.api.materialization.CommitEvidence;

/**
 * Atomic publication command.
 *
 * <p>One repository transaction must verify the fence and evidence, advance
 * the object head with CAS, mark the generation published, retire the previous
 * head, settle the attempt, record the command receipt, and append the outbox
 * event. The original attempt's immutable base object revision is the sole
 * publication CAS authority. A lost CAS is not retried against a newer head.</p>
 *
 * @param object owning object
 * @param generation candidate generation
 * @param attempt attempt that produced the generation
 * @param evidence exact commit evidence
 * @param fence live publication fence; the reservation fence on the synchronous
 *     path, a fresh fence under the reconciler's authority on recovery
 */
public record PublishCommand(
        MaterializationId object,
        Generation generation,
        RefreshAttempt attempt,
        CommitEvidence evidence,
        ExecutionFence fence) {

    public PublishCommand {
        if (object == null || generation == null || attempt == null || evidence == null
                || fence == null) {
            throw new IllegalArgumentException("publication fields must not be null");
        }
        if (!object.equals(generation.object()) || !object.equals(attempt.object())) {
            throw new IllegalArgumentException("publication entities belong to different objects");
        }
        if (!attempt.id().equals(attemptIdOf(generation))) {
            throw new IllegalArgumentException("generation was not produced by the publishing attempt");
        }
        if (attempt.evidence().isPresent() && !attempt.evidence().get().equals(evidence)) {
            throw new IllegalArgumentException("evidence does not match the attempt receipt");
        }
        if (generation.evidence().isPresent() && !generation.evidence().get().equals(evidence)) {
            throw new IllegalArgumentException("evidence does not match the generation receipt");
        }
    }

    private static AttemptId attemptIdOf(Generation generation) {
        return generation.producingAttempt();
    }
}
