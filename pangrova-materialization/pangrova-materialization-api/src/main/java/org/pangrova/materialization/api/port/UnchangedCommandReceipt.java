package org.pangrova.materialization.api.port;

import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import java.util.Optional;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.enums.ObjectState;
import org.pangrova.materialization.api.exception.MaterializationException;

import static org.pangrova.common.validation.Preconditions.requireNonNullField;

/** Terminal no-work result referring to an existing positive publication, not an attempt produced by this command. */
public record UnchangedCommandReceipt(
        CommandId commandId,
        MaterializationId object,
        IncarnationId incarnation,
        Principal requesting,
        AttemptCommandIntent requestedIntent,
        long observedRevision,
        long observedDefinitionRevision,
        GenerationId generation) implements MaterializationCommandReceipt {

    public UnchangedCommandReceipt {
        requireNonNullField(commandId, "commandId");
        requireNonNullField(object, "object");
        requireNonNullField(incarnation, "incarnation");
        requireNonNullField(requesting, "requesting");
        requireNonNullField(requestedIntent, "requestedIntent");
        requireNonNullField(generation, "generation");
        if (observedRevision < 0 || observedDefinitionRevision < 1) {
            throw new IllegalArgumentException("invalid observed materialization revision");
        }
        if (requestedIntent instanceof AttemptCommandIntent.Definition definition) {
            if (definition.operation() != MaterializationDefinitionOperation.CREATE
                    || !definition.ifNotExists()) {
                throw new IllegalArgumentException(
                        "only CREATE IF NOT EXISTS can observe an unchanged definition");
            }
        } else if (!(requestedIntent instanceof AttemptCommandIntent.ModeChange)) {
            throw new IllegalArgumentException("command cannot complete without generation work");
        }
    }

    @Override
    public Optional<AttemptCommandIntent> intent() {
        return Optional.of(requestedIntent);
    }

    /** Captures the exact current readable head only if no work is required by the requested command. */
    public static UnchangedCommandReceipt observe(CommandId id, MaterializationObject header,
            Principal requester, AttemptCommandIntent intent) {
        if ((header.state() != ObjectState.ACTIVE && header.state() != ObjectState.SUSPENDED)
                || header.publishedGeneration().isEmpty()) {
            throw MaterializationException.requestRejected("materialization has no readable existing publication");
        }
        if (intent instanceof AttemptCommandIntent.Definition definition && header.kind() != definition.kind()
                || intent instanceof AttemptCommandIntent.ModeChange mode
                    && (header.refreshMode() != mode.mode()
                        || !header.incrementalStrategy().equals(mode.selectedStrategy()))) {
            throw MaterializationException.requestRejected(
                    "requested command would change the existing materialization");
        }
        return new UnchangedCommandReceipt(id, header.id(), header.incarnation(), requester, intent,
                header.revision(), header.definitionRevision(), header.publishedGeneration().orElseThrow());
    }
}
