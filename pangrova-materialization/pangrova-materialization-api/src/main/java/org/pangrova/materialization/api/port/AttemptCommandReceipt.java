package org.pangrova.materialization.api.port;

import org.pangrova.materialization.api.enums.MaterializationAttemptAdmission;
import org.pangrova.materialization.api.enums.MaterializationDefinitionOperation;
import java.util.Optional;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.MaterializationObject;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.enums.TriggerKind;
import org.pangrova.materialization.api.exception.MaterializationException;

import static org.pangrova.common.validation.Preconditions.requireNonNullField;

/**
 * One exact admitted command scope, upgraded only to its actual published attempt and generation.
 *
 * @param commandId original tenant-scoped key
 * @param object admitted logical object
 * @param incarnation exact admitted object incarnation
 * @param requesting original requesting principal
 * @param admission origin of the admission, unchanged by publication
 * @param trigger exact refresh trigger
 * @param baseObjectRevision object revision observed at admission
 * @param definitionRevision exact definition reserved by the command
 * @param intent exact original requested intent; absent only for retained historical receipts
 * @param publication positive publication result, empty while admitted
 */
public record AttemptCommandReceipt(
        CommandId commandId,
        MaterializationId object,
        IncarnationId incarnation,
        Principal requesting,
        MaterializationAttemptAdmission admission,
        TriggerKind trigger,
        long baseObjectRevision,
        long definitionRevision,
        Optional<AttemptCommandIntent> intent,
        Optional<Publication> publication) implements MaterializationCommandReceipt {

    public AttemptCommandReceipt {
        requireNonNullField(commandId, "commandId");
        requireNonNullField(object, "object");
        requireNonNullField(incarnation, "incarnation");
        requireNonNullField(requesting, "requesting");
        requireNonNullField(admission, "admission");
        requireNonNullField(trigger, "trigger");
        requireNonNullField(intent, "intent");
        requireNonNullField(publication, "publication");
        if (baseObjectRevision < 0 || definitionRevision < 1
                || (admission == MaterializationAttemptAdmission.CREATED && trigger != TriggerKind.CREATION)
                || (admission == MaterializationAttemptAdmission.REDEFINED && trigger != TriggerKind.REPAIR)
                || (admission == MaterializationAttemptAdmission.RESERVED && trigger == TriggerKind.CREATION)) {
            throw new IllegalArgumentException("invalid attempt command admission");
        }
        intent.ifPresent(value -> requireAdmissionIntent(admission, trigger, value));
        if (publication.filter(Publication::modeConfigurationApplied).isPresent()
                && intent.filter(AttemptCommandIntent.ModeChange.class::isInstance).isEmpty()) {
            throw new IllegalArgumentException("mode completion belongs only to a mode change intent");
        }
    }

    private static void requireAdmissionIntent(MaterializationAttemptAdmission admission, TriggerKind trigger,
            AttemptCommandIntent intent) {
        boolean valid;
        if (intent instanceof AttemptCommandIntent.Definition definition) {
            valid = admission == MaterializationAttemptAdmission.CREATED && trigger == TriggerKind.CREATION
                    || admission == MaterializationAttemptAdmission.REDEFINED && trigger == TriggerKind.REPAIR
                        && definition.operation() == MaterializationDefinitionOperation.CREATE_OR_REPLACE;
        } else if (intent instanceof AttemptCommandIntent.Refresh refresh) {
            valid = admission == MaterializationAttemptAdmission.RESERVED && trigger == refresh.trigger();
        } else {
            valid = admission == MaterializationAttemptAdmission.RESERVED && trigger == TriggerKind.REPAIR;
        }
        if (!valid) {
            throw new IllegalArgumentException("requested intent differs from attempt admission");
        }
    }

    public record Publication(AttemptId attempt, GenerationId generation, boolean modeConfigurationApplied) {
        public Publication {
            requireNonNullField(attempt, "attempt");
            requireNonNullField(generation, "generation");
        }
    }

    public static AttemptCommandReceipt admitted(CommandId commandId, MaterializationObject header,
            Principal requester, MaterializationAttemptAdmission admission, TriggerKind trigger, AttemptCommandIntent
                intent) {
        return new AttemptCommandReceipt(commandId, header.id(), header.incarnation(), requester,
                admission, trigger, header.revision(), header.definitionRevision(),
                Optional.of(intent), Optional.empty());
    }

    /** Constructs the exact reserved receipt from its original durable attempt. */
    public static AttemptCommandReceipt reserved(RefreshAttempt attempt, AttemptCommandIntent intent) {
        return new AttemptCommandReceipt(attempt.commandId(), attempt.object(), attempt.incarnation(),
                attempt.requesting(), MaterializationAttemptAdmission.RESERVED, attempt.trigger(),
                    attempt.baseObjectRevision(),
                attempt.definitionRevision(), Optional.of(intent), Optional.empty());
    }

    /** Requires the current incarnation and requester to match the original admission. */
    public void requireScope(MaterializationObject header, Principal requester) {
        MaterializationCommandReceipt.super.requireScope(header, requester);
        if (publication.isEmpty() && (header.revision() != baseObjectRevision
                || header.definitionRevision() != definitionRevision)) {
            throw MaterializationException.concurrentPublication(
                    "command admission no longer matches its original head");
        }
    }

    /** Ensures this receipt owns the requested kind of attempt. */
    public void requireIntent(MaterializationAttemptAdmission expected, TriggerKind origin) {
        if (admission != expected || trigger != origin) {
            throw MaterializationException.requestRejected("command belongs to another materialization intent");
        }
    }

    /** Requires the attempt to match the immutable admission scope. */
    public void requireAttempt(RefreshAttempt attempt) {
        if (!commandId.equals(attempt.commandId()) || !object.equals(attempt.object())
                || !incarnation.equals(attempt.incarnation())
                || !requesting.equals(attempt.requesting())
                || trigger != attempt.trigger() || baseObjectRevision != attempt.baseObjectRevision()
                || definitionRevision != attempt.definitionRevision()) {
            throw MaterializationException.requestRejected(
                    "attempt does not match its exact original command admission");
        }
    }

    /** Completes the original admission with its exact, positively published generation. */
    public AttemptCommandReceipt published(RefreshAttempt attempt, GenerationId generation,
            boolean modeConfigurationApplied) {
        requireAttempt(attempt);
        if (publication.isPresent()) {
            throw MaterializationException.concurrentPublication("command has already published");
        }
        if (modeConfigurationApplied
                != intent.filter(AttemptCommandIntent.ModeChange.class::isInstance).isPresent()) {
            throw MaterializationException.evidenceMismatch(
                    "mode publication does not prove its requested configuration");
        }
        return new AttemptCommandReceipt(commandId, object, incarnation, requesting, admission, trigger,
                baseObjectRevision, definitionRevision, intent,
                Optional.of(new Publication(attempt.id(), generation, modeConfigurationApplied)));
    }

    /** Returns the original admission or subsequent publication revision. */
    public long resultRevision() {
        return publication.isPresent() ? Math.addExact(baseObjectRevision, 1) : baseObjectRevision;
    }
}
