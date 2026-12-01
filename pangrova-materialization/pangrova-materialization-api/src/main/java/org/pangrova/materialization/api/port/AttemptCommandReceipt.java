package org.pangrova.materialization.api.port;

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
 * @param publication positive publication result, empty while admitted
 */
public record AttemptCommandReceipt(
        CommandId commandId,
        MaterializationId object,
        IncarnationId incarnation,
        Principal requesting,
        Admission admission,
        TriggerKind trigger,
        long baseObjectRevision,
        long definitionRevision,
        Optional<Publication> publication) {

    public AttemptCommandReceipt {
        requireNonNullField(commandId, "commandId");
        requireNonNullField(object, "object");
        requireNonNullField(incarnation, "incarnation");
        requireNonNullField(requesting, "requesting");
        requireNonNullField(admission, "admission");
        requireNonNullField(trigger, "trigger");
        requireNonNullField(publication, "publication");
        if (baseObjectRevision < 0 || definitionRevision < 1
                || (admission == Admission.CREATED && trigger != TriggerKind.CREATION)
                || (admission == Admission.REDEFINED && trigger != TriggerKind.REPAIR)
                || (admission == Admission.RESERVED && trigger == TriggerKind.CREATION)) {
            throw new IllegalArgumentException("invalid attempt command admission");
        }
    }

    public enum Admission { CREATED, REDEFINED, RESERVED }

    public record Publication(AttemptId attempt, GenerationId generation) {
        public Publication {
            requireNonNullField(attempt, "attempt");
            requireNonNullField(generation, "generation");
        }
    }

    public static AttemptCommandReceipt admitted(CommandId commandId, MaterializationObject header,
            Principal requester, Admission admission, TriggerKind trigger) {
        return new AttemptCommandReceipt(commandId, header.id(), header.incarnation(), requester,
                admission, trigger, header.revision(), header.definitionRevision(), Optional.empty());
    }

    public static AttemptCommandReceipt reserved(RefreshAttempt attempt) {
        return new AttemptCommandReceipt(attempt.commandId(), attempt.object(), attempt.incarnation(),
                attempt.requesting(), Admission.RESERVED, attempt.trigger(), attempt.baseObjectRevision(),
                attempt.definitionRevision(), Optional.empty());
    }

    /** Requires the current incarnation and requester to match the original admission. */
    public void requireScope(MaterializationObject header, Principal requester) {
        if (!object.equals(header.id()) || !incarnation.equals(header.incarnation())
                || !requesting.equals(requester)) {
            throw MaterializationException.requestRejected("command belongs to another materialization scope");
        }
        if (publication.isEmpty() && (header.revision() != baseObjectRevision
                || header.definitionRevision() != definitionRevision)) {
            throw MaterializationException.concurrentPublication(
                    "command admission no longer matches its original head");
        }
    }

    /** Ensures this receipt owns the requested kind of attempt. */
    public void requireIntent(Admission expected, TriggerKind origin) {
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
    public AttemptCommandReceipt published(RefreshAttempt attempt, GenerationId generation) {
        requireAttempt(attempt);
        if (publication.isPresent()) {
            throw MaterializationException.concurrentPublication("command has already published");
        }
        return new AttemptCommandReceipt(commandId, object, incarnation, requesting, admission, trigger,
                baseObjectRevision, definitionRevision, Optional.of(new Publication(attempt.id(), generation)));
    }

    /** Returns the original admission or subsequent publication revision. */
    public long resultRevision() {
        return publication.isPresent() ? Math.addExact(baseObjectRevision, 1) : baseObjectRevision;
    }
}
