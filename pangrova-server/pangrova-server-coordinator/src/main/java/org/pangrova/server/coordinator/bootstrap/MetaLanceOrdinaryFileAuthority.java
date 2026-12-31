package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.LanceOrdinaryFinalObjects;
import org.pangrova.protocol.catalog.LanceOrdinaryPreparationRequest;
import org.pangrova.protocol.catalog.LanceOrdinaryPublication;
import org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation;
import org.pangrova.protocol.catalog.LanceSourceDefinitions.AppendBase;

import java.util.Objects;
import java.util.Optional;

/**
 * Meta Lance ordinary-file slots and preparation callbacks are owned by MetaLanceOrdinarySlots
 * and MetaLancePublication. The original Meta path opens slots and publication callbacks through
 * those owners directly; unqualified append-base and preparation-entry operations that the Meta
 * publication owners do not expose are rejected explicitly rather than backed by a second store.
 */
final class MetaLanceOrdinaryFileAuthority implements LanceOrdinaryFileAuthority {
    private final MetaLanceOrdinarySlots slots;
    private final CoordinatorMetaRuntime runtime;

    MetaLanceOrdinaryFileAuthority(MetaLanceOrdinarySlots slots, CoordinatorMetaRuntime runtime) {
        this.slots = Objects.requireNonNull(slots);
        this.runtime = Objects.requireNonNull(runtime);
    }

    @Override
    public Session openOrdinaryFile(Original original) {
        return slots.open(original);
    }

    @Override
    public LanceOrdinaryPublicationInvocation reopenOrdinaryPreparation(
            LanceOrdinaryPreparationRequest.Authenticated original) {
        return runtime.lancePublication().reopen(original);
    }

    @Override
    public LanceOrdinaryPublication reopenOrdinaryPublication(SourcePublicationReservation reservation) {
        throw unavailable("reopenOrdinaryPublication");
    }

    @Override
    public SourcePrepareInvocation issueOrdinaryPreparation(SourcePublicationReservation reservation,
            LanceOrdinaryPreparationRequest original, String endpoint) {
        throw unavailable("issueOrdinaryPreparation");
    }

    @Override
    public LanceOrdinaryFinalObjects.Session openOrdinaryFinalObjects(
            LanceOrdinaryPreparationRequest.Authenticated original, LanceOrdinaryFinalObjects.Candidate candidate) {
        throw unavailable("openOrdinaryFinalObjects");
    }

    @Override
    public LanceOrdinaryFinalObjects.RecoveryDecision recoverOrdinaryFinalObjects(
            SourcePublicationReservation reservation) {
        throw unavailable("recoverOrdinaryFinalObjects");
    }

    @Override
    public Optional<PreparedSourcePublication> preparedOrdinaryPublication(
            SourcePublicationReservation reservation) {
        throw unavailable("preparedOrdinaryPublication");
    }

    @Override
    public AppendBase reopenOrdinaryAppendBase(org.pangrova.connector.api.metadata.SourceTableState original) {
        throw unavailable("reopenOrdinaryAppendBase");
    }

    private static UnsupportedOperationException unavailable(String operation) {
        return new UnsupportedOperationException(
                "Meta Lance ordinary file " + operation + " is owned by the original Meta publication path");
    }
}
