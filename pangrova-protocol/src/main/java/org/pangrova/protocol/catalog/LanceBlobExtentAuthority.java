package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.LanceBlobExtentInventory.Observation;
import org.pangrova.protocol.catalog.LanceBlobExtentLookup.Ancestor;
import org.pangrova.protocol.catalog.LanceBlobExtentLookup.Link;
import org.pangrova.protocol.catalog.LanceBlobExtentLookup.Proofs;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence.Expected;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobExtentPackReference;
import org.pangrova.protocol.v2.LanceBlobExtentPriorNeed;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceBlobStageInventory;

import java.util.List;
import java.util.Optional;

/**
 * Binds original extent calls to one of the existing catalog owners. Only the catalog protocol handles
 * Native messages. The ledger must validate each read pin or write reservation in its storage transaction.
 */
@Internal
public abstract class LanceBlobExtentAuthority implements SourceExactClosureAuthority, LanceBlobStageAuthority {
    protected abstract ExtentSelectedMembers selectHeldMembers(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, Proofs selection, SnapshotPinOwner owner);

    protected abstract Ancestor readHeldAncestor(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, Link link, SnapshotPinOwner owner);

    protected abstract ExtentSelectedMembers selectAppendMembers(SourcePublicationReservation reservation,
            Expected grant, Proofs selection);

    protected abstract Ancestor readAppendAncestor(SourcePublicationReservation reservation, Expected grant, Link link);

    protected abstract Optional<LanceBlobExtentInventory> readInventory(SourcePublicationReservation reservation);

    protected abstract LanceBlobExtentInventory finishInventory(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] raw);

    protected abstract Observation recordObservation(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobCandidateCodec.OriginalObserverCall original, byte[] response);

    protected abstract Optional<Observation> readObservation(SourcePublicationReservation reservation);

    @Override
    public final ExtentSelectedMembers selectOriginalExtent(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, List<LanceBlobMemberProof> proofs) {
        return selectHeldMembers(scope, identity, new Proofs(proofs),
                SnapshotPinOwner.forBlobRead(scope.executionId()));
    }

    @Override
    public final ExtentSelectedMembers selectOriginalExtentMedia(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, List<LanceBlobMemberProof> proofs) {
        return selectHeldMembers(scope, identity, new Proofs(proofs),
                SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()));
    }

    @Override
    public final ExtentSelectedMembers selectOriginalExtentAppendMembers(SourcePublicationReservation reservation,
            Expected grant, List<LanceBlobMemberProof> proofs) {
        return selectAppendMembers(reservation, grant, new Proofs(proofs));
    }

    @Override
    public final LanceBlobExtentPackReference resolveOriginalExtentAncestor(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, CatalogExecutionBinding catalog, LanceBlobExtentPriorNeed need) {
        var link = Link.reached(catalog, need);
        return readHeldAncestor(scope, identity, link, SnapshotPinOwner.forBlobRead(scope.executionId()))
                .bind(link.catalog());
    }

    @Override
    public final LanceBlobExtentPackReference resolveOriginalExtentMediaAncestor(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, CatalogExecutionBinding catalog, LanceBlobExtentPriorNeed need) {
        var link = Link.reached(catalog, need);
        return readHeldAncestor(scope, identity, link, SnapshotPinOwner.forOriginalRetainedMedia(scope.executionId()))
                .bind(link.catalog());
    }

    @Override
    public final LanceBlobExtentPackReference resolveOriginalExtentAppendAncestor(
            SourcePublicationReservation reservation, Expected grant, CatalogExecutionBinding catalog,
            LanceBlobExtentPriorNeed need) {
        var link = Link.reached(catalog, need);
        return readAppendAncestor(reservation, grant, link).bind(link.catalog());
    }

    @Override
    public final Optional<LanceBlobStageInventory> reopenExtentBlobInventory(SourcePublicationReservation reservation) {
        return readInventory(reservation).map(LanceBlobExtentInventory::inventory);
    }

    @Override
    public final LanceBlobStageInventory finalizeExtentBlobStage(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] raw) {
        return finishInventory(reservation, invocation, raw).inventory();
    }

    @Override
    public final LanceBlobCandidateObserveResult observeExtentBlobCandidate(SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobCandidateCodec.OriginalObserverCall original,
            byte[] response) {
        return recordObservation(reservation, invocation, original, response).result();
    }

    @Override
    public final Optional<LanceBlobCandidateObserveResult> reopenExtentBlobCandidate(
            SourcePublicationReservation reservation) {
        return readObservation(reservation).map(Observation::result);
    }
}
