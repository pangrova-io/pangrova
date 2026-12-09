package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof.ManifestEvidence;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/**
 * Structural proof of one ordinary bounded SDK inline-row deletion. The actual Native observer must
 * derive visibility and format-selected dependencies from exact provider versions. This object never
 * admits a row selection, writes external carriers, grants deletion rights, or advances a catalog head.
 */
public final class LanceInlineRowDeletionProof {
    private final SourcePublicationReservation reservation;
    private final AcceptedSourceClosure acceptedBase;
    private final ExactReceipt manifest;
    private final ExactReceipt transaction;
    private final List<ExactReceipt> retainedMembers;
    private final String retainedMembershipSha256;
    private final long rows;

    private LanceInlineRowDeletionProof(SourcePublicationReservation reservation, AcceptedSourceClosure acceptedBase,
            ExactReceipt manifest, ExactReceipt transaction, List<ExactReceipt> retainedMembers,
            String retainedMembershipSha256, long rows) {
        this.reservation = reservation;
        this.acceptedBase = acceptedBase;
        this.manifest = manifest;
        this.transaction = transaction;
        this.retainedMembers = List.copyOf(retainedMembers);
        this.retainedMembershipSha256 = retainedMembershipSha256;
        this.rows = rows;
    }

    public SourcePublicationReservation reservation() { return reservation; }
    public AcceptedSourceClosure acceptedBase() { return acceptedBase; }
    public ExactReceipt manifest() { return manifest; }
    public ExactReceipt transaction() { return transaction; }
    public List<ExactReceipt> retainedMembers() { return retainedMembers; }
    public String retainedMembershipSha256() { return retainedMembershipSha256; }
    public long rows() { return rows; }

    /** Native observation of the exact reopened accepted and candidate manifests, not caller-generated locations. */
    public record Observation(ManifestEvidence manifest, List<Required> selected) {
        public Observation {
            Objects.requireNonNull(manifest);
            selected = List.copyOf(selected);
            if (selected.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
                throw new IllegalArgumentException("Inline row mutation has a bounded complete carrier set");
            }
        }
    }

    /**
     * Independent sidecar/embedded-transaction and stable logical-row visibility observation.
     * The stable ID set is exactly the original requested set, not a count or inferred physical positions.
     */
    public record RowDeletion(Observation candidate, ExactReceipt transaction, List<Long> removedStableIds) {
        public RowDeletion {
            Objects.requireNonNull(candidate);
            Objects.requireNonNull(transaction);
            removedStableIds = List.copyOf(removedStableIds);
            if (removedStableIds.isEmpty() || removedStableIds.size() > NativeDatasetMutationCodec.MAX_PHYSICAL_ROWS
                    || removedStableIds.stream().distinct().count() != removedStableIds.size()) {
                throw new IllegalArgumentException("Bounded distinct observed stable IDs are required");
            }
        }
    }

    /**
     * Reconcile a complete original durable receipt set with independently observed Native base and candidate
     * manifests. Inline deletion metadata is inside the verified candidate manifest; only unchanged existing
     * dependency revisions may be selected. Removed whole fragments may reduce the physical member set.
     */
    public static LanceInlineRowDeletionProof verify(SourcePublicationReservation reservation,
            PrepareRowDeleteRequest request, PrepareRowDeleteResult joined,
            AcceptedSourceClosure accepted, Observation original, RowDeletion deletion) {
        var source = NativeDatasetMutationCodec.requireRequest(request);
        var frozenManifest = SourceMutationOutput.frozenRowDeletion(
                reservation, request, joined, SourceMutationOutputKind.MANIFEST);
        var frozenTransaction = SourceMutationOutput.frozenRowDeletion(
                reservation, request, joined, SourceMutationOutputKind.TRANSACTION);
        var existing = sourceReceiptSet(source, request, accepted);
        var baseManifest = original.manifest();
        var candidateManifest = deletion.candidate().manifest();
        requireOriginal(reservation, source, accepted, baseManifest);
        if (!frozenManifest.output().verified(candidateManifest.manifest().revision(),
                    candidateManifest.manifest().sha256()).equals(candidateManifest.manifest())
                || !frozenTransaction.output().verified(deletion.transaction().revision(),
                    deletion.transaction().sha256()).equals(deletion.transaction())) {
            throw new IllegalArgumentException("Observed row mutation differs from frozen SDK carrier bytes");
        }
        requireVisibility(reservation, request, baseManifest, joined, deletion);
        var scope = new CatalogObjectMembership.Scope(source.exactRevisionScopeSha256(), source.datasetUri());
        var originalMembership = CatalogObjectMembership.verifyExact(scope, original.selected().iterator(),
                existing.objects().iterator());
        if (originalMembership.objectCount(scope) != accepted.dataObjects()
                || !originalMembership.digest(scope).equals(accepted.dataMembershipSha256())) {
            throw new IllegalArgumentException("Inline mutation base closure differs from its accepted receipt seal");
        }
        var kept = retainExisting(existing.objects(), deletion.candidate().selected());
        var candidateMembership = CatalogObjectMembership.verifyExact(scope, deletion.candidate().selected().iterator(),
                kept.iterator());
        if (candidateManifest.rows() > 0 && kept.isEmpty()) {
            throw new IllegalArgumentException("Nonempty row mutation candidate lacks physical data");
        }
        return new LanceInlineRowDeletionProof(reservation, accepted, candidateManifest.manifest(),
                deletion.transaction(), kept, candidateMembership.digest(scope), candidateManifest.rows());
    }

    private static NativeDatasetReadReceiptCodec.SelectedReadReceipts sourceReceiptSet(
            AcceptedSourceSnapshot source, PrepareRowDeleteRequest request, AcceptedSourceClosure accepted) {
        var existing = NativeDatasetReadReceiptCodec.decodeSelection(request.getSource().getExactReceipts(),
                source, Optional.empty());
        if (!accepted.publication().equals(SourceRetentionIdentity.from(source))
                || !accepted.manifest().equals(existing.manifest())
                || accepted.dataObjects() != existing.completeDataObjects()
                || !accepted.dataMembershipSha256().equals(existing.completeMembershipSha256())) {
            throw new IllegalArgumentException("Original row mutation receipts differ from catalog seal");
        }
        return existing;
    }

    private static void requireOriginal(SourcePublicationReservation reservation, AcceptedSourceSnapshot source,
            AcceptedSourceClosure accepted, ManifestEvidence manifest) {
        if (manifest.version() != source.version() || manifest.rows() != reservation.base().rows()
                || !manifest.schemaSha256().equals(HexFormat.of().formatHex(source.schemaSha256()))
                || !manifest.manifest().equals(accepted.manifest())) {
            throw new IllegalArgumentException("Observed row mutation base differs from original accepted version");
        }
    }

    private static void requireVisibility(SourcePublicationReservation reservation, PrepareRowDeleteRequest request,
            ManifestEvidence baseManifest, PrepareRowDeleteResult result, RowDeletion deletion) {
        var candidate = deletion.candidate().manifest();
        LanceSchemaEvolutionCandidateProof.requireFieldTree(baseManifest.fields());
        LanceSchemaEvolutionCandidateProof.requireFieldTree(candidate.fields());
        long expectedRows = Math.subtractExact(reservation.base().rows(), request.getStableRowIdsCount());
        var unsignedAscending = (Comparator<Long>) Long::compareUnsigned;
        if (candidate.version() != result.getNewVersion() || expectedRows < 0 || candidate.rows() != expectedRows
                || !candidate.schemaSha256().equals(baseManifest.schemaSha256())
                || !candidate.fieldCodecSha256().equals(baseManifest.fieldCodecSha256())
                || !candidate.fields().equals(baseManifest.fields())
                || !deletion.removedStableIds().stream().sorted(unsignedAscending).toList()
                    .equals(request.getStableRowIdsList().stream().sorted(unsignedAscending).toList())) {
            throw new IllegalArgumentException("Observed row deletion changed unrelated schema or stable visibility");
        }
    }

    private static List<ExactReceipt> retainExisting(List<ExactReceipt> original, List<Required> selected) {
        var admitted = new TreeMap<String, ExactReceipt>();
        original.forEach(receipt -> admitted.put(receipt.uri(), receipt));
        var retained = new ArrayList<ExactReceipt>(selected.size());
        for (var required : selected) {
            var receipt = admitted.get(required.uri());
            if (receipt == null) {
                // External/new deletion carriers require a separately allocated and verified output.
                throw new IllegalArgumentException("Inline row mutation cannot add physical dependency objects");
            }
            retained.add(receipt);
        }
        return List.copyOf(retained);
    }
}
