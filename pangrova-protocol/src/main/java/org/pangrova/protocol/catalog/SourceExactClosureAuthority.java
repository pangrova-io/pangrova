package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.OriginalInputDefinitionScope;
import org.pangrova.connector.api.metadata.OriginalBlobCreateScope;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.LanceBlobMemberProofVerifier.MemberProof;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.LanceBlobExtentPriorNeed;
import org.pangrova.protocol.v2.LanceBlobMemberProof;
import org.pangrova.protocol.v2.LanceReadObjectReceipt;

import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.function.Consumer;

/**
 * Private format-control extension of the existing catalog authority. It does not negotiate a
 * producer, issue a qualified Native call, enable any SQL route, or authorize physical cleanup.
 */
public interface SourceExactClosureAuthority extends AcceptedSourceClosure.Lookup {
    int MAX_SELECTED_PATH_BYTES = 512 * 1024;

    /**
     * The original complete seal and a bounded explicitly selected subset of its retained receipts.
     * The selected digest covers only this subset; it never represents a new complete closure.
     */
    record SelectedMembers(AcceptedSourceClosure closure, List<ExactReceipt> receipts,
            String selectedMembershipSha256) {
        public SelectedMembers {
            Objects.requireNonNull(closure).requireLegacy();
            receipts = List.copyOf(receipts);
            if (receipts.size() > MAX_SELECTED_MEMBERS || receipts.size() > closure.dataObjects()
                    || !Sha256Digests.isSha256Hex(selectedMembershipSha256)) {
                throw new IllegalArgumentException("Invalid bounded accepted source selection");
            }
        }
    }

    /** A typed accepted extent under the original Query retention owner; not a provider grant. */
    record ExtentReadSnapshot(SourceSnapshot snapshot, AcceptedSourceClosure closure,
            ByteString semanticSchemaSha256) {
        public ExtentReadSnapshot {
            Objects.requireNonNull(snapshot);
            Objects.requireNonNull(closure);
            var reference = snapshot.reference();
            var table = snapshot.table();
            if (semanticSchemaSha256 == null || semanticSchemaSha256.size() != 32
                    || closure.profile() != AcceptedSourceClosure.Profile.EXTENT_PACK
                    || !closure.publication().equals(SourceRetentionIdentity.from(reference))
                    || table.version() != reference.version() || table.rows() != closure.extentPack().root().getRows()
                    || !table.tableId().equals(reference.tableId()) || table.generation() != reference.generation()
                    || !table.datasetUri().equals(reference.datasetUri())
                    || !table.key().tenant().equals(reference.tenant())
                    || !java.util.Arrays.equals(table.schemaSha256(), reference.schemaSha256())) {
                throw new IllegalArgumentException("Typed extent differs from its original held snapshot");
            }
        }
    }

    /** Immutable original link and exact catalog witness, not a provider or read grant. */
    final class ExtentAncestorRequest {
        private final CatalogExecutionBinding catalog;
        private final LanceBlobExtentPriorNeed need;

        private ExtentAncestorRequest(CatalogExecutionBinding catalog, LanceBlobExtentPriorNeed need) {
            this.catalog = Objects.requireNonNull(catalog);
            this.need = Objects.requireNonNull(need);
            if (!need.getUnknownFields().asMap().isEmpty() || need.getReceiptSha256().size() != 32
                    || need.getPageSha256().size() != 32) {
                throw new IllegalArgumentException("Invalid original extent ancestor link");
            }
        }

        public static ExtentAncestorRequest fromWire(CatalogExecutionBinding catalog, LanceBlobExtentPriorNeed need) {
            return new ExtentAncestorRequest(catalog, need);
        }

        public long version() { return need.getVersion(); }
        public long offset() { return need.getOffset(); }
        public int length() { return need.getLength(); }
        public String receiptSha256() {
            return java.util.HexFormat.of().formatHex(need.getReceiptSha256().toByteArray());
        }
        public String pageSha256() {
            return java.util.HexFormat.of().formatHex(need.getPageSha256().toByteArray());
        }

        /** Match the exact elected write catalog while the original reservation is held. */
        public void requireElectedCatalog(LanceOriginalInputCohort.InputRequest request) {
            if (!request.wireRequest().getAppendBase().getSnapshot().getCatalog().equals(catalog)) {
                throw new IllegalArgumentException("Original extent append ancestor differs from elected catalog");
            }
        }

        /** Same catalog validation the canonical native reference encoder applies. */
        public void requireCatalogFor(AcceptedSourceSnapshot reference) {
            SourceSnapshotCodec.encodeExtent(reference, catalog);
        }

        CatalogExecutionBinding catalog() { return catalog; }
    }

    /** Original accepted ancestor and its sole existing typed closure; no alternate receipt representation. */
    record ExtentAncestor(AcceptedSourceSnapshot reference, AcceptedSourceClosure closure) {
        public ExtentAncestor {
            Objects.requireNonNull(reference);
            Objects.requireNonNull(closure);
            closure.extentPack();
            if (!closure.publication().equals(SourceRetentionIdentity.from(reference))) {
                throw new IllegalArgumentException("Original ancestor closure differs from its accepted reference");
            }
        }
    }

    /** Explicitly selected extent receipts; the selected digest is not a legacy complete seal. */
    final class ExtentSelectedMembers {
        private final ExtentReadSnapshot held;
        private final List<MemberProof> proofs;
        private final List<LanceReadObjectReceipt> receipts;
        private final String selectedMembershipSha256;

        /** Recheck bounded receipt framing; only the existing owner operation grants selection. */
        public ExtentSelectedMembers(ExtentReadSnapshot held, List<MemberProof> proofs,
                List<ExactReceipt> supplied) {
            this.held = Objects.requireNonNull(held);
            this.proofs = List.copyOf(proofs);
            proofs = this.proofs;
            var selected = List.copyOf(supplied);
            var reference = held.snapshot().reference();
            var extent = held.closure().extentPack();
            var scope = new CatalogObjectMembership.Scope(reference.exactRevisionScopeSha256(), reference.datasetUri());
            if (proofs.size() != selected.size() || proofs.size() > MAX_SELECTED_MEMBERS
                    || proofs.size() > extent.dataObjects()) {
                throw new IllegalArgumentException("Invalid bounded original extent selection");
            }
            var verified = new java.util.ArrayList<LanceReadObjectReceipt>(selected.size());
            String previous = "";
            for (int i = 0; i < proofs.size(); i++) {
                var proof = proofs.get(i);
                if (proof.relativePath().compareTo(previous) <= 0) {
                    throw new IllegalArgumentException("Extent selection differs from its ordered original receipts");
                }
                previous = proof.relativePath();
                verified.add(LanceBlobMemberProofVerifier.requireExact(
                        reference, extent.root(), proof.wire(), selected.get(i)));
            }
            this.receipts = List.copyOf(verified);
            var complete = CatalogObjectMembership.verifyExact(scope, selected.stream()
                    .map(receipt -> new Required(receipt.uri(), receipt.revision().sizeBytes())).iterator(),
                    selected.iterator());
            this.selectedMembershipSha256 = complete.digest(scope);
        }

        public ExtentReadSnapshot held() { return held; }
        public List<LanceBlobMemberProof> proofs() { return proofs.stream().map(MemberProof::wire).toList(); }
        public List<LanceReadObjectReceipt> receipts() { return receipts; }
        public String selectedMembershipSha256() { return selectedMembershipSha256; }
    }

    /** Pin only the exact typed extent using the original Query Blob owner. No implicit legacy fallback. */
    record OriginalBlobAppendBase(SourceSnapshot snapshot, AcceptedSourceClosure.Profile profile) {
        public OriginalBlobAppendBase {
            Objects.requireNonNull(snapshot);
            Objects.requireNonNull(profile);
            var table = snapshot.table();
            var reference = snapshot.reference();
            if (table.version() <= 0 || table.rows() <= 0 || table.version() != reference.version()
                    || !table.tableId().equals(reference.tableId()) || table.generation() != reference.generation()
                    || !table.datasetUri().equals(reference.datasetUri())
                    || !table.key().tenant().equals(reference.tenant())
                    || !java.util.Arrays.equals(table.schemaSha256(), reference.schemaSha256())) {
                throw new IllegalArgumentException("Original Blob APPEND metadata differs from its accepted source");
            }
        }
    }

    /** Recheck the exact current empty managed definition and provider route without creating a publication. */
    default OriginalBlobCreateScope originalBlobCreateScope(OriginalInputDefinitionScope scope,
            SourceTableState selected) {
        throw new UnsupportedOperationException("Original Blob CREATE scope is not qualified");
    }

    /** Metadata discovery of the original current positive definition; absent only for no positive source. */
    default java.util.Optional<OriginalBlobAppendBase> currentOriginalBlobAppendBase(
            OriginalInputDefinitionScope scope) {
        throw new UnsupportedOperationException("Original Blob APPEND profile is not qualified");
    }

    /** Explicit current profile from the same original Query/source owner; absence is not legacy. */
    default OriginalBlobAppendBase originalBlobAppendBase(OriginalInputDefinitionScope scope,
            org.pangrova.connector.api.metadata.SourceTableState expected) {
        throw new UnsupportedOperationException("Original Blob APPEND profile is not qualified");
    }

    /** Exact profile of the already held historical Dataset publication; no new query pin or fallback. */
    default AcceptedSourceClosure.Profile retainedBlobProfile(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, SnapshotPinOwner heldSourceOwner) {
        throw new UnsupportedOperationException("Original retained Blob profile is not qualified");
    }

    /** Observe the exact historical source before typed Dataset enrollment. Empty is an authoritative non-extent. */
    default java.util.Optional<ExtentReadSnapshot> retainedExtentTrainingDeclaration(OriginalInputDefinitionScope scope,
            long version, org.pangrova.connector.api.metadata.table.TableIdentity expected) {
        throw new UnsupportedOperationException("Original typed Dataset declaration is not qualified");
    }

    /** Revalidate the original already-held typed Dataset metadata; no provider admission or query pin. */
    default java.util.Optional<ExtentReadSnapshot> retainedExtentTrainingValidation(
            org.pangrova.connector.api.metadata.SourceTableKey key, SourceRetentionIdentity identity,
            SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Original typed Dataset metadata validation is not qualified");
    }

    /** Same original Dataset lifecycle pin; the original signed Worker admission must precede this operation. */
    default ExtentReadSnapshot pinOriginalExtentTraining(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, SnapshotPinOwner owner) {
        throw new UnsupportedOperationException("Original typed Dataset pin is not qualified");
    }

    /** Use the original retained-media hold for the already accepted typed source, not a new read owner. */
    default ExtentReadSnapshot pinOriginalExtentMedia(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity) {
        throw new UnsupportedOperationException("Original typed retained media is not qualified");
    }

    /** Resolve selected typed receipts under the original retained-media hold. */
    default ExtentSelectedMembers selectOriginalExtentMedia(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, List<MemberProof> proofs) {
        throw new UnsupportedOperationException("Original typed retained media is not qualified");
    }

    /** Resolve only an exact reached pack ancestor under the same original retained-media hold. */
    default ExtentAncestor resolveOriginalExtentMediaAncestor(
            OriginalInputDefinitionScope scope, SourceRetentionIdentity identity, ExtentAncestorRequest request) {
        throw new UnsupportedOperationException("Original typed retained media ancestor is not qualified");
    }

    /** Pin only the exact typed extent using the original Query Blob owner. No implicit legacy fallback. */
    default ExtentReadSnapshot pinOriginalExtent(OriginalInputDefinitionScope scope, SourceRetentionIdentity identity) {
        throw new UnsupportedOperationException("Original typed extent read is not qualified");
    }

    /** Exact metadata only for a reached ancestor link from the original current pinned extent Worker. */
    default ExtentAncestor resolveOriginalExtentAncestor(
            OriginalInputDefinitionScope scope, SourceRetentionIdentity identity, ExtentAncestorRequest request) {
        throw new UnsupportedOperationException("No original retained extent ancestor owner");
    }

    /** Validate the same original active Query pin and resolve official selected proofs in the same transaction. */
    default ExtentSelectedMembers selectOriginalExtent(OriginalInputDefinitionScope scope,
            SourceRetentionIdentity identity, List<MemberProof> proofs) {
        throw new UnsupportedOperationException("Original typed extent read is not qualified");
    }

    /** Freeze the private exact cohort before SDK issuance; never automatically enroll an old producer. */
    void enrollExactClosure(SourcePublicationReservation reservation);

    /** Admit independently selected receipts only against the original, already joined producer ACK. */
    void admitExactClosure(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
            SourcePrepareInvocation invocation, ExactReceipt manifest, long dataCount, String dataSha256,
            Iterator<Required> selected, Iterator<ExactReceipt> receipts);

    /**
     * Resolve a bounded set of explicit format-selected objects (e.g. one fragment's carriers)
     * from the original accepted publication. Return the original manifest seal and precisely
     * the selected data receipts in canonical key order. Empty selections are valid; callers
     * requiring every member use the streaming visit, not this subset API.
     */
    SelectedMembers selectAcceptedExactMembers(AcceptedSourceSnapshot reference, List<Required> selected);

    /**
     * Original terminal/query-drained metadata cleanup only. The durable owner must independently
     * prove that no Worker task, write intent, receipt, or source publication was ever issued.
     * A false result leaves the exact hold untouched.
     */
    default boolean releaseOriginalMediaBeforeWrite(org.pangrova.connector.api.metadata.SourceTableKey key,
            org.pangrova.connector.api.metadata.SourceRetentionIdentity identity, String executionId) {
        return false;
    }

    /** Visit normalized retained exact data receipts from the same original accepted authority. */
    void visitAcceptedExactMembers(AcceptedSourceSnapshot reference, Consumer<ExactReceipt> visitor);
}
