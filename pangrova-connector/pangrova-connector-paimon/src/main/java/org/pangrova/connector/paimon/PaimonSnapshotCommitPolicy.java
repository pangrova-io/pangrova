package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.rest.requests.CommitTableRequest;
import org.apache.paimon.shade.jackson2.com.fasterxml.jackson.databind.SerializationFeature;
import org.apache.paimon.utils.JsonSerdeUtil;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCatalogProposal;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.CatalogDeploymentFingerprint;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.connector.paimon.handle.PaimonOutputTableHandle;
import org.pangrova.protocol.catalog.PaimonCatalogFormat.JournalIntent;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import org.pangrova.protocol.catalog.enums.PaimonAcceptedRequestKind;

/**
 * Private conformance contract for a catalog-managed Paimon object table.
 * A binding is NOT a physical commit, retention pin, or authorization. Only the catalog
 * that owns the snapshot pointer may call the decision under its own publication transaction.
 * No public SDK or storage route installs this internal authority.
 */
@org.pangrova.common.api.annotation.Internal
public final class PaimonSnapshotCommitPolicy {
    private static final String PREFIX = "pangrova.snapshot-cas.v1.";
    private static final String PARENT = PREFIX + "parent";
    private static final String MEMBERS = PREFIX + "members";
    private static final String COMPACT_HISTORY = PREFIX + "compact-history";
    private static final String COMPACT_HISTORY_V1 = "accepted-compact-base-v1";
    private static final int MAX_TEXT = 8192;

    private PaimonSnapshotCommitPolicy() {}

    /** Trusted catalog values, not re-resolved from the request. Revision must rotate even on rollback. */
    public record Head(UUID tableId, String branch, String tableRoot, String namespaceId, UUID revision,
            long snapshotId) {
        public Head {
            Objects.requireNonNull(tableId);
            Objects.requireNonNull(revision);
            checkedBytes(branch);
            checkedBytes(namespaceId);
            new CatalogObjectMembership.Scope(namespaceId, tableRoot);
            if (!branch.matches("[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,254}") || snapshotId < 0) {
                throw new IllegalArgumentException("Expected a scoped object table and nonnegative catalog snapshot");
            }
        }

        CatalogObjectMembership.Scope scope() { return new CatalogObjectMembership.Scope(namespaceId, tableRoot); }

        String commitment() {
            var hash = Sha256Digests.sha256();
            for (var part : new String[]{"paimon-catalog-parent-v1", tableId.toString(), branch, tableRoot,
                    namespaceId, revision.toString(), Long.toString(snapshotId)}) {
                field(hash, checkedBytes(part));
            }
            return HexFormat.of().formatHex(hash.digest());
        }
    }

    /** Only the closure/receipt merge below can produce this attestation. */
    public static final class Membership {
        private final CatalogObjectMembership objects;
        private final Map<String, Long> immediate;

        private Membership(CatalogObjectMembership objects, Map<String, Long> immediate) {
            this.objects = objects;
            this.immediate = Map.copyOf(immediate);
        }

        /** Compare the stream that already passed closure, namespace, ordering and root checks. */
        boolean matches(PaimonRetainedPublication publication) {
            var scope = publication.root().scope();
            return objects.objectCount(scope) == publication.memberCount()
                    && Sha256Digests.equalSha256(objects.digest(scope), publication.membershipSha256());
        }
    }

    /**
     * Merge independently enumerated format closure and trusted receipts. Require direct SDK
     * roots even for an empty data table; retain only the constant-sized root map.
     */
    public static Membership membership(Head head, Snapshot snapshot, Iterator<String> requiredObjects,
            Iterator<CatalogObjectMembership.Receipt> receipts) {
        var selected = new Iterator<CatalogObjectMembership.Required>() {
            @Override public boolean hasNext() { return requiredObjects.hasNext(); }
            @Override public CatalogObjectMembership.Required next() {
                return new CatalogObjectMembership.Required(requiredObjects.next(), -1);
            }
        };
        return verifySelection(head, snapshot, selected, receipts);
    }

    /**
     * Strong prepare ingress for the qualified append subset. Metadata codecs run only through the independently
     * admitted historical view; the prepared ledger must match these selected paths and all format-declared sizes.
     */
    static VerifiedSelection appendMembership(Head head, String schemaFingerprint, Snapshot snapshot,
            PaimonSharedObjectFileIO historical, PaimonManifestClosure.Budget budget) throws IOException {
        return appendMembership(head, schemaFingerprint, snapshot, historical, budget, false);
    }

    static VerifiedSelection appendMembership(Head head, String schemaFingerprint, Snapshot snapshot,
            PaimonSharedObjectFileIO historical, PaimonManifestClosure.Budget budget, boolean compactHistory)
            throws IOException {
        historical.requireRetainedScope(head.scope());
        var bound = PaimonRetainedSchema.open(head, schemaFingerprint, snapshot, historical, budget);
        // Only the original SDK prepare path may seal this candidate. The ordinary read and
        // export paths use appendSelection and cannot acquire a LOOKUP row grant here.
        if (PaimonFixedPrimaryKeyWriteEffect.managedLookupMor(bound.schema(), head.tableRoot())) {
            if (snapshot.commitKind() != Snapshot.CommitKind.APPEND || snapshot.changelogManifestList() != null) {
                throw new IOException("A write-only LOOKUP append cannot create maintenance outputs");
            }
            var inventory = PaimonManifestClosure.inspectLookupMor(
                    bound.table(), snapshot, historical, bound.remaining(), () -> {}).data();
            requireLookupReadWindow(inventory);
            return sealSelection(head, snapshot, inventory.physical(), historical, () -> {});
        }
        return appendSelection(head, snapshot, bound, historical, compactHistory, () -> {});
    }

    /** A new append must leave every complete logical bucket within one exact read grant. */
    private static void requireLookupReadWindow(PaimonManifestClosure.MowSelection inventory) throws IOException {
        for (var bucket : inventory.buckets().values()) {
            var indexes = new java.util.HashSet<String>();
            for (var file : bucket) {
                var vector = inventory.vectors().get(file.uri());
                if (vector != null) indexes.add(vector.path());
            }
            if (bucket.size() + indexes.size() > org.pangrova.protocol.catalog.PaimonRetainedFileRead.MAX_BATCH) {
                throw new IOException("LOOKUP append exceeds the original bucket read limit");
            }
        }
    }

    static VerifiedSelection appendSelection(Head head, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            PaimonSharedObjectFileIO historical, boolean compactHistory, Runnable checkpoint) throws IOException {
        checkpoint.run();
        historical.requireRetainedScope(head.scope());
        if (PaimonFixedPrimaryKeyWriteEffect.writeOnlyMow(bound.schema())) {
            if (snapshot.commitKind() != Snapshot.CommitKind.APPEND) {
                throw new IOException("Expected a write-only MOW append successor");
            }
            return mowReadMembership(head, snapshot, bound, historical, checkpoint).sealed();
        }
        if (PaimonFixedPrimaryKeyCompaction.supports(bound.table())) {
            if (snapshot.commitKind() != Snapshot.CommitKind.APPEND) {
                throw new IOException("Expected original fixed primary-key INSERT successor");
            }
            return fixedPrimaryKeyReadMembership(head, snapshot, bound, historical, checkpoint).sealed();
        }
        if (PaimonFixedSequenceCompaction.managed(bound.schema())) {
            if (snapshot.commitKind() != Snapshot.CommitKind.APPEND) throw new IOException("Expected fixed APPEND");
            return segmentedSelection(head, snapshot, bound, historical, compactHistory, checkpoint).proof();
        }
        var selection = compactHistory
                ? PaimonManifestClosure.inspectAppendCompactedBase(
                        bound.table(), snapshot, historical, bound.remaining(), checkpoint)
                : PaimonManifestClosure.inspectAppendSelection(
                        bound.table(), snapshot, historical, bound.remaining(), checkpoint);
        return sealSelection(head, snapshot, selection, historical, checkpoint);
    }

    /**
     * Private COMPACT candidate selection. Callers must open the independently
     * admitted candidate view.
     * This is an exact receipt/closure proof, not a catalog publication.
     */
    static VerifiedSelection compactionMembership(Head head, String schemaFingerprint, Snapshot snapshot,
            PaimonSharedObjectFileIO historical, PaimonManifestClosure.Budget budget, Runnable checkpoint)
            throws IOException {
        checkpoint.run();
        historical.requireRetainedScope(head.scope());
        var bound = PaimonRetainedSchema.open(head, schemaFingerprint, snapshot, historical, budget);
        return compactionSelection(head, snapshot, bound, historical, checkpoint);
    }

    static VerifiedSelection compactionSelection(Head head, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            PaimonSharedObjectFileIO historical, Runnable checkpoint) throws IOException {
        checkpoint.run();
        historical.requireRetainedScope(head.scope());
        if (PaimonFixedSequenceCompaction.managed(bound.schema())) {
            if (snapshot.commitKind() != Snapshot.CommitKind.COMPACT) throw new IOException("Expected fixed COMPACT");
            return segmentedSelection(head, snapshot, bound, historical, true, checkpoint).proof();
        }
        var selected = PaimonManifestClosure.inspectCompactionSelection(
                bound.table(), snapshot, historical, bound.remaining(), checkpoint);
        return sealSelection(head, snapshot, selected, historical, checkpoint);
    }

    /** The fixed-key metadata closure reuses the same immutable provider membership owner. */
    record FixedKeyVerified(org.apache.paimon.table.FileStoreTable table,
            PaimonManifestClosure.FixedPrimaryKeySelection inventory, VerifiedSelection sealed) {}

    static FixedKeyVerified fixedPrimaryKeyCompactionMembership(Head head, String schemaFingerprint,
            Snapshot snapshot, PaimonSharedObjectFileIO historical, PaimonManifestClosure.Budget budget,
            Runnable checkpoint) throws IOException {
        checkpoint.run();
        historical.requireRetainedScope(head.scope());
        if (snapshot.commitKind() != Snapshot.CommitKind.COMPACT) {
            throw new IOException("Expected an original fixed primary-key compaction candidate");
        }
        var bound = PaimonRetainedSchema.open(head, schemaFingerprint, snapshot, historical, budget);
        var fixed = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                bound.table(), snapshot, historical, bound.remaining(), checkpoint);
        return new FixedKeyVerified(bound.table(), fixed,
                sealSelection(head, snapshot, fixed.physical(), historical, checkpoint));
    }

    /** Read the same exact accepted fixed-key closure under the original publication owner. */
    static FixedKeyVerified fixedPrimaryKeyReadMembership(Head head, Snapshot snapshot,
            PaimonRetainedSchema.Bound bound, PaimonSharedObjectFileIO historical, Runnable checkpoint)
            throws IOException {
        checkpoint.run();
        historical.requireRetainedScope(head.scope());
        var fixed = PaimonManifestClosure.inspectFixedPrimaryKeySelection(
                bound.table(), snapshot, historical, bound.remaining(), checkpoint);
        return new FixedKeyVerified(bound.table(), fixed,
                sealSelection(head, snapshot, fixed.physical(), historical, checkpoint));
    }

    record MowVerified(org.apache.paimon.table.FileStoreTable table,
            PaimonManifestClosure.MowSelection inventory, VerifiedSelection sealed) {}

    /** The same original immutable membership owner, with the SDK index dependency closure included. */
    static MowVerified mowReadMembership(Head head, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            PaimonSharedObjectFileIO historical, Runnable checkpoint) throws IOException {
        var selected = selectMow(head, snapshot, bound, historical, checkpoint);
        return new MowVerified(bound.table(), selected,
                sealSelection(head, snapshot, selected.physical(), historical, checkpoint));
    }

    /** Planning needs the validated SDK inventory, without a second retained list of original receipts. */
    static PaimonManifestClosure.MowSelection mowPlanningSelection(Head head, Snapshot snapshot,
            PaimonRetainedSchema.Bound bound, PaimonSharedObjectFileIO historical,
            PaimonRetainedPublication publication, Runnable checkpoint) throws IOException {
        var selected = selectMow(head, snapshot, bound, historical, checkpoint);
        var membership = verifyRetainedMembers(head, snapshot, selected.physical(), historical, checkpoint,
                ignored -> {});
        if (!membership.matches(publication)) {
            throw new IOException("MOW plan differs from its original accepted complete membership");
        }
        return selected;
    }

    static final class VerifiedDynamicHash {
        private final PaimonRetainedPublication publication;
        private final PaimonManifestClosure.DynamicHashSelection selected;
        private final PaimonRetainedObjects inventory;

        private VerifiedDynamicHash(PaimonRetainedPublication publication,
                PaimonManifestClosure.DynamicHashSelection selected, PaimonRetainedObjects inventory) {
            this.publication = publication;
            this.selected = selected;
            this.inventory = inventory;
        }

        PaimonRetainedPublication publication() { return publication; }

        PaimonManifestClosure.DynamicHashSelection selected() { return selected; }

        void requireOriginalVersion(String uri, PaimonRetainedObjects.Member actual) throws IOException {
            if (!inventory.findMember(uri).orElseThrow().equals(actual)) {
                throw new IOException("Dynamic Paimon member version differs from its accepted immutable source");
            }
        }
    }

    /** Reopens the exact dynamic data and hash-index closure under the original publication owner. */
    static VerifiedDynamicHash dynamicHashPlanningSelection(Head head, Snapshot snapshot,
            PaimonRetainedSchema.Bound bound, PaimonSharedObjectFileIO historical,
            PaimonRetainedPublication publication, Runnable checkpoint) throws IOException {
        checkpoint.run();
        historical.requireRetainedScope(head.scope());
        if (!publication.root().scope().equals(head.scope())
                || !publication.revision().equals(head.revision()) || publication.snapshot() != snapshot.id()
                || head.snapshotId() != snapshot.id()
                || publication.root().schemaId() != snapshot.schemaId()) {
            throw new IOException("Dynamic Paimon plan differs from the original publication");
        }
        var selected = PaimonManifestClosure.inspectDynamicHashKey(
                bound.table(), snapshot, historical, bound.remaining(), checkpoint);
        var membership = verifyRetainedMembers(head, snapshot, selected.physical(), historical, checkpoint,
                ignored -> {});
        if (!membership.matches(publication)) {
            throw new IOException("Dynamic Paimon plan differs from its original accepted complete membership");
        }
        return new VerifiedDynamicHash(publication, selected, historical.retainedInventory());
    }

    static VerifiedSelection dynamicHashCompactionMembership(Head parent, Snapshot original, Snapshot candidate,
            VerifiedDynamicHash verified, PaimonSharedObjectFileIO historical,
            java.util.List<PaimonCompactionStageMessage.Verified> stages, Runnable checkpoint) throws IOException {
        var publication = verified.publication();
        if (!publication.root().scope().equals(parent.scope()) || !publication.revision().equals(parent.revision())
                || publication.snapshot() != parent.snapshotId() || original.id() != parent.snapshotId()) {
            throw new IOException("Dynamic Paimon successor differs from its original publication owner");
        }
        historical.requireRetainedScope(parent.scope());
        var bound = PaimonRetainedSchema.open(parent, publication.root().schemaFingerprint(), candidate, historical,
                PaimonManifestClosure.Budget.maximum());
        var selected = PaimonManifestClosure.inspectDynamicHashKey(
                bound.table(), candidate, historical, bound.remaining(), checkpoint);
        PaimonCompactionDelta.inspectDynamicHash(bound.table(), original, verified.selected(), candidate,
                selected, stages, checkpoint);
        var originalRequired = verified.selected().physical().objects();
        var unchanged = new java.util.HashSet<String>();
        for (var member : originalRequired) {
            checkpoint.run();
            unchanged.add(member.uri());
        }
        var receipts = new java.util.ArrayList<CatalogObjectMembership.Receipt>(selected.physical().objects().size());
        var membership = verifyRetainedMembers(parent, candidate, selected.physical(), historical, checkpoint,
                receipts::add);
        for (var receipt : receipts) {
            checkpoint.run();
            if (unchanged.contains(receipt.uri())) {
                var accepted = verified.inventory.findMember(receipt.uri()).orElseThrow();
                if (!receipt.version().equals(accepted.revision().versionId())
                        || !receipt.sha256().equals(accepted.sha256())) {
                    throw new IOException("Dynamic Paimon successor changed a surviving original provider version");
                }
            }
        }
        return new VerifiedSelection(membership, receipts, selected.physical().dataFiles());
    }

    private static PaimonManifestClosure.MowSelection selectMow(Head head, Snapshot snapshot,
            PaimonRetainedSchema.Bound bound, PaimonSharedObjectFileIO historical, Runnable checkpoint)
            throws IOException {
        checkpoint.run();
        historical.requireRetainedScope(head.scope());
        return PaimonManifestClosure.inspectFixedMowSelection(
                bound.table(), snapshot, historical, bound.remaining(), checkpoint);
    }

    record VerifiedLookupMor(PaimonManifestClosure.LookupMorSelection selected,
            PaimonRetainedPublication publication, PaimonRetainedObjects inventory) {}

    /** Bind the original live files, DV dependencies and changelog objects to one exact published root. */
    static VerifiedLookupMor verifyLookupMorOriginal(Head head, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            PaimonSharedObjectFileIO historical, PaimonRetainedPublication publication, Runnable checkpoint)
            throws IOException {
        checkpoint.run();
        var scope = head.scope();
        historical.requireRetainedScope(scope);
        if (!publication.root().scope().equals(scope) || !publication.root().tableUuid().equals(head.tableId())
                || !publication.revision().equals(head.revision()) || publication.snapshot() != head.snapshotId()
                || snapshot.id() != head.snapshotId() || publication.root().schemaId() != snapshot.schemaId()) {
            throw new IOException("Lookup MOR plan differs from its original accepted publication");
        }
        var selected = PaimonManifestClosure.inspectLookupMor(
                bound.table(), snapshot, historical, bound.remaining(), checkpoint);
        var all = new PaimonManifestClosure.Selection(
                selected.completeObjects(), selected.data().physical().dataFiles());
        var sealed = verifyRetainedMembers(head, snapshot, all, historical, checkpoint, ignored -> {});
        if (!sealed.matches(publication)) {
            throw new IOException("Lookup MOR plan differs from the original DATA, DV and changelog membership");
        }
        return new VerifiedLookupMor(selected, publication, historical.retainedInventory());
    }

    static VerifiedSelection lookupMorCompactionMembership(Head head, Snapshot original, Snapshot candidate,
            VerifiedLookupMor verified, PaimonSharedObjectFileIO candidateRead,
            java.util.List<org.apache.paimon.table.sink.CommitMessageImpl> stages, Runnable checkpoint)
            throws IOException {
        var publication = verified.publication();
        if (!publication.root().scope().equals(head.scope()) || !publication.revision().equals(head.revision())
                || publication.snapshot() != head.snapshotId() || original.id() != head.snapshotId()) {
            throw new IOException("LOOKUP MOR successor differs from the original publication owner");
        }
        candidateRead.requireRetainedScope(head.scope());
        var bound = PaimonRetainedSchema.open(head, publication.root().schemaFingerprint(), candidate, candidateRead,
                PaimonManifestClosure.Budget.maximum());
        var selected = PaimonManifestClosure.inspectLookupMor(
                bound.table(), candidate, candidateRead, bound.remaining(), checkpoint);
        PaimonCompactionDelta.inspectLookupMor(bound.table(), original, verified.selected(), candidate,
                selected, stages, checkpoint);
        var unchanged = new java.util.HashSet<String>();
        for (var member : verified.selected().completeObjects()) {
            checkpoint.run();
            unchanged.add(member.uri());
        }
        var requirements = new PaimonManifestClosure.Selection(
                selected.completeObjects(), selected.data().physical().dataFiles());
        var receipts = new java.util.ArrayList<CatalogObjectMembership.Receipt>(requirements.objects().size());
        var sealed = verifyRetainedMembers(head, candidate, requirements, candidateRead, checkpoint, receipts::add);
        for (var receipt : receipts) {
            checkpoint.run();
            if (unchanged.contains(receipt.uri())) {
                var prior = verified.inventory().findMember(receipt.uri()).orElseThrow();
                if (!receipt.version().equals(prior.revision().versionId())
                        || !receipt.sha256().equals(prior.sha256())) {
                    throw new IOException("LOOKUP MOR successor changed a surviving original provider version");
                }
            }
        }
        return new VerifiedSelection(sealed, receipts, requirements.dataFiles());
    }

    record VerifiedLookupChangelog(PaimonManifestClosure.LookupChangelogSelection selected,
            java.util.List<CatalogObjectMembership.ExactReceipt> receipts) {
        VerifiedLookupChangelog {
            receipts = java.util.List.copyOf(receipts);
        }
    }

    /** Project only the changelog sidecar from an exact, already reopened and pinned SDK COMPACT. */
    static VerifiedLookupChangelog lookupChangelogMembership(Head head, Snapshot snapshot,
            PaimonRetainedSchema.Bound bound, PaimonSharedObjectFileIO historical,
            PaimonRetainedPublication publication, Runnable checkpoint) throws IOException {
        checkpoint.run();
        var scope = head.scope();
        historical.requireRetainedScope(scope);
        if (!publication.root().scope().equals(scope) || !publication.root().tableUuid().equals(head.tableId())
                || !publication.revision().equals(head.revision()) || publication.snapshot() != head.snapshotId()
                || snapshot.id() != head.snapshotId() || publication.root().schemaId() != snapshot.schemaId()) {
            throw new IOException("Lookup changelog selection differs from the original pinned COMPACT");
        }
        var selected = PaimonManifestClosure.inspectLookupChangelog(
                bound.table(), snapshot, historical, bound.remaining(), checkpoint);
        var exact = new java.util.ArrayList<CatalogObjectMembership.ExactReceipt>(selected.objects().size());
        for (var object : selected.objects()) {
            checkpoint.run();
            var member = historical.admittedMember(object.uri());
            exact.add(new CatalogObjectMembership.ExactReceipt(object.uri(), member.revision(), member.sha256()));
        }
        selected.verifyOriginal(snapshot, scope, exact.iterator());
        checkpoint.run();
        return new VerifiedLookupChangelog(selected, exact);
    }

    record VerifiedSegments(VerifiedSelection proof, Map<String, org.apache.paimon.io.DataFileMeta> sdkFiles) {}

    static VerifiedSegments segmentedSelection(Head head, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            PaimonSharedObjectFileIO historical, boolean compactHistory, Runnable checkpoint) throws IOException {
        checkpoint.run();
        historical.requireRetainedScope(head.scope());
        var selected = PaimonManifestClosure.inspectSegmented(
                bound.table(), snapshot, historical, bound.remaining(), compactHistory, checkpoint);
        if (PaimonFixedSequenceCompaction.managed(bound.schema())) {
            PaimonFixedSequenceCompaction.requireIntervals(selected, bound.table().coreOptions().bucket(),
                    PaimonCompactionCheckpoint.progress(checkpoint));
        }
        return new VerifiedSegments(sealSelection(head, snapshot, selected.physical(), historical, checkpoint),
                selected.sdkFiles());
    }

    private static VerifiedSelection sealSelection(Head head, Snapshot snapshot,
            PaimonManifestClosure.Selection selected, PaimonSharedObjectFileIO historical, Runnable checkpoint)
            throws IOException {
        var exact = new java.util.ArrayList<CatalogObjectMembership.Receipt>(selected.objects().size());
        var membership = verifyRetainedMembers(head, snapshot, selected, historical, checkpoint, exact::add);
        return new VerifiedSelection(membership, exact, selected.dataFiles());
    }

    private static Membership verifyRetainedMembers(Head head, Snapshot snapshot,
            PaimonManifestClosure.Selection selected, PaimonSharedObjectFileIO historical, Runnable checkpoint,
            java.util.function.Consumer<CatalogObjectMembership.Receipt> retain) throws IOException {
        var required = selected.objects().iterator();
        var receipts = new Iterator<CatalogObjectMembership.Receipt>() {
            @Override public boolean hasNext() { return required.hasNext(); }

            @Override public CatalogObjectMembership.Receipt next() {
                checkpoint.run();
                var object = required.next();
                try {
                    var member = historical.admittedMember(object.uri());
                    var revision = member.revision();
                    var receipt = new CatalogObjectMembership.Receipt(member.namespace(), object.uri(),
                            revision.versionId(), revision.sizeBytes(), member.sha256());
                    retain.accept(receipt);
                    return receipt;
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }
        };
        try {
            var membership = verifySelection(head, snapshot, selected.objects().iterator(), receipts);
            checkpoint.run();
            return membership;
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    record VerifiedSelection(Membership membership, java.util.List<CatalogObjectMembership.Receipt> receipts,
            Map<String, PaimonManifestClosure.DataFile> dataFiles) {
        VerifiedSelection {
            receipts = java.util.List.copyOf(receipts);
            dataFiles = Map.copyOf(dataFiles);
        }
    }

    /** Preserve independent lengths from format traversal, including non-root manifests and individual data files. */
    static Membership verifySelection(Head head, Snapshot snapshot, Iterator<CatalogObjectMembership.Required> format,
            Iterator<CatalogObjectMembership.Receipt> receipts) {
        var immediate = roots(head, snapshot);
        var outstanding = new HashMap<>(immediate);
        var selected = new Iterator<CatalogObjectMembership.Required>() {
            @Override public boolean hasNext() { return format.hasNext(); }
            @Override public CatalogObjectMembership.Required next() {
                var item = format.next();
                Long rootSize = outstanding.remove(item.uri());
                if (rootSize == null || rootSize < 0) return item;
                if (item.expectedBytes() >= 0 && item.expectedBytes() != rootSize) {
                    throw new IllegalArgumentException("Snapshot and format closure disagree on a root length");
                }
                return new CatalogObjectMembership.Required(item.uri(), rootSize);
            }
        };
        var members = CatalogObjectMembership.verify(head.scope(), selected, receipts);
        if (!outstanding.isEmpty()) throw new IllegalArgumentException("Missing snapshot metadata roots");
        return new Membership(members, immediate);
    }

    /** Sealed once by the authorized prepare path; read from immutable redo, never inferred at commit. */
    public record Claim(String journalFingerprint, String requestSha256) {
        public Claim {
            if (!Sha256Digests.isSha256Hex(journalFingerprint) || !Sha256Digests.isSha256Hex(requestSha256)) {
                throw new IllegalArgumentException("Unsealed Paimon catalog write claim");
            }
        }
    }

    /** Binds every typed wire field including snapshot counters and partition statistics, not just the roots. */
    public static String requestDigest(CommitTableRequest request) {
        var digest = PaimonCatalogProposal.newRequestDigest();
        try (var output = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                    .writeValue(output, request);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot seal typed Paimon catalog request", failure);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** Only the format can construct the canonical request after checking the durable write seal and exact closure. */
    public static PaimonCatalogProposal proposal(Head parent, Claim seal, Membership closure,
            CommitTableRequest request) {
        return proposal(parent, seal, closure, request, PaimonAcceptedRequestKind.APPEND);
    }

    static PaimonCatalogProposal proposal(Head parent, Claim seal, Membership closure,
            CommitTableRequest request, PaimonAcceptedRequestKind kind) {
        requireApplicable(parent, seal, closure, request, kind);
        var out = new BoundedRequest();
        try {
            JsonSerdeUtil.OBJECT_MAPPER_INSTANCE.writer().with(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS)
                    .writeValue(out, request);
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot encode bounded Paimon catalog request", failure);
        }
        return new PaimonCatalogProposal(parent.tableId(), parent.branch(), parent.scope(), parent.revision(),
                parent.snapshotId(), seal.journalFingerprint(), seal.requestSha256(), out.toByteArray(),
                closure.objects.digest(parent.scope()));
    }

    /** Bind metadata access by the prospective writer to the original typed handle, before any prepare exists. */
    public static void verifyPlannedAppend(JournalIntent intent, SourceCatalogDeclaration declaration,
            org.pangrova.protocol.catalog.PaimonRetainedPublication.Root root, UUID revision, long snapshot) {
        var handle = journalHandle(intent, declaration);
        if (!supportsJournal(intent, root.branch()) || !matchesHandle(handle, intent, root.tableUuid(),
                root.scope().tableRoot(), root.schemaFingerprint())
                || intent.baseSnapshotId() != (snapshot == 0 ? -1 : snapshot)
                || handle.authoritativeAppend().filter(selected -> !selected.root().equals(root)
                        || !selected.revision().equals(revision) || selected.snapshot() != snapshot).isPresent()) {
            throw new IllegalArgumentException("Paimon append parent is not the original journaled table");
        }
    }

    /** Revalidates authoritative journal bytes and catalog-held schema, not a caller's reconstructed handle. */
    public static void verifyJournalTarget(JournalIntent intent, PaimonCatalogProposal proposal,
            SourceCatalogDeclaration expected, long schemaId, String schemaFingerprint,
            java.util.Optional<org.pangrova.protocol.catalog.PaimonAcceptedRequest> originalParent) {
        var handle = journalHandle(intent, expected);
        var request = JsonSerdeUtil.fromJson(new String(proposal.requestWire(), StandardCharsets.UTF_8),
                CommitTableRequest.class);
        var target = originalParent(proposal);
        var snapshot = Objects.requireNonNull(request.getSnapshot());
        var parent = originalParent.map(prior -> PaimonOriginalAppendParent.from(target,
                handle.authoritativeAppend().map(org.pangrova.protocol.catalog.PaimonAppendSelection::root)
                        .orElse(prior.accepted().root()), schemaFingerprint, originalParent));
        String expectedBase = parent.map(PaimonOriginalAppendParent::snapshotUuid).orElse(null);
        requireSdkBase(target, expectedBase, request.getBaseSnapshotUuid(), snapshot);
        requireCompactionHistory(snapshot, parent.filter(PaimonOriginalAppendParent::compactionHistory).isPresent());
        if (!supportsJournal(intent, target.branch()) || snapshot.commitKind() != Snapshot.CommitKind.APPEND
                || !matchesHandle(handle, intent, target.tableId(), target.tableRoot(), schemaFingerprint)
                || schemaId != snapshot.schemaId() || !target.tableId().toString().equals(request.getTableId())
                || handle.authoritativeAppend().filter(selected -> !selected.revision().equals(target.revision())
                        || selected.snapshot() != target.snapshotId()).isPresent()
                || !proposal.requestDigest().equals(requestDigest(request))
                || !matchesSnapshot(intent, target, proposal, snapshot)) {
            throw new IllegalArgumentException("Prepared Paimon request differs from its authoritative write target");
        }
    }

    private static PaimonOutputTableHandle journalHandle(JournalIntent intent, SourceCatalogDeclaration expected) {
        var wire = PaimonWriteLifecycle.parseWriteBinding(intent.outputWire());
        var bound = wire.getConnector();
        var catalog = bound.getCatalog();
        var output = bound.getOutputHandle();
        if (!wire.hasConnector() || !"paimon".equals(catalog.getConnectorProvider())
                || !expected.deployment().catalog().equals(catalog.getCatalogName())
                || expected.deployment().revision() != catalog.getCatalogRevision()
                || !expected.deployment().incarnation().equals(catalog.getCatalogIncarnationId())
                || !"paimon".equals(expected.provider())
                || !CatalogDeploymentFingerprint.matches(catalog.getConfigurationFingerprint(), expected)
                || !ProtocolChecksums.sha256(output.getPayload()).equals(output.getPayloadChecksum())) {
            throw new IllegalArgumentException("Unsupported or stale Paimon catalog journal deployment");
        }
        return PaimonWriteLifecycle.boundHandle(wire);
    }

    private static boolean supportsJournal(JournalIntent intent, String branch) {
        return "main".equals(branch) && intent.ordinary()
                && ("INSERT".equals(intent.writeMode())
                        || (java.util.List.of("DELETE", "MERGE").contains(intent.writeMode())
                        && intent.baseSnapshotId() > 0));
    }

    private static boolean matchesHandle(PaimonOutputTableHandle handle, JournalIntent intent,
            UUID tableId, String location, String schemaFingerprint) {
        return handle.tableUuid().equals(tableId.toString()) && handle.tableLocation().equals(location)
                && handle.targetTable().orElseThrow().toString().equals(intent.tableName())
                && handle.schemaFingerprint().equals(schemaFingerprint) && handle.writeMode().equals(intent.writeMode())
                && handle.baseSnapshotId() == intent.baseSnapshotId()
                && ("INSERT".equals(intent.writeMode()) || (handle.authoritativeAppend().isPresent()
                        && PaimonFixedPrimaryKeyWriteEffect.supportsInsert(org.apache.paimon.schema.TableSchema
                                .fromJson(handle.authoritativeAppend().orElseThrow().seed().json()))));
    }

    private static boolean matchesSnapshot(JournalIntent intent, Head target, PaimonCatalogProposal proposal,
            Snapshot snapshot) {
        return snapshot.version() == 3 && snapshot.id() == target.snapshotId() + 1
                && intent.commitFingerprint().equals(snapshot.commitUser()) && attests(target, proposal, snapshot);
    }

    static boolean attests(Head original, PaimonCatalogProposal proposal, Snapshot snapshot) {
        return snapshot.properties() != null
                && Sha256Digests.equalSha256(original.commitment(), snapshot.properties().get(PARENT))
                && Sha256Digests.equalSha256(proposal.membershipDigest(), snapshot.properties().get(MEMBERS));
    }

    static Head originalParent(PaimonCatalogProposal proposal) {
        return new Head(proposal.tableUuid(), proposal.branch(), proposal.scope().tableRoot(),
                proposal.scope().namespaceId(), proposal.parentRevision(), proposal.parentSnapshot());
    }

    private static final class BoundedRequest extends java.io.ByteArrayOutputStream {
        @Override public synchronized void write(int value) {
            limit(1);
            super.write(value);
        }

        @Override public synchronized void write(byte[] bytes, int start, int length) {
            limit(length);
            super.write(bytes, start, length);
        }

        private void limit(int amount) {
            if (amount < 0 || amount > PaimonCatalogProposal.MAX_WIRE_BYTES - count) {
                throw new IllegalArgumentException("Paimon catalog request exceeds the retained wire limit");
            }
        }
    }

    /** A current SDK snapshot has its own generated UUID, writer identity and explicitly authored append operation. */
    static String requireSdkIdentity(Snapshot snapshot) {
        return requireAcceptedSdkIdentity(snapshot, PaimonAcceptedRequestKind.APPEND);
    }

    static String requireAcceptedSdkIdentity(Snapshot snapshot, PaimonAcceptedRequestKind kind) {
        Objects.requireNonNull(snapshot, "Paimon SDK snapshot");
        var expected = switch (kind) {
            case APPEND -> Snapshot.CommitKind.APPEND;
            case COMPACT -> Snapshot.CommitKind.COMPACT;
        };
        if (snapshot.version() != 3 || !canonicalUuid(snapshot.uuid())
                || snapshot.operation() != Snapshot.Operation.WRITE
                || snapshot.commitKind() != expected
                || snapshot.writerVersion() == null || snapshot.writerVersion().isBlank()) {
            throw new IllegalArgumentException("Expected a current SDK-authored ordinary " + kind + " snapshot");
        }
        return snapshot.uuid();
    }

    static boolean markedCompactionHistory(Snapshot snapshot) {
        if (snapshot.properties() == null || !snapshot.properties().containsKey(COMPACT_HISTORY)) return false;
        if (!COMPACT_HISTORY_V1.equals(snapshot.properties().get(COMPACT_HISTORY))) {
            throw new IllegalArgumentException("Unsupported Paimon compaction history marker");
        }
        return true;
    }

    static void requireCompactionHistory(Snapshot snapshot, boolean expected) {
        if (markedCompactionHistory(snapshot) != expected) {
            throw new IllegalArgumentException("Paimon append compaction history differs from the accepted parent");
        }
    }

    static void requireParentUuid(Head planned, String expectedBase) {
        if (planned.snapshotId() == 0 ? expectedBase != null : !canonicalUuid(expectedBase)) {
            throw new IllegalArgumentException("Paimon original parent has no exact SDK snapshot UUID");
        }
    }

    static void requireSdkBase(Head planned, String expectedBase, String suppliedBase, Snapshot snapshot) {
        requireSdkBase(planned, expectedBase, suppliedBase, snapshot, PaimonAcceptedRequestKind.APPEND);
    }

    static void requireSdkBase(Head planned, String expectedBase, String suppliedBase, Snapshot snapshot,
            PaimonAcceptedRequestKind kind) {
        requireParentUuid(planned, expectedBase);
        String created = requireAcceptedSdkIdentity(snapshot, kind);
        if (!Objects.equals(expectedBase, suppliedBase) || created.equals(expectedBase)) {
            throw new IllegalArgumentException("Paimon SDK base UUID differs from the original accepted parent");
        }
    }

    private static boolean canonicalUuid(String value) {
        if (value == null) return false;
        try {
            return UUID.fromString(value).toString().equals(value);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    static void requireUnmarked(Snapshot sdk) {
        if (sdk.properties() != null && sdk.properties().keySet().stream().anyMatch(key -> key.startsWith(PREFIX))) {
            throw new IllegalArgumentException("The SDK append supplied reserved catalog ownership properties");
        }
    }

    static Snapshot mark(Snapshot sdk, Map<String, String> evidence) {
        requireUnmarked(sdk);
        var properties = new HashMap<String, String>();
        if (sdk.properties() != null) properties.putAll(sdk.properties());
        properties.putAll(evidence);
        return copy(sdk, Map.copyOf(properties));
    }

    static Snapshot unmarked(Snapshot sdk) {
        var properties = new HashMap<String, String>();
        if (sdk.properties() != null) properties.putAll(sdk.properties());
        properties.remove(PARENT);
        properties.remove(MEMBERS);
        properties.remove(COMPACT_HISTORY);
        return copy(sdk, properties.isEmpty() ? null : Map.copyOf(properties));
    }

    private static Snapshot copy(Snapshot s, Map<String, String> properties) {
        // The pinned official Snapshot v3 constructor preserves every other SDK field, including nullable counters.
        return new Snapshot(s.version(), s.uuid(), s.id(), s.schemaId(), s.baseManifestList(), s.baseManifestListSize(),
                s.deltaManifestList(), s.deltaManifestListSize(), s.changelogManifestList(),
                s.changelogManifestListSize(), s.indexManifest(), s.commitUser(), s.writerVersion(),
                s.commitIdentifier(), s.commitKind(), s.timeMillis(),
                s.totalRecordCount(), s.deltaRecordCount(), s.changelogRecordCount(), s.watermark(), s.statistics(),
                properties, s.nextRowId(), s.operation());
    }

    /** These properties travel inside the SDK snapshot without adding a second pointer. */
    public static Map<String, String> properties(Head planned, Membership members) {
        return properties(planned, members, false);
    }

    static Map<String, String> properties(Head planned, Membership members, boolean compactHistory) {
        if (compactHistory) {
            return Map.of(PARENT, planned.commitment(), MEMBERS, members.objects.digest(planned.scope()),
                    COMPACT_HISTORY, COMPACT_HISTORY_V1);
        }
        return Map.of(PARENT, planned.commitment(), MEMBERS, members.objects.digest(planned.scope()));
    }

    /**
     * Run under the lock/CAS on the AUTHORITY'S pointer and write claim; validate the original
     * journal fingerprint and independently derived closure, not just request-provided markers.
     * The owner must atomically retain the exact request, membership and next pointer, and check
     * current deployment, schema, permission and non-aborted execution before publication.
     */
    static void requireApplicable(Head current, Claim authoritativeClaim, Membership actualMembers,
            CommitTableRequest request) {
        requireApplicable(current, authoritativeClaim, actualMembers, request, PaimonAcceptedRequestKind.APPEND);
    }

    private static void requireApplicable(Head current, Claim authoritativeClaim, Membership actualMembers,
            CommitTableRequest request, PaimonAcceptedRequestKind kind) {
        Snapshot snapshot = Objects.requireNonNull(request.getSnapshot());
        var expected = properties(current, actualMembers, kind == PaimonAcceptedRequestKind.COMPACT);
        if (!current.tableId().toString().equals(request.getTableId())
                || !authoritativeClaim.journalFingerprint().equals(snapshot.commitUser()) || snapshot.version() != 3
                || !authoritativeClaim.requestSha256().equals(requestDigest(request))
                || snapshot.id() != Math.addExact(current.snapshotId(), 1)
                || !roots(current, snapshot).equals(actualMembers.immediate) || snapshot.properties() == null
                || !snapshot.properties().entrySet().containsAll(expected.entrySet())) {
            throw new IllegalStateException("Stale or unverified catalog snapshot publication");
        }
        String created = requireAcceptedSdkIdentity(snapshot, kind);
        requireParentUuid(current, request.getBaseSnapshotUuid());
        if (created.equals(request.getBaseSnapshotUuid())) {
            throw new IllegalArgumentException("Paimon SDK snapshot UUID must differ from its original parent");
        }
    }

    // These are the direct links in the pinned SDK's Snapshot v3. Descendants still
    // require a trusted format traversal; accepting a caller's list of keys is not a traversal.
    private static Map<String, Long> roots(Head head, Snapshot snapshot) {
        if (snapshot.version() != 3 || snapshot.schemaId() < 0) {
            throw new IllegalArgumentException("Unsupported Paimon snapshot metadata version");
        }
        var result = new HashMap<String, Long>();
        String schema = new org.apache.paimon.schema.FileSystemSchemaManager(null,
                new org.apache.paimon.fs.Path(head.tableRoot()), head.branch()).toSchemaPath(snapshot.schemaId())
                .toString();
        result.put(schema, -1L);
        String manifests = head.tableRoot() + "/" + org.apache.paimon.utils.FileStorePathFactory.MANIFEST_PATH + "/";
        root(result, manifests, snapshot.baseManifestList(), snapshot.baseManifestListSize());
        root(result, manifests, snapshot.deltaManifestList(), snapshot.deltaManifestListSize());
        if (snapshot.changelogManifestList() != null) {
            root(result, manifests, snapshot.changelogManifestList(), snapshot.changelogManifestListSize());
        } else if (snapshot.changelogManifestListSize() != null) {
            throw new IllegalArgumentException("Missing changelog manifest-list root");
        }
        if (snapshot.indexManifest() != null) root(result, manifests, snapshot.indexManifest(), null);
        if (snapshot.statistics() != null) {
            root(result, head.tableRoot() + "/" + org.apache.paimon.utils.FileStorePathFactory.STATISTICS_PATH + "/",
                    snapshot.statistics(), null);
        }
        return result;
    }

    private static void root(Map<String, Long> roots, String directory, String name, Long size) {
        checkedBytes(name);
        if (name.contains("/") || (size != null && size < 0)
                || roots.putIfAbsent(directory + name, size == null ? Long.valueOf(-1L) : size) != null) {
            throw new IllegalArgumentException("Ambiguous or invalid Paimon snapshot root");
        }
    }

    private static byte[] checkedBytes(String text) {
        if (text == null || text.isBlank() || text.length() > MAX_TEXT || text.indexOf('\0') >= 0
                || !StandardCharsets.UTF_8.newEncoder().canEncode(text)) {
            throw new IllegalArgumentException("Invalid catalog identity component");
        }
        return text.getBytes(StandardCharsets.UTF_8);
    }

    private static void field(MessageDigest hash, byte[] bytes) {
        hash.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        hash.update(bytes);
    }
}
