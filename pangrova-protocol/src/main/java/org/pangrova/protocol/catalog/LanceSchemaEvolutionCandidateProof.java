package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSchemaEvolutionIntent;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.metadata.table.RetainedLogicalRowIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Structural gate for Native schema evolution. It consumes independently selected
 * manifest observations and previously admitted exact provider receipts. It is not a physical manifest
 * decoder, write authorization, preparation drain receipt, or publication/retention authority.
 */
public final class LanceSchemaEvolutionCandidateProof {
    private static final int MAX_FIELDS = 4096;
    private static final int MAX_NAME_BYTES = 1024;
    private static final long MAX_MANIFEST_BYTES = 256L * 1024 * 1024;
    private static final long MAX_TRANSACTION_BYTES = 64L * 1024 * 1024;

    private final SourceSchemaEvolutionIntent intent;
    private final String candidateFingerprint;
    private final AcceptedSourceClosure acceptedBase;
    private final ExactReceipt targetManifest;
    private final ExactReceipt targetTransaction;
    private final Optional<ExactReceipt> rewrittenData;
    private final String dataMembershipSha256;
    private final long dataObjects;

    private LanceSchemaEvolutionCandidateProof(SourceSchemaEvolutionIntent intent, String candidateFingerprint,
            AcceptedSourceClosure acceptedBase, ExactReceipt targetManifest, ExactReceipt targetTransaction,
            CatalogObjectMembership membership, Optional<ExactReceipt> rewrittenData,
            CatalogObjectMembership.Scope scope) {
        this.intent = intent;
        this.candidateFingerprint = candidateFingerprint;
        this.acceptedBase = acceptedBase;
        this.targetManifest = targetManifest;
        this.targetTransaction = targetTransaction;
        this.rewrittenData = rewrittenData;
        this.dataMembershipSha256 = membership.digest(scope);
        this.dataObjects = membership.objectCount(scope);
    }

    public SourceSchemaEvolutionIntent intent() { return intent; }
    public String candidateFingerprint() { return candidateFingerprint; }
    public AcceptedSourceClosure acceptedBase() { return acceptedBase; }
    public ExactReceipt targetManifest() { return targetManifest; }
    public ExactReceipt targetTransaction() { return targetTransaction; }
    public String dataMembershipSha256() { return dataMembershipSha256; }
    public long dataObjects() { return dataObjects; }
    public Optional<ExactReceipt> rewrittenData() { return rewrittenData; }

    /**
     * Native must use the same qualified semantic field codec in both observations.
     * The digest excludes only the field name, and includes its exact logical/physical type,
     * nullability and semantic metadata. ID, ancestry and order are compared separately here.
     */
    public record FieldEvidence(int id, int parentId, String name, String semanticSha256) {
        public FieldEvidence {
            if (id < 0 || parentId < -1 || parentId == id || name == null || name.isBlank()
                    || !StandardCharsets.UTF_8.newEncoder().canEncode(name)
                    || name.getBytes(StandardCharsets.UTF_8).length > MAX_NAME_BYTES
                    || !Sha256Digests.isSha256Hex(semanticSha256)) {
                throw new IllegalArgumentException("Incomplete exact source field evidence");
            }
        }
    }

    /** Exact observation from the format producer, not a caller-constructed accepted snapshot. */
    public record ManifestEvidence(long version, long rows, String schemaSha256, ExactReceipt manifest,
            String fieldCodecSha256, List<FieldEvidence> fields) {
        public ManifestEvidence {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(fields);
            if (version <= 0 || rows < 0 || !Sha256Digests.isSha256Hex(schemaSha256)
                    || !Sha256Digests.isSha256Hex(fieldCodecSha256) || fields.isEmpty() || fields.size() > MAX_FIELDS) {
                throw new IllegalArgumentException("Invalid bounded source manifest evidence");
            }
            fields = List.copyOf(fields);
        }
    }

    /** Independent format closure and trusted durable receipts; no whole data object is buffered. */
    public record Closure(Iterator<Required> selected, Iterator<ExactReceipt> receipts) {
        public Closure {
            Objects.requireNonNull(selected);
            Objects.requireNonNull(receipts);
        }
    }

    public record BaseObservation(ManifestEvidence manifest, AcceptedSourceClosure receipts, Closure data) {
        public BaseObservation {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(receipts);
            Objects.requireNonNull(data);
        }
    }

    public record CandidateObservation(ManifestEvidence manifest, ExactReceipt transaction,
            SourceSchemaEvolutionIntent.Change observedChange, Closure data) {
        public CandidateObservation {
            Objects.requireNonNull(manifest);
            Objects.requireNonNull(transaction);
            Objects.requireNonNull(observedChange);
            Objects.requireNonNull(data);
        }
    }

    /**
     * Requires the existing authority's exact scoped base and original reserved candidate address.
     * An unscoped legacy base cannot be upgraded by re-observing a current provider key.
     */
    public static CatalogObjectMembership.Scope requireExactScope(SourceSchemaEvolutionIntent intent,
            SourcePublicationReservation reservation) {
        var base = intent.base().reference();
        if (base.exactRevisionScopeSha256().isEmpty()
                || !Sha256Digests.equalSha256(base.exactRevisionScopeSha256(),
                    reservation.exactRevisionScopeSha256())) {
            throw new IllegalStateException("Published schema proof requires its original exact storage scope");
        }
        var reserved = reservation.baseSnapshot().orElseThrow();
        if (!intent.executionId().equals(reservation.executionId())
                || !sameBase(intent.base().table(), reservation.base())
                || !sameReference(base, reserved)
                || reservation.fingerprint().equals(base.membershipId())) {
            throw new IllegalArgumentException("Schema candidate differs from its original accepted reservation");
        }
        return new CatalogObjectMembership.Scope(base.exactRevisionScopeSha256(), base.datasetUri());
    }

    /** Validate a private candidate against independently admitted receipts without advancing the catalog. */
    public static LanceSchemaEvolutionCandidateProof verify(SourceSchemaEvolutionIntent intent,
            SourcePublicationReservation reservation, BaseObservation accepted, CandidateObservation candidate) {
        var scope = requireExactScope(intent, reservation);
        var base = accepted.manifest();
        var target = candidate.manifest();
        requireAcceptedManifest(intent, base, scope);
        requireCandidateManifest(intent, reservation, target, scope);
        requireOriginalBaseReceipts(intent, accepted);
        if (!intent.change().equals(candidate.observedChange())
                || !Sha256Digests.equalSha256(base.fieldCodecSha256(), target.fieldCodecSha256())) {
            throw new IllegalArgumentException("Native candidate transaction or semantic field codec differs");
        }
        requireTransaction(candidate.transaction(), scope);
        if (intent.change() instanceof SourceSchemaEvolutionIntent.RenameColumn rename) {
            requireRenameLineage(rename, base.fields(), target.fields());
        } else if (intent.change() instanceof SourceSchemaEvolutionIntent.DropColumn drop) {
            requireDropLineage(drop, base.fields(), target.fields());
        } else if (intent.change() instanceof SourceSchemaEvolutionIntent.AddNullableColumn addition) {
            requireNullableAdditionLineage(addition, base.fields(), target.fields());
        } else if (intent.change() instanceof SourceSchemaEvolutionIntent.ChangeColumnType rewrite) {
            requireRewriteLineage(rewrite, base.fields(), target.fields());
        } else {
            throw new IllegalArgumentException("Unsupported schema change");
        }
        var original = sealDataClosure(scope, accepted.data());
        requireOriginalData(scope, base.rows(), accepted.receipts(), original);
        var data = candidate.data();
        Optional<ExactReceipt> rewrite = Optional.empty();
        if (intent.change() instanceof SourceSchemaEvolutionIntent.ChangeColumnType) {
            if (base.rows() < 1 || base.rows() > NativeDatasetMutationCodec.MAX_PHYSICAL_ROWS
                    || original.objectCount(scope) != 1 || !data.receipts().hasNext()) {
                throw new IllegalArgumentException("Rewrite requires a single bounded original DATA object");
            }
            var receipt = data.receipts().next();
            if (data.receipts().hasNext() || receipt.revision().sizeBytes() <= 0
                    || receipt.revision().sizeBytes() > NativeDatasetMutationCodec.MAX_REWRITE_BYTES
                    || !receipt.uri().startsWith(scope.tableRoot() + "/data/")) {
                throw new IllegalArgumentException("Rewrite requires one bounded replacement DATA object");
            }
            rewrite = Optional.of(receipt);
            data = new Closure(data.selected(), List.of(receipt).iterator());
        }
        var replacement = sealDataClosure(scope, data);
        boolean same = original.objectCount(scope) == replacement.objectCount(scope)
                && Sha256Digests.equalSha256(original.digest(scope), replacement.digest(scope));
        if (rewrite.isPresent() == same) {
            throw new IllegalArgumentException("Schema operation differs from the exact data dependency closure");
        }
        return new LanceSchemaEvolutionCandidateProof(intent, reservation.fingerprint(), accepted.receipts(),
                target.manifest(), candidate.transaction(), replacement, rewrite, scope);
    }

    private static void requireOriginalBaseReceipts(SourceSchemaEvolutionIntent intent, BaseObservation accepted) {
        var receipts = accepted.receipts();
        if (!receipts.publication().equals(SourceRetentionIdentity.from(intent.base().reference()))
                || !receipts.manifest().equals(accepted.manifest().manifest())) {
            throw new IllegalArgumentException("Source observation differs from original durable accepted receipts");
        }
    }

    private static void requireOriginalData(CatalogObjectMembership.Scope scope, long rows,
            AcceptedSourceClosure accepted, CatalogObjectMembership original) {
        if ((rows > 0 && original.objectCount(scope) == 0)
                || original.objectCount(scope) != accepted.dataObjects()
                || !Sha256Digests.equalSha256(original.digest(scope), accepted.dataMembershipSha256())) {
            throw new IllegalArgumentException(
                    "Native base data closure differs from original durable accepted receipts");
        }
    }

    private static boolean sameBase(SourceTableState left, SourceTableState right) {
        return left.key().equals(right.key()) && left.tableId().equals(right.tableId())
                && left.datasetUri().equals(right.datasetUri()) && left.generation() == right.generation()
                && left.revision() == right.revision() && left.version() == right.version()
                && left.rows() == right.rows() && Arrays.equals(left.schemaSha256(), right.schemaSha256())
                && Arrays.equals(left.payload(), right.payload());
    }

    private static boolean sameReference(AcceptedSourceSnapshot left, AcceptedSourceSnapshot right) {
        return SourceRetentionIdentity.from(left).equals(SourceRetentionIdentity.from(right))
                && left.deployment().equals(right.deployment()) && left.tenant().equals(right.tenant())
                && left.tableId().equals(right.tableId()) && left.datasetUri().equals(right.datasetUri())
                && left.generation() == right.generation() && left.manifestSize() == right.manifestSize()
                && left.manifestRelativePath().equals(right.manifestRelativePath())
                && left.namingScheme().equals(right.namingScheme())
                && left.acceptedOriginRevision() == right.acceptedOriginRevision()
                && left.exactRevisionScopeSha256().equals(right.exactRevisionScopeSha256());
    }

    private static void requireAcceptedManifest(SourceSchemaEvolutionIntent intent, ManifestEvidence base,
            CatalogObjectMembership.Scope scope) {
        var reference = intent.base().reference();
        var receipt = base.manifest().toMembershipReceipt(scope);
        if (base.version() != reference.version() || base.rows() != intent.base().table().rows()
                || !Sha256Digests.equalSha256(base.schemaSha256(), hex(reference.schemaSha256()))
                || !receipt.uri().equals(scope.tableRoot() + "/" + reference.manifestRelativePath())
                || receipt.bytes() != reference.manifestSize()
                || !Sha256Digests.equalSha256(receipt.sha256(), hex(reference.manifestSha256()))) {
            throw new IllegalArgumentException("Native observation differs from the accepted base manifest");
        }
    }

    private static void requireCandidateManifest(SourceSchemaEvolutionIntent intent,
            SourcePublicationReservation reservation, ManifestEvidence target, CatalogObjectMembership.Scope scope) {
        var receipt = target.manifest().toMembershipReceipt(scope);
        if (target.version() != intent.target().version() || target.rows() != intent.target().rows()
                || !Sha256Digests.equalSha256(target.schemaSha256(), hex(intent.target().schemaSha256()))
                || !receipt.uri().equals(scope.tableRoot() + "/" + reservation.manifestRelativePath())
                || receipt.bytes() <= 0 || receipt.bytes() > MAX_MANIFEST_BYTES) {
            throw new IllegalArgumentException("Native candidate manifest differs from exact requested target");
        }
    }

    private static void requireTransaction(ExactReceipt transaction, CatalogObjectMembership.Scope scope) {
        var receipt = transaction.toMembershipReceipt(scope);
        if (!receipt.uri().startsWith(scope.tableRoot() + "/_transactions/")
                || receipt.bytes() <= 0 || receipt.bytes() > MAX_TRANSACTION_BYTES) {
            throw new IllegalArgumentException("Schema candidate requires its exact SDK transaction object");
        }
    }

    /** Check the new field identity and preserve every unrelated field in its original position. */
    public static void requireRewriteLineage(SourceSchemaEvolutionIntent.ChangeColumnType change,
            List<FieldEvidence> base, List<FieldEvidence> candidate) {
        requireFieldTree(base);
        requireFieldTree(candidate);
        if (base.size() != candidate.size()
                || base.stream().anyMatch(field -> field.id() >= change.allocatedFieldId())) {
            throw new IllegalArgumentException("Replacement requires a fresh field ID and the same tree size");
        }
        boolean found = false;
        for (int i = 0; i < base.size(); i++) {
            var before = base.get(i);
            var after = candidate.get(i);
            if (before.id() == change.fieldId()) {
                if (before.parentId() != -1 || after.parentId() != -1 || after.id() != change.allocatedFieldId()
                        || !before.name().equals(change.sourceName()) || !after.name().equals(change.sourceName())
                        || before.semanticSha256().equals(after.semanticSha256())) {
                    throw new IllegalArgumentException("Type change lost the original field position or allocation");
                }
                found = true;
            } else if (!before.equals(after)) {
                throw new IllegalArgumentException("Type change altered an unrelated field");
            }
        }
        if (!found) throw new IllegalArgumentException("Original field is absent");
    }

    /** A complete ordered rename changes exactly one top-level name and nothing else in the field tree. */
    public static void requireRenameLineage(SourceSchemaEvolutionIntent.RenameColumn rename,
            List<FieldEvidence> base, List<FieldEvidence> candidate) {
        requireFieldTree(base);
        requireFieldTree(candidate);
        if (base.size() != candidate.size()) {
            throw new IllegalArgumentException("Metadata-only rename changed the field tree size");
        }
        boolean renamed = false;
        for (int i = 0; i < base.size(); i++) {
            var before = base.get(i);
            var after = candidate.get(i);
            if (before.id() == rename.fieldId()) {
                if (before.parentId() != -1 || after.parentId() != -1 || after.id() != before.id()
                        || !before.name().equals(rename.sourceName()) || !after.name().equals(rename.targetName())
                        || !Sha256Digests.equalSha256(before.semanticSha256(), after.semanticSha256())) {
                    throw new IllegalArgumentException(
                            "Native rename changed the retained field identity or semantics");
                }
                renamed = true;
            } else if (!before.equals(after)) {
                throw new IllegalArgumentException("Native rename changed another retained field");
            }
        }
        if (!renamed) {
            throw new IllegalArgumentException("Native rename does not identify the requested retained field");
        }
    }

    /** Exactly one user root and its descendants disappear; all other retained evidence stays ordered. */
    public static void requireDropLineage(SourceSchemaEvolutionIntent.DropColumn drop,
            List<FieldEvidence> base, List<FieldEvidence> candidate) {
        requireFieldTree(base);
        requireFieldTree(candidate);
        var removed = new HashSet<Integer>();
        var retained = new ArrayList<FieldEvidence>();
        for (var field : base) {
            if (field.id() == drop.fieldId()) {
                if (field.parentId() != -1 || !field.name().equals(drop.sourceName())) {
                    throw new IllegalArgumentException("Native DROP does not identify the requested user root");
                }
                removed.add(field.id());
            } else if (removed.contains(field.parentId())) {
                removed.add(field.id());
            } else {
                retained.add(field);
            }
        }
        if (removed.isEmpty() || retained.stream().noneMatch(field -> field.parentId() == -1
                && !RetainedLogicalRowIdentity.FIELD_NAME.equalsIgnoreCase(field.name()))) {
            throw new IllegalArgumentException("Native DROP requires an existing non-final user field");
        }
        if (!retained.equals(candidate)) {
            throw new IllegalArgumentException(
                    "Native DROP changed the ordered retained field identities or semantics");
        }
    }

    /** The SDK must retain every original field in order and append precisely the allocated root. */
    static void requireNullableAdditionLineage(SourceSchemaEvolutionIntent.AddNullableColumn addition,
            List<FieldEvidence> base, List<FieldEvidence> candidate) {
        requireFieldTree(base);
        requireFieldTree(candidate);
        if (candidate.size() != base.size() + 1 || !base.equals(candidate.subList(0, base.size()))) {
            throw new IllegalArgumentException("Nullable addition changed the ordered retained field tree");
        }
        var added = candidate.get(base.size());
        if (added.parentId() != -1 || added.id() != addition.fieldId() || !added.name().equals(addition.targetName())) {
            throw new IllegalArgumentException("Nullable addition differs from its allocated root");
        }
    }

    private record Sibling(int parentId, String name) { }

    static void requireFieldTree(List<FieldEvidence> fields) {
        if (fields.isEmpty() || fields.size() > MAX_FIELDS) {
            throw new IllegalArgumentException("Unqualified field tree bounds");
        }
        var ids = new HashSet<Integer>();
        var siblings = new HashSet<Sibling>();
        for (var field : fields) {
            if ((field.parentId() != -1 && !ids.contains(field.parentId()))
                    || !ids.add(field.id()) || !siblings.add(new Sibling(field.parentId(), field.name()))) {
                throw new IllegalArgumentException("Native field tree has ambiguous identity or ancestry");
            }
        }
    }

    private static CatalogObjectMembership sealDataClosure(CatalogObjectMembership.Scope scope, Closure closure) {
        // The current and candidate control objects are proved separately. A data dependency can include
        // data files, hidden row-lineage/deletion carriers or managed Blob sidecars, not mutable version discovery.
        var selected = new Iterator<Required>() {
            private long count;
            @Override public boolean hasNext() { return closure.selected().hasNext(); }
            @Override public Required next() {
                var required = closure.selected().next();
                String root = scope.tableRoot() + "/";
                if (++count > SourceExactClosureAck.MAX_DATA_OBJECTS
                        || required.uri().startsWith(root + "_pangrova/prepared/")
                        || required.uri().startsWith(root + "_transactions/")
                        || required.uri().startsWith(root + "_versions/")) {
                    throw new IllegalArgumentException(
                            "Schema data closure contains unqualified control objects or size");
                }
                return required;
            }
        };
        return CatalogObjectMembership.verifyExact(scope, selected, closure.receipts());
    }

    private static String hex(byte[] bytes) { return HexFormat.of().formatHex(bytes); }
}
