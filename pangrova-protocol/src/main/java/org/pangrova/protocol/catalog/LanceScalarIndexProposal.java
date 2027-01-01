package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * Pure immutable proposal for a bounded private official BTree build.
 * It describes the original accepted source; it grants neither I/O, publication nor index qualification.
 */
@Internal
public record LanceScalarIndexProposal(String executionId, String principal, SourceSnapshot source,
        SourceTableState target, AcceptedSourceClosure closure, List<CatalogObjectMembership.ExactReceipt> sourceData,
        int fieldId, String fieldName, String indexName, SourceScalarIndexKind kind, Budget budget, int segmentCount,
        List<LanceSdkScalarIndexRoster.Fragment> sdkFragments,
        Optional<LanceSdkScalarIndexRoster.Fragment> sdkResidual) {
    public static final int MAX_MEMBERS = SourceExactClosureAuthority.MAX_SELECTED_MEMBERS;
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    public static final long MAX_INDEX_BYTES = 64L * 1024 * 1024;
    private static final long UUID_VERSION_MASK = 0xffffffffffff0fffL;
    private static final long UUID_VERSION = 0x4000L;
    private static final long UUID_VARIANT_MASK = 0x3fffffffffffffffL;
    private static final long UUID_VARIANT = 0x8000000000000000L;

    /**
     * The first cohort uses the actual original source-read grant and bounds its new physical outputs.
     * The host must separately admit these amounts against its real original task and resource ownership.
     */
    public record Budget(long sourceReadBytes, long indexBytes, int indexMembers, long metadataBytes) {
        public Budget {
            if (sourceReadBytes <= 0 || indexBytes <= 0 || indexBytes > MAX_INDEX_BYTES
                    || indexMembers <= 0 || indexMembers > MAX_MEMBERS
                    || metadataBytes <= 0 || metadataBytes > MAX_METADATA_BYTES) {
                throw new IllegalArgumentException("Invalid original scalar index resource budget");
            }
        }
    }

    public LanceScalarIndexProposal(String executionId, String principal, SourceSnapshot source,
            SourceTableState target, AcceptedSourceClosure closure,
            List<CatalogObjectMembership.ExactReceipt> sourceData,
            int fieldId, String fieldName, String indexName, SourceScalarIndexKind kind, Budget budget) {
        this(executionId, principal, source, target, closure, sourceData,
                fieldId, fieldName, indexName, kind, budget, 1);
    }

    public LanceScalarIndexProposal(String executionId, String principal, SourceSnapshot source,
            SourceTableState target, AcceptedSourceClosure closure,
            List<CatalogObjectMembership.ExactReceipt> sourceData,
            int fieldId, String fieldName, String indexName, SourceScalarIndexKind kind, Budget budget,
            int segmentCount) {
        this(executionId, principal, source, target, closure, sourceData, fieldId, fieldName, indexName,
                kind, budget, segmentCount, List.of());
    }

    public LanceScalarIndexProposal(String executionId, String principal, SourceSnapshot source,
            SourceTableState target, AcceptedSourceClosure closure,
            List<CatalogObjectMembership.ExactReceipt> sourceData,
            int fieldId, String fieldName, String indexName, SourceScalarIndexKind kind, Budget budget,
            int segmentCount, List<LanceSdkScalarIndexRoster.Fragment> sdkFragments) {
        this(executionId, principal, source, target, closure, sourceData, fieldId, fieldName, indexName,
                kind, budget, segmentCount, sdkFragments, Optional.empty());
    }

    public LanceScalarIndexProposal {
        requireText(executionId);
        requireText(principal);
        requireText(fieldName);
        requireText(indexName);
        Objects.requireNonNull(source);
        Objects.requireNonNull(target);
        Objects.requireNonNull(closure);
        Objects.requireNonNull(kind);
        Objects.requireNonNull(budget);
        if (segmentCount < 1 || segmentCount > 2 || segmentCount > budget.indexMembers()
                || (segmentCount == 2 && kind != SourceScalarIndexKind.BTREE)) {
            throw new IllegalArgumentException("Unsupported exact scalar index segment count");
        }
        if (fieldId < 0 || "_pangrova_logical_row_id".equalsIgnoreCase(fieldName)) {
            throw new IllegalArgumentException("Original scalar index requires one user field identity");
        }
        sdkFragments = List.copyOf(sdkFragments).stream()
                .sorted(Comparator.comparingLong(LanceSdkScalarIndexRoster.Fragment::id)).toList();
        Objects.requireNonNull(sdkResidual);
        if (StorageObjectScope.requireRemoteProvider(source.table().datasetUri()) == StorageType.OSS
                && (kind != SourceScalarIndexKind.BTREE || segmentCount != 1 || !sdkFragments.isEmpty()
                        || sdkResidual.isPresent())) {
            throw new IllegalArgumentException("OSS requires an original single-segment reserved B-tree");
        }
        if (sdkResidual.isPresent() && sdkFragments.size() != 2) {
            throw new IllegalArgumentException("Residual SDK BTree profile requires exactly two covered fragments");
        }
        if (!sdkFragments.isEmpty()) {
            if (segmentCount != 1 || kind != SourceScalarIndexKind.BTREE
                    || sdkFragments.size() > budget.indexMembers()) {
                throw new IllegalArgumentException("SDK BTree physical roster cannot reuse the deterministic profile");
            }
            LanceSdkScalarIndexRosterWire.encodeScope(sdkFragments);
            long rows = 0;
            for (var fragment : sdkFragments) rows = Math.addExact(rows, fragment.rows());
            if (sdkResidual.isPresent()) {
                var uncovered = sdkResidual.orElseThrow();
                if (sdkFragments.stream().anyMatch(fragment -> fragment.id() == uncovered.id())) {
                    throw new IllegalArgumentException("SDK BTree residual repeats a covered fragment");
                }
                rows = Math.addExact(rows, uncovered.rows());
            }
            if (rows != source.table().rows()) {
                throw new IllegalArgumentException("SDK BTree profile is not the complete original row population");
            }
        }
        requireOriginalSource(source, closure);
        requireTarget(source.table(), target);
        sourceData = List.copyOf(sourceData).stream()
                .sorted(Comparator.comparing(CatalogObjectMembership.ExactReceipt::uri)).toList();
        requireCompleteData(source, closure, sourceData, budget);
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > 1024) {
            throw new IllegalArgumentException("Original scalar index requires bounded explicit identity");
        }
    }

    private static void requireOriginalSource(SourceSnapshot source, AcceptedSourceClosure closure) {
        var table = source.table();
        var accepted = source.reference();
        if (table.rows() <= 0 || table.version() != accepted.version() || table.generation() != accepted.generation()
                || !table.tableId().equals(accepted.tableId()) || !table.key().tenant().equals(accepted.tenant())
                || !table.datasetUri().equals(accepted.datasetUri())
                || StorageObjectScope.remoteProvider(table.datasetUri()).isEmpty()
                || accepted.exactRevisionScopeSha256().isEmpty()
                || !MessageDigest.isEqual(table.schemaSha256(), accepted.schemaSha256())
                || !closure.publication().equals(SourceRetentionIdentity.from(accepted))) {
            throw new IllegalArgumentException(
                    "Scalar index proposal requires its original accepted exact object source");
        }
        var manifest = closure.manifest();
        if (!manifest.uri().equals(table.datasetUri() + "/" + accepted.manifestRelativePath())
                || manifest.revision().sizeBytes() != accepted.manifestSize()
                || !Sha256Digests.equalSha256(manifest.sha256(), HexFormat.of().formatHex(accepted.manifestSha256()))) {
            throw new IllegalArgumentException("Scalar index proposal differs from the original accepted manifest");
        }
        manifest.toMembershipReceipt(scope(source));
    }

    private static CatalogObjectMembership.Scope scope(SourceSnapshot source) {
        return new CatalogObjectMembership.Scope(source.reference().exactRevisionScopeSha256(),
                source.table().datasetUri());
    }

    private static void requireTarget(SourceTableState base, SourceTableState target) {
        if (!base.key().equals(target.key()) || !base.tableId().equals(target.tableId())
                || !base.datasetUri().equals(target.datasetUri()) || base.generation() != target.generation()
                || target.version() != Math.addExact(base.version(), 1)
                || target.revision() != Math.addExact(base.revision(), 1) || base.rows() != target.rows()
                || !MessageDigest.isEqual(base.schemaSha256(), target.schemaSha256())
                || MessageDigest.isEqual(base.payload(), target.payload())) {
            throw new IllegalArgumentException("Scalar index may change only the original source version");
        }
    }

    private static void requireCompleteData(SourceSnapshot source, AcceptedSourceClosure closure,
            List<CatalogObjectMembership.ExactReceipt> data, Budget budget) {
        if (data.isEmpty() || data.size() > MAX_MEMBERS || data.size() != closure.dataObjects()) {
            throw new IllegalArgumentException("Scalar index requires a bounded complete original data cohort");
        }
        long readBytes = closure.manifest().revision().sizeBytes();
        for (var object : data) {
            if (!object.uri().startsWith(source.table().datasetUri() + "/data/")
                    || object.revision().sizeBytes() <= 0) {
                throw new IllegalArgumentException("The first scalar index cohort contains only original DATA objects");
            }
            readBytes = Math.addExact(readBytes, object.revision().sizeBytes());
        }
        if (readBytes > budget.sourceReadBytes()) {
            throw new IllegalArgumentException("Original scalar index source exceeds its actual read budget");
        }
        var scope = scope(source);
        var required = data.stream().map(receipt -> new CatalogObjectMembership.Required(
                receipt.uri(), receipt.revision().sizeBytes())).iterator();
        var actual = CatalogObjectMembership.verifyExact(scope, required, data.iterator());
        if (!Sha256Digests.equalSha256(actual.digest(scope), closure.dataMembershipSha256())) {
            throw new IllegalArgumentException("Scalar index source differs from its original complete exact seal");
        }
    }

    /** The original reservation identity is derived from the exact source, field, kind and immutable grants. */
    public String fingerprint() {
        var base = source.table();
        var reference = source.reference();
        var digest = Sha256Digests.sha256();
        // Keep previously persisted requests byte-identifiable. A two-segment
        // proposal must never share the single-segment reservation identity.
        String domain = sdkResidual.isPresent() ? "pangrova-lance-scalar-index-sdk-exact-residual-v1"
                : !sdkFragments.isEmpty() ? "pangrova-lance-scalar-index-sdk-physical-roster-v1"
                : segmentCount == 1 ? "pangrova-lance-scalar-index-proposal-v1"
                : "pangrova-lance-scalar-index-proposal-exact-two-v1";
        for (String value : new String[] {domain, executionId, principal,
                reference.deployment().catalog(), reference.deployment().incarnation(),
                Long.toString(reference.deployment().revision()), reference.tenant(), base.key().table().schema(),
                base.key().table().table(), base.tableId(), base.datasetUri(), Long.toString(base.generation()),
                Long.toString(base.revision()), Long.toString(base.version()), Long.toString(base.rows()),
                reference.membershipId(), Long.toString(reference.acceptedOriginRevision()), reference.namingScheme(),
                Long.toString(reference.manifestSize()), reference.exactRevisionScopeSha256(),
                closure.manifest().revision().versionId(), closure.manifest().sha256(),
                closure.dataMembershipSha256(), Long.toString(closure.dataObjects()),
                Sha256Digests.sha256Hex(base.payload()), Sha256Digests.sha256Hex(target.payload()),
                HexFormat.of().formatHex(base.schemaSha256()), Integer.toString(fieldId), fieldName, indexName,
                kind.name(), Long.toString(budget.sourceReadBytes()), Long.toString(budget.indexBytes()),
                Integer.toString(budget.indexMembers()), Long.toString(budget.metadataBytes())}) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
        if (!sdkFragments.isEmpty()) {
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(sdkFragments.size()));
            for (var fragment : sdkFragments) {
                Sha256Digests.updateUtf8Frame(digest, Long.toString(fragment.id()));
                Sha256Digests.updateUtf8Frame(digest, Long.toString(fragment.rows()));
            }
        }
        sdkResidual.ifPresent(fragment -> {
            Sha256Digests.updateUtf8Frame(digest, Long.toString(fragment.id()));
            Sha256Digests.updateUtf8Frame(digest, Long.toString(fragment.rows()));
        });
        return HexFormat.of().formatHex(digest.digest());
    }

    public long indexedRows() {
        return source.table().rows() - sdkResidual.map(LanceSdkScalarIndexRoster.Fragment::rows).orElse(0L);
    }

    /** Bind the exact source manifest fragment scope before reserving any Worker or publishing anything. */
    public LanceScalarIndexProposal withSdkFragments(List<LanceSdkScalarIndexRoster.Fragment> fragments) {
        return withSdkFragments(fragments, Optional.empty());
    }

    /** Bind an explicitly signed partial-coverage layout without changing the source receipt scope. */
    public LanceScalarIndexProposal withSdkFragments(List<LanceSdkScalarIndexRoster.Fragment> fragments,
            Optional<LanceSdkScalarIndexRoster.Fragment> residual) {
        if (segmentCount != 1 || !sdkFragments.isEmpty() || fragments.isEmpty()) {
            throw new IllegalArgumentException("SDK BTree layout requires a previously unassigned original proposal");
        }
        return new LanceScalarIndexProposal(executionId, principal, source, target, closure, sourceData,
                fieldId, fieldName, indexName, kind, budget, 1, fragments, residual);
    }

    /** Select a qualified profile without changing any of the original source or budget facts. */
    public LanceScalarIndexProposal withSegmentCount(int segments) {
        if (!sdkFragments.isEmpty() && segments != segmentCount) {
            throw new IllegalArgumentException("SDK BTree proposal cannot fall back to a different index profile");
        }
        return segments == segmentCount ? this : new LanceScalarIndexProposal(executionId, principal, source, target,
                closure, sourceData, fieldId, fieldName, indexName, kind, budget, segments);
    }

    /**
     * Restore the profile of a previously issued operation without deriving it
     * from the current release configuration. All other proposal facts stay fixed.
     */
    public LanceScalarIndexProposal forRecordedFingerprint(String recorded) {
        if (Sha256Digests.equalSha256(fingerprint(), recorded)) {
            return this;
        }
        if (sdkFragments.isEmpty()
                && (segmentCount == 2 || (kind == SourceScalarIndexKind.BTREE && budget.indexMembers() >= 2))) {
            var alternate = withSegmentCount(segmentCount == 1 ? 2 : 1);
            if (Sha256Digests.equalSha256(alternate.fingerprint(), recorded)) {
                return alternate;
            }
        }
        throw new IllegalArgumentException("Stored scalar index preparation differs from the original proposal");
    }

    /** The official index and its transaction use separate deterministic IDs of the same original proposal. */
    public UUID indexId() { return originalIndexId(fingerprint()); }

    /** The SDK segment directory of an independently authenticated single-segment publication. */
    public static UUID originalIndexId(String fingerprint) {
        if (!Sha256Digests.isSha256Hex(fingerprint)) throw new IllegalArgumentException("Invalid index fingerprint");
        return uuid("pangrova-lance-scalar-index-uuid-v1", fingerprint);
    }

    /** Canonical byte order is hexadecimal UUID spelling, not Java's signed UUID comparison. */
    public List<UUID> segmentIds() {
        UUID primary = indexId();
        if (segmentCount == 1) {
            return List.of(primary);
        }
        UUID second = uuid("pangrova-lance-scalar-index-second-uuid-v1");
        if (second.equals(primary) || second.equals(transactionId())) {
            throw new IllegalStateException("Exact scalar index proposal has conflicting segment identities");
        }
        return primary.toString().compareTo(second.toString()) < 0
                ? List.of(primary, second) : List.of(second, primary);
    }

    public UUID transactionId() { return uuid("pangrova-lance-scalar-index-transaction-v1"); }

    private UUID uuid(String domain) { return uuid(domain, fingerprint()); }

    private static UUID uuid(String domain, String fingerprint) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, domain);
        Sha256Digests.updateUtf8Frame(digest, fingerprint);
        var bytes = ByteBuffer.wrap(digest.digest());
        return new UUID((bytes.getLong() & UUID_VERSION_MASK) | UUID_VERSION,
                (bytes.getLong() & UUID_VARIANT_MASK) | UUID_VARIANT);
    }

    /** Existing authoritative publication reservation shape, not a new source transaction. */
    public SourcePublicationReservation reservation() {
        String fingerprint = fingerprint();
        return new SourcePublicationReservation(source.table(), executionId, fingerprint,
                "_pangrova/prepared/" + fingerprint + ".manifest", Optional.of(source.reference()),
                source.reference().exactRevisionScopeSha256(), SourcePublicationReservation.WINNER_CHECKSUM_V3);
    }

    public String transactionRelativePath() {
        return "_transactions/" + source.table().version() + "-" + transactionId() + ".txn";
    }

    public String indexDirectory() { return "_indices/" + indexId(); }

    public List<String> segmentDirectories() {
        return segmentIds().stream().map(id -> "_indices/" + id).toList();
    }

}
