package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.v2.LanceBm25TokenizerProfile;
import org.pangrova.protocol.v2.LanceOfficialIndexRowDomain;
import org.pangrova.protocol.v2.LanceOfficialIndexSpec;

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
 * Pure immutable proposal for the initial private official IVF_FLAT L2 or row UTF-8 BM25 build.
 * It describes the original accepted source; it grants neither I/O, publication nor index qualification.
 */
@Internal
public record LanceOfficialIndexProposal(String executionId, String principal, SourceSnapshot source,
        SourceTableState target, AcceptedSourceClosure closure,
            List<CatalogObjectMembership.ExactReceipt> sourceMembers,
        int fieldId, String fieldName, String indexName, LanceOfficialIndexSpec spec, Budget budget) {
    public static final int MAX_MEMBERS = SourceExactClosureAuthority.MAX_SELECTED_MEMBERS;
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    public static final long MAX_INDEX_BYTES = 64L * 1024 * 1024;
    public static final int MAX_ROWS = 4096;
    public static final int MAX_FRAGMENTS = 64;
    public static final int MAX_DIMENSIONS = 4096;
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
                throw new IllegalArgumentException("Invalid original official index resource budget");
            }
        }
    }

    public LanceOfficialIndexProposal {
        requireText(executionId);
        requireText(principal);
        requireText(fieldName);
        requireText(indexName);
        Objects.requireNonNull(source);
        Objects.requireNonNull(target);
        Objects.requireNonNull(closure);
        Objects.requireNonNull(budget);
        requireSpec(spec);
        if (fieldId < 0 || "_pangrova_logical_row_id".equalsIgnoreCase(fieldName)) {
            throw new IllegalArgumentException("Original official index requires one user field identity");
        }
        requireOriginalSource(source, closure);
        requireTarget(source.table(), target);
        sourceMembers = List.copyOf(sourceMembers).stream()
                .sorted(Comparator.comparing(CatalogObjectMembership.ExactReceipt::uri)).toList();
        requireCompleteInput(source, closure, sourceMembers, budget);
    }

    private static void requireText(String value) {
        if (value == null || value.isBlank() || value.indexOf(0) >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > 1024) {
            throw new IllegalArgumentException("Original official index requires bounded explicit identity");
        }
    }

    private static void requireOriginalSource(SourceSnapshot source, AcceptedSourceClosure closure) {
        var table = source.table();
        var accepted = source.reference();
        if (table.rows() <= 0 || table.rows() > MAX_ROWS || table.version() != accepted.version()
                || table.generation() != accepted.generation()
                || !table.tableId().equals(accepted.tableId()) || !table.key().tenant().equals(accepted.tenant())
                || !table.datasetUri().equals(accepted.datasetUri()) || !table.datasetUri().startsWith("s3://")
                || accepted.exactRevisionScopeSha256().isEmpty()
                || !MessageDigest.isEqual(table.schemaSha256(), accepted.schemaSha256())
                || !closure.publication().equals(SourceRetentionIdentity.from(accepted))) {
            throw new IllegalArgumentException(
                    "Official index proposal requires its original accepted exact S3 source");
        }
        var manifest = closure.manifest();
        if (!manifest.uri().equals(table.datasetUri() + "/" + accepted.manifestRelativePath())
                || manifest.revision().sizeBytes() != accepted.manifestSize()
                || !Sha256Digests.equalSha256(manifest.sha256(), HexFormat.of().formatHex(accepted.manifestSha256()))) {
            throw new IllegalArgumentException("Official index proposal differs from the original accepted manifest");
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
            throw new IllegalArgumentException("Official index may change only the original source version");
        }
    }

    private static void requireCompleteInput(SourceSnapshot source, AcceptedSourceClosure closure,
            List<CatalogObjectMembership.ExactReceipt> data, Budget budget) {
        if (data.isEmpty() || data.size() > MAX_MEMBERS || data.size() != closure.dataObjects()) {
            throw new IllegalArgumentException("Official index requires a bounded complete original data cohort");
        }
        long readBytes = closure.manifest().revision().sizeBytes();
        String root = source.table().datasetUri() + "/";
        String originalSegment = null;
        boolean hasData = false;
        for (var object : data) {
            if (object.revision().sizeBytes() <= 0) {
                throw new IllegalArgumentException("Official CREATE requires positive original object extents");
            }
            if (object.uri().startsWith(root + "data/")) {
                hasData = true;
            } else {
                String prefix = root + "_indices/";
                if (!object.uri().startsWith(prefix)) {
                    throw new IllegalArgumentException("Official CREATE contains a non-DATA/INDEX source object");
                }
                String suffix = object.uri().substring(prefix.length());
                int separator = suffix.indexOf('/');
                if (separator < 0 || separator == suffix.length() - 1
                        || suffix.indexOf('/', separator + 1) >= 0) {
                    throw new IllegalArgumentException("Official CREATE requires a canonical original INDEX path");
                }
                String segment = suffix.substring(0, separator);
                var id = UUID.fromString(segment);
                if (!id.toString().equals(segment) || id.equals(new UUID(0, 0))
                        || (originalSegment != null && !originalSegment.equals(segment))) {
                    throw new IllegalArgumentException("Official CREATE admits one independently observed prior index");
                }
                originalSegment = segment;
            }
            readBytes = Math.addExact(readBytes, object.revision().sizeBytes());
        }
        if (!hasData || readBytes > budget.sourceReadBytes()) {
            throw new IllegalArgumentException("Original official index source exceeds its actual read budget");
        }
        var scope = scope(source);
        var required = data.stream().map(receipt -> new CatalogObjectMembership.Required(
                receipt.uri(), receipt.revision().sizeBytes())).iterator();
        var actual = CatalogObjectMembership.verifyExact(scope, required, data.iterator());
        if (!Sha256Digests.equalSha256(actual.digest(scope), closure.dataMembershipSha256())) {
            throw new IllegalArgumentException("Official index source differs from its original complete exact seal");
        }
    }

    /** DATA facts and original INDEX facts travel in separately interpreted exact receipt roles. */
    public List<CatalogObjectMembership.ExactReceipt> sourceData() {
        String prefix = source.table().datasetUri() + "/data/";
        return sourceMembers.stream().filter(member -> member.uri().startsWith(prefix)).toList();
    }

    public List<CatalogObjectMembership.ExactReceipt> retainedIndexMembers() {
        String prefix = source.table().datasetUri() + "/_indices/";
        return sourceMembers.stream().filter(member -> member.uri().startsWith(prefix)).toList();
    }

    /**
     * Validate only the immutable typed proposal. The SDK must independently prove the
     * actual stable row domain, top-level field type, initial index-free cohort and
     * fragment count; the number of DATA receipts is not a fragment-count substitute.
     */
    public static void requireSpec(LanceOfficialIndexSpec spec) {
        Objects.requireNonNull(spec);
        if (spec.getRowDomain() != LanceOfficialIndexRowDomain.LANCE_OFFICIAL_INDEX_ROW_DOMAIN_STABLE_ID
                || !spec.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Official index requires its stable row domain");
        }
        switch (spec.getKindCase()) {
            case VECTOR -> {
                var vector = spec.getVector();
                if (vector.getDimensions() < 1 || vector.getDimensions() > MAX_DIMENSIONS
                        || !vector.getUnknownFields().asMap().isEmpty()) {
                    throw new IllegalArgumentException("Official IVF_FLAT L2 requires a bounded fixed-width F32 field");
                }
            }
            case TEXT -> {
                var text = spec.getText();
                if (text.getTokenizerProfile()
                        != LanceBm25TokenizerProfile.LANCE_BM25_TOKENIZER_PROFILE_SIMPLE_ENGLISH_15
                        || !text.getUnknownFields().asMap().isEmpty()) {
                    throw new IllegalArgumentException("Official BM25 requires its pinned row UTF-8 analyzer");
                }
            }
            default -> throw new IllegalArgumentException("Official index requires exactly one typed kind");
        }
    }

    /** Neutral persistence projection; the wire spec stays owned by protocol. */
    public int kindTag() {
        return switch (spec.getKindCase()) {
            case VECTOR -> 1;
            case TEXT -> 2;
            default -> throw new IllegalStateException("Unqualified official index kind");
        };
    }

    /** Vector width or the exact pinned text tokenizer profile, depending on kindTag(). */
    public int parameter() {
        return switch (spec.getKindCase()) {
            case VECTOR -> spec.getVector().getDimensions();
            case TEXT -> spec.getText().getTokenizerProfileValue();
            default -> throw new IllegalStateException("Unqualified official index kind");
        };
    }

    private void updateSpec(MessageDigest digest) {
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(spec.getRowDomainValue()));
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(kindTag()));
        Sha256Digests.updateUtf8Frame(digest, Integer.toString(parameter()));
    }

    /** The original reservation identity is derived from the exact source, field, kind and immutable grants. */
    public String fingerprint() {
        var base = source.table();
        var reference = source.reference();
        var digest = Sha256Digests.sha256();
        for (String value : new String[] {"pangrova-lance-official-index-proposal-v1", executionId, principal,
                reference.deployment().catalog(), reference.deployment().incarnation(),
                Long.toString(reference.deployment().revision()), reference.tenant(), base.key().table().schema(),
                base.key().table().table(), base.tableId(), base.datasetUri(), Long.toString(base.generation()),
                Long.toString(base.revision()), Long.toString(base.version()), Long.toString(base.rows()),
                reference.membershipId(), Long.toString(reference.acceptedOriginRevision()), reference.namingScheme(),
                Long.toString(reference.manifestSize()), reference.exactRevisionScopeSha256(),
                closure.manifest().revision().versionId(), closure.manifest().sha256(),
                closure.dataMembershipSha256(), Long.toString(closure.dataObjects()),
                Sha256Digests.sha256Hex(base.payload()), Sha256Digests.sha256Hex(target.payload()),
                HexFormat.of().formatHex(base.schemaSha256()), Integer.toString(fieldId), fieldName, indexName}) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
        updateSpec(digest);
        for (String value : new String[] {Long.toString(budget.sourceReadBytes()), Long.toString(budget.indexBytes()),
                Integer.toString(budget.indexMembers()), Long.toString(budget.metadataBytes())}) {
            Sha256Digests.updateUtf8Frame(digest, value);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** The official index and its transaction use separate deterministic IDs of the same original proposal. */
    public UUID indexId() { return uuid("pangrova-lance-official-index-uuid-v1"); }

    public UUID transactionId() { return uuid("pangrova-lance-official-index-transaction-v1"); }

    private UUID uuid(String domain) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, domain);
        Sha256Digests.updateUtf8Frame(digest, fingerprint());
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

}
