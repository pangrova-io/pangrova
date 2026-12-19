package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceMutationCandidate;
import org.pangrova.protocol.v2.PrepareRowDeleteRequest;
import org.pangrova.protocol.v2.PrepareRowDeleteResult;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationRequest;
import org.pangrova.protocol.v2.PrepareRealtimeEventInitializationResult;

import java.net.URI;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

/** The immutable outputs of one already joined bounded mutation, never a publication grant.
 * Inline SDK deletion carriers are part of the manifest bytes, not a second storage object.
 */
public record SourceMutationOutput(String fingerprint, SourceMutationOutputKind kind, String root, String relativePath,
        ExactObjectRevision.Target target, String sha256) {
    /** One bounded immutable SDK slot under its existing original publication transaction. */
    public interface Transfer {
        Frozen frozen(SourceMutationOutputKind kind);
        Optional<Recorded> inspect(SourceMutationOutput output);
        Recorded reserve(SourceMutationOutput output);
        void start(SourceMutationOutput output);
        void acknowledge(SourceMutationOutput output, ExactObjectRevision revision);
        ExactObjectRevision acknowledged(SourceMutationOutput output);
        CatalogObjectMembership.ExactReceipt confirm(SourceMutationOutput output,
                ExactObjectRevision revision, String digest);
    }

    public SourceMutationOutput {
        if (!Sha256Digests.isSha256Hex(fingerprint) || !Sha256Digests.isSha256Hex(sha256)
                || relativePath.startsWith("/") || target.sizeBytes() <= 0) {
            throw new IllegalArgumentException("Invalid original mutation output");
        }
        Objects.requireNonNull(kind);
        var uri = root + "/" + relativePath;
        StorageObjectScope.object(target.provider().name().toLowerCase(Locale.ROOT), root, uri);
        if (!("/" + target.objectKey()).equals(URI.create(uri).getRawPath())) {
            throw new IllegalArgumentException("Mutation output differs from its original object identity");
        }
    }

    /** Derive only from the original joined SDK response and exact accepted source. */
    public static SourceMutationOutput expected(SourceSchemaMutationAuthority.Issued issued,
            SourceMutationOutputKind kind) {
        return frozenSchema(issued, kind).output();
    }

    /** Original frozen metadata payload, bounded by the existing Native SDK operation grant. */
    public record Frozen(SourceMutationOutput output, ByteString bytes) {
        public Frozen {
            Objects.requireNonNull(output);
            Objects.requireNonNull(bytes);
            var digest = Sha256Digests.sha256();
            bytes.asReadOnlyByteBufferList().forEach(digest::update);
            if (bytes.size() != output.target().sizeBytes()
                    || !Sha256Digests.equalSha256(output.sha256(), HexFormat.of().formatHex(digest.digest()))) {
                throw new IllegalArgumentException("Frozen output bytes differ from original SDK digest");
            }
        }
    }

    /** The immutable schema candidate payload for the existing V263 physical writer. */
    public static Frozen frozenSchema(SourceSchemaMutationAuthority.Issued issued, SourceMutationOutputKind kind) {
        var result = issued.joined().orElseThrow(() -> new IllegalStateException("Original SDK response is absent"));
        var candidate = NativeDatasetMutationCodec.requireCandidate(issued.request(), result);
        requireOriginal(issued.reservation(), issued.request().getExecutionId(), issued.request().getCatalog(),
                issued.request().getSource());
        if (kind == SourceMutationOutputKind.DATA) {
            if (!issued.request().hasChangeColumnType()) {
                throw new IllegalArgumentException("Only a joined type rewrite produces a DATA object");
            }
            return freeze(issued.reservation(), kind, rewritePath(candidate.getIntent()),
                    result.getRewriteData(), org.pangrova.protocol.checksum.ProtocolChecksums.sha256(
                            result.getRewriteData().toByteArray()));
        }
        return frozen(issued.reservation(), candidate, result.getTransactionBytes(), kind);
    }

    /**
     * The ordinary bounded inline row-delete payload. An official SDK external deletion
     * file is not an implicit output of this cohort: independent candidate proof must establish
     * that its data dependency set contains only original admitted objects.
     */
    public static Frozen frozenRowDeletion(SourcePublicationReservation reservation,
            PrepareRowDeleteRequest request, PrepareRowDeleteResult result, SourceMutationOutputKind kind) {
        var candidate = NativeDatasetMutationCodec.requireCandidate(request, result);
        requireOriginal(reservation, request.getExecutionId(), request.getCatalog(), request.getSource());
        return frozen(reservation, candidate, result.getTransactionBytes(), kind);
    }

    /** Same two original immutable control metadata slots as other joined mutations. */
    public static Frozen frozenRealtimeInitialization(SourcePublicationReservation reservation,
            PrepareRealtimeEventInitializationRequest request, PrepareRealtimeEventInitializationResult result,
            SourceMutationOutputKind kind) {
        var candidate = NativeRealtimeEventInitializationCodec.requireCandidate(request, result);
        requireOriginal(reservation, request.getExecutionId(), request.getCatalog(), request.getSource());
        return frozen(reservation, candidate, result.getTransactionBytes(), kind);
    }

    private static void requireOriginal(SourcePublicationReservation reservation, String executionId,
            org.pangrova.protocol.v2.CatalogExecutionBinding catalog,
            org.pangrova.protocol.v2.LanceMutationSource source) {
        var accepted = reservation.baseSnapshot().orElseThrow();
        if (!reservation.executionId().equals(executionId)
                || !reservation.fingerprint().equals(source.getIntent().getPublicationIntentId())
                || !reservation.exactRevisionScopeSha256().equals(accepted.exactRevisionScopeSha256())
                || !SourceSnapshotCodec.encode(accepted, catalog).equals(source.getAcceptedSnapshot())) {
            throw new IllegalArgumentException("Mutation output belongs to another original publication");
        }
    }

    static Frozen frozen(SourcePublicationReservation base, LanceMutationCandidate candidate,
            ByteString transaction, SourceMutationOutputKind kind) {
        if (kind == SourceMutationOutputKind.DATA) {
            throw new IllegalArgumentException("Metadata-only mutation does not authorize a DATA output");
        }
        var path = kind == SourceMutationOutputKind.MANIFEST
                ? base.manifestRelativePath() : candidate.getTransactionRelativePath();
        if (kind == SourceMutationOutputKind.TRANSACTION && !path.equals("_transactions/" + base.base().version() + "-"
                + candidate.getIntent().getTransactionUuid() + ".txn")) {
            throw new IllegalArgumentException("Mutation transaction does not match the frozen SDK identity");
        }
        var bytes = kind == SourceMutationOutputKind.MANIFEST ? candidate.getCandidateManifestBytes() : transaction;
        var hash = kind == SourceMutationOutputKind.MANIFEST
                ? candidate.getCandidateManifestSha256() : candidate.getTransactionSha256();
        return freeze(base, kind, path, bytes, hash);
    }

    static String rewritePath(org.pangrova.protocol.v2.LanceMutationIntent intent) {
        return "data/" + intent.getTransactionUuid() + ".lance";
    }

    private static Frozen freeze(SourcePublicationReservation base, SourceMutationOutputKind kind, String path,
            ByteString bytes, org.pangrova.protocol.v2.Checksum hash) {
        var root = base.base().datasetUri();
        var uri = URI.create(root + "/" + path);
        var target = new ExactObjectRevision.Target(
                StorageType.valueOf(uri.getScheme().toUpperCase(Locale.ROOT)),
                base.exactRevisionScopeSha256(), uri.getRawPath().substring(1), bytes.size());
        return new Frozen(new SourceMutationOutput(base.fingerprint(), kind, root, path, target,
                HexFormat.of().formatHex(hash.getDigest().toByteArray())), bytes);
    }

    /** Validate the original immutable provider receipt and independently observed digest. */
    public CatalogObjectMembership.ExactReceipt verified(ExactObjectRevision revision, String digest) {
        if (!target.acknowledged(revision.versionId()).equals(revision)
                || !Sha256Digests.equalSha256(sha256, digest)) {
            throw new IllegalArgumentException("Mutation output differs from original immutable bytes");
        }
        return new CatalogObjectMembership.ExactReceipt(root + "/" + relativePath, revision, sha256);
    }

    public record Recorded(SourceMutationOutput output, CatalogWriteObjectState state,
            Optional<ExactObjectRevision> revision) {
        public Recorded {
            Objects.requireNonNull(output);
            Objects.requireNonNull(state);
            revision = Objects.requireNonNull(revision);
            boolean acknowledged = state == CatalogWriteObjectState.ACKNOWLEDGED
                    || state == CatalogWriteObjectState.VERIFIED;
            if (acknowledged != revision.isPresent()
                    || revision.filter(r -> !output.target.acknowledged(r.versionId()).equals(r)).isPresent()) {
                throw new IllegalArgumentException("Incomplete original mutation output state");
            }
        }
    }
}
