package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;

import java.net.URI;
import java.util.HexFormat;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;

/** The two immutable metadata outputs of one already joined schema preparation, never a publication grant. */
public record SourceMutationOutput(String fingerprint, Kind kind, String root, String relativePath,
        ExactObjectRevision.Target target, String sha256) {
    public enum Kind { MANIFEST, TRANSACTION }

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
    public static SourceMutationOutput expected(SourceSchemaMutationAuthority.Issued issued, Kind kind) {
        var result = issued.joined().orElseThrow(() -> new IllegalStateException("Original SDK response is absent"));
        var candidate = NativeDatasetMutationCodec.requireCandidate(issued.request(), result);
        var base = issued.reservation();
        var path = kind == Kind.MANIFEST ? base.manifestRelativePath() : candidate.getTransactionRelativePath();
        if (kind == Kind.TRANSACTION && !path.equals("_transactions/" + base.base().version() + "-"
                + candidate.getIntent().getTransactionUuid() + ".txn")) {
            throw new IllegalArgumentException("Mutation transaction does not match the frozen SDK identity");
        }
        var bytes = kind == Kind.MANIFEST ? candidate.getCandidateManifestBytes() : result.getTransactionBytes();
        var hash = kind == Kind.MANIFEST ? candidate.getCandidateManifestSha256() : candidate.getTransactionSha256();
        var root = base.base().datasetUri();
        var uri = URI.create(root + "/" + path);
        var target = new ExactObjectRevision.Target(
                StorageType.valueOf(uri.getScheme().toUpperCase(Locale.ROOT)),
                base.exactRevisionScopeSha256(), uri.getRawPath().substring(1), bytes.size());
        return new SourceMutationOutput(base.fingerprint(), kind, root, path, target,
                HexFormat.of().formatHex(hash.getDigest().toByteArray()));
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
