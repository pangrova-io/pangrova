package org.pangrova.persistence.indexing.api.metadata;

import org.pangrova.common.crypto.Sha256Digests;

import java.security.MessageDigest;
import java.util.HexFormat;

/** Immutable physical incarnation witness and canonical selected-source header digest. */
public record ScalarSourceAuthority(String ownerIdentity, String headerSha256) {

    public ScalarSourceAuthority {
        requireCanonicalOwner(ownerIdentity);
        if (headerSha256 == null || !headerSha256.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Scalar source authority requires a canonical header SHA-256");
        }
    }

    /** Rejects an unqualified or noncanonical physical incarnation transcript. */
    public static String requireCanonicalOwner(String identity) {
        if (identity == null || !identity.matches("[0-9a-f]{64}")) {
            throw new IllegalArgumentException("Scalar source owner identity requires a canonical SHA-256 transcript");
        }
        return identity;
    }

    public static ScalarSourceAuthority of(IndexPublicationRequest request) {
        return create(request.indexId(), request.sourceId(), request.scalarSourceOwnerIdentity(), request.generation(),
                request.sourceSnapshot(), request.artifactType(), request.format());
    }

    public boolean verifies(IndexGenerationManifest manifest) {
        return verifiesHeader(manifest.indexId(), manifest.sourceId(), manifest.generation(),
                manifest.sourceSnapshot(), manifest.artifactType(), manifest.format());
    }

    public boolean verifiesHeader(String indexId, String sourceId, int generation, String snapshot,
            String artifactType, IndexGenerationFormat format) {
        var expected = create(indexId, sourceId, ownerIdentity, generation, snapshot, artifactType, format);
        return Sha256Digests.equalSha256(headerSha256, expected.headerSha256());
    }

    private static ScalarSourceAuthority create(String indexId, String sourceId, String owner, int generation,
            String snapshot, String artifactType, IndexGenerationFormat format) {
        var digest = Sha256Digests.sha256();
        appendHeader(digest, indexId, sourceId, owner, generation, snapshot, artifactType, format);
        return new ScalarSourceAuthority(owner, HexFormat.of().formatHex(digest.digest()));
    }

    /** The full manifest transcript begins with these same frames, then appends exact mapping facts. */
    public static void appendHeader(MessageDigest digest, String indexId, String sourceId, String owner,
            int generation, String snapshot, String artifactType, IndexGenerationFormat format) {
        for (String frame : new String[] {indexId, sourceId, owner, Integer.toString(generation), snapshot,
                artifactType, format.formatId(), Integer.toString(format.majorVersion()),
                Integer.toString(format.minorVersion()), format.schemaSha256(), format.writerBuildId()}) {
            Sha256Digests.updateUtf8Frame(digest, frame);
        }
    }
}
