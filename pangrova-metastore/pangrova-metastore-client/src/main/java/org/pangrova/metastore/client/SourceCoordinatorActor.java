package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;

import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Objects;

/** Exact enrolled Coordinator identity shared by source commands. */
@Internal
public record SourceCoordinatorActor(byte[] certificateSha256, long enrollmentRevision,
                                     String coordinatorId, String coordinatorIncarnation) {
    private static final int MAX_IDENTITY_BYTES = 4096;

    public SourceCoordinatorActor {
        certificateSha256 = SourceAuthorityChecks.copyDigest(
                Objects.requireNonNull(certificateSha256), "coordinator certificate SHA-256");
        if (enrollmentRevision <= 0) throw new IllegalArgumentException("Missing enrollment revision");
        validate(coordinatorId);
        validate(coordinatorIncarnation);
    }

    @Override public byte[] certificateSha256() { return certificateSha256.clone(); }

    private static void validate(String value) {
        if (value == null || value.isBlank() || value.codePointCount(0, value.length()) > 1024
                || value.chars().anyMatch(Character::isISOControl)
                || !java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(value)) {
            throw new IllegalArgumentException("Invalid Coordinator identity");
        }
    }

    void write(DataOutputStream out) throws IOException {
        out.write(certificateSha256);
        out.writeLong(enrollmentRevision);
        SourceCatalogIntentCodec.text(out, coordinatorId, MAX_IDENTITY_BYTES);
        SourceCatalogIntentCodec.text(out, coordinatorIncarnation, MAX_IDENTITY_BYTES);
    }
}
