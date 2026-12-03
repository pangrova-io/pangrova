package org.pangrova.protocol.storage;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.protocol.v2.ExactManagedPublication;
import org.pangrova.protocol.v2.PreparedFileSource;

import java.util.Objects;
import java.util.UUID;

/** Strict typed private Stage selection, distinct from a governed FILE capability or relational object URI. */
public final class ExactManagedPublicationCodec {
    private static final int MAX_TEXT_CHARS = 4096;
    private static final String EMPTY_SHA256 = Sha256Digests.sha256Hex(new byte[0]);

    private ExactManagedPublicationCodec() {}

    public record Identity(UUID publicationId, ExactObjectRevision revision) {
        public Identity {
            Objects.requireNonNull(publicationId);
            Objects.requireNonNull(revision);
        }
    }

    /** Encodes a previously positively selected immutable revision; this conversion grants no authority. */
    public static ExactManagedPublication encode(UUID publicationId, ExactObjectRevision revision) {
        return ExactManagedPublication.newBuilder().setPublicationId(publicationId.toString())
                .setRevision(ObjectRevisionCodec.encode(revision)).build();
    }

    /** Exact Stage results contain only their typed private selection, never either mutable/legacy URI. */
    public static Identity decode(PreparedFileSource source) {
        if (!source.hasExactManagedPublication() || !source.getUnknownFields().asMap().isEmpty()
                || !source.getManagedObjectUri().isEmpty() || !source.getGovernedFileUri().isEmpty()
                || source.getSourceVersionId().isBlank() || source.getSourceVersionId().length() > MAX_TEXT_CHARS
                || source.getMimeType().isBlank() || source.getMimeType().length() > MAX_TEXT_CHARS
                || !validContentIdentity(source)) {
            throw new IllegalArgumentException("Invalid exact Stage prepared source identity");
        }
        var selected = source.getExactManagedPublication();
        if (!selected.getUnknownFields().asMap().isEmpty() || !selected.hasRevision()) {
            throw new IllegalArgumentException("Incomplete exact Stage publication selection");
        }
        UUID id = UUID.fromString(selected.getPublicationId());
        var revision = ObjectRevisionCodec.decode(selected.getRevision());
        if (!id.toString().equals(selected.getPublicationId()) || revision.sizeBytes() != source.getContentSize()) {
            throw new IllegalArgumentException("Exact Stage selection differs from prepared content");
        }
        return new Identity(id, revision);
    }
    private static boolean validContentIdentity(PreparedFileSource source) {
        return source.getContentSize() >= 0 && Sha256Digests.isSha256Hex(source.getContentSha256())
                && Sha256Digests.isSha256Hex(source.getTenantScope())
                && (source.getContentSize() != 0 || EMPTY_SHA256.equals(source.getContentSha256()));
    }
}
