package org.pangrova.connector.api.metadata;

import java.util.Locale;
import java.util.Objects;
import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;

/**
 * Original immutable sidecar version and independent byte checksum. A receipt
 * is only a data fact: it grants no storage lease, publication or reclamation
 * authority. The existing source owner must verify the original joined write.
 */
@Experimental
public record SourceWinnerReceipt(String relativePath, ExactObjectRevision revision, String contentSha256) {

    public SourceWinnerReceipt {
        Objects.requireNonNull(revision);
        AcceptedSourceSnapshot.requireRelativePath(relativePath);
        requireContent(relativePath, revision.sizeBytes(), contentSha256);
    }

    /** Requires the exact provider route, not merely a matching key suffix. */
    public void requireOriginal(String datasetUri, String scopeSha256) {
        String provider = revision.provider().name().toLowerCase(Locale.ROOT);
        var root = StorageObjectScope.canonical(provider, datasetUri);
        String rootPath = root.getRawPath().substring(1).replaceAll("/+$", "");
        String uri = datasetUri.replaceAll("/+$", "") + "/" + relativePath;
        StorageObjectScope.object(provider, datasetUri, uri);
        if (rootPath.isEmpty() || !Sha256Digests.equalSha256(scopeSha256, revision.scopeSha256())
                || !(rootPath + "/" + relativePath).equals(revision.objectKey())) {
            throw new IllegalArgumentException("Winner revision differs from its original source root or scope");
        }
    }

    /** Shared byte-sidecar shape, independent of legacy or typed version projection. */
    static void requireContent(String relativePath, long sizeBytes, String checksum) {
        if (!Sha256Digests.isSha256Hex(checksum) || sizeBytes <= 0 || sizeBytes > 64L * 1024 * 1024
                || !relativePath.endsWith("/transaction-" + checksum + ".pb")) {
            throw new IllegalArgumentException("Invalid versioned winner byte checksum");
        }
    }
}
