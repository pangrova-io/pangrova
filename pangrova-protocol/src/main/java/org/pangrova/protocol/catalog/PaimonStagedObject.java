package org.pangrova.protocol.catalog;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** A reservation for one real SDK-generated immutable name, before its first physical submission. */
public record PaimonStagedObject(UUID reservation, Plan plan, String uri, long bytes, String sha256) {
    public record Plan(PaimonRetainedPublication.Root root, UUID parentRevision, long parentSnapshot,
            String fingerprint) {
        public Plan {
            Objects.requireNonNull(root);
            Objects.requireNonNull(parentRevision);
            if (!Sha256Digests.isSha256Hex(root.scope().namespaceId()) || !Sha256Digests.isSha256Hex(fingerprint)
                    || parentSnapshot < 0 || parentSnapshot == Long.MAX_VALUE) {
                throw new IllegalArgumentException("Staged append requires its exact provider and original plan");
            }
        }
    }

    public PaimonStagedObject {
        Objects.requireNonNull(reservation);
        Objects.requireNonNull(plan);
        String table = plan.root().scope().tableRoot();
        StorageObjectScope.object(URI.create(table).getScheme(), table, uri);
        if (bytes < 0 || !Sha256Digests.isSha256Hex(sha256)
                || objectKey(uri).getBytes(StandardCharsets.UTF_8).length > 1024
                || !eligible(uri.substring(table.length() + 1))) {
            throw new IllegalArgumentException("Not an immutable append object under this exact table");
        }
    }

    public StorageType provider() {
        return "s3".equals(URI.create(uri).getScheme()) ? StorageType.S3 : StorageType.OSS;
    }

    public String scope() { return plan.root().scope().namespaceId(); }
    public String objectKey() { return objectKey(uri); }

    private static String objectKey(String uri) { return URI.create(uri).getPath().substring(1); }

    private static boolean eligible(String relative) {
        String first = relative.split("/", 2)[0];
        // Scope deliberately excludes direct snapshot, tag, branch and changelog authority.
        return !List.of("snapshot", "tag", "branch", "changelog", "statistics", "index").contains(first)
                && !relative.endsWith("/LATEST") && !relative.endsWith("/EARLIEST");
    }

    /** Verify the originating acknowledgement against every immutable reservation field. */
    public void requireRevision(ExactObjectRevision revision) {
        if (provider() != revision.provider() || !Sha256Digests.equalSha256(scope(), revision.scopeSha256())
                || !objectKey().equals(revision.objectKey()) || bytes != revision.sizeBytes()) {
            throw new IllegalArgumentException("Paimon physical acknowledgement differs from its reservation");
        }
    }

    /** Confirm the independently read content hash; a provider version alone is not a content witness. */
    public CatalogObjectMembership.Receipt verified(ExactObjectRevision revision, String observedSha256) {
        requireRevision(revision);
        if (!Sha256Digests.equalSha256(sha256, observedSha256)) {
            throw new IllegalArgumentException("Paimon staged content differs from its reserved digest");
        }
        return new CatalogObjectMembership.Receipt(scope(), uri, revision.versionId(), bytes, sha256);
    }
}
