package org.pangrova.protocol.catalog;

import org.pangrova.protocol.catalog.enums.PaimonLookupOutputRole;
import org.pangrova.protocol.catalog.enums.PaimonStagedObjectKind;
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
public record PaimonStagedObject(UUID reservation, Plan plan, String uri, long bytes, String sha256,
        PaimonStagedObjectKind kind) {
    public PaimonStagedObject(UUID reservation, Plan plan, String uri, long bytes, String sha256) {
        this(reservation, plan, uri, bytes, sha256, PaimonStagedObjectKind.ORDINARY);
    }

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
        Objects.requireNonNull(kind);
        String table = plan.root().scope().tableRoot();
        StorageObjectScope.object(URI.create(table).getScheme(), table, uri);
        if (bytes < 0 || !Sha256Digests.isSha256Hex(sha256)
                || objectKey(uri).getBytes(StandardCharsets.UTF_8).length > 1024
                || !eligible(uri.substring(table.length() + 1), kind)) {
            throw new IllegalArgumentException("Not an immutable append object under this exact table");
        }
    }

    public StorageType provider() {
        return "s3".equals(URI.create(uri).getScheme()) ? StorageType.S3 : StorageType.OSS;
    }

    public String scope() { return plan.root().scope().namespaceId(); }
    public String objectKey() { return objectKey(uri); }

    private static String objectKey(String uri) { return URI.create(uri).getPath().substring(1); }

    private static boolean eligible(String relative, PaimonStagedObjectKind kind) {
        if (kind == PaimonStagedObjectKind.MOW_DELETION_VECTOR
                || kind == PaimonStagedObjectKind.LOOKUP_DELETION_VECTOR) return officialIndexName(relative);
        var role = PaimonLookupOutputRole.fromSlot(kind);
        if (role.isPresent()) {
            int separator = relative.indexOf('/');
            return separator > 0 && relative.startsWith("bucket-")
                    && PaimonLookupMorCompactionReference.validBucketMember(
                            relative.substring(separator + 1), role.orElseThrow());
        }
        String first = relative.split("/", 2)[0];
        // Scope deliberately excludes direct snapshot, tag, branch and changelog authority.
        return !List.of("snapshot", "tag", "branch", "changelog", "statistics", "index").contains(first)
                && !relative.endsWith("/LATEST") && !relative.endsWith("/EARLIEST");
    }

    /** Classifies official immutable index layout, without admitting any Worker or operation. */
    public static boolean isMowIndexUri(Plan plan, String uri) {
        String root = plan.root().scope().tableRoot() + "/";
        return uri.startsWith(root) && officialIndexName(uri.substring(root.length()));
    }

    private static boolean officialIndexName(String relative) {
        String prefix = "index/index-";
        if (!relative.startsWith(prefix)) return false;
        String name = relative.substring(prefix.length());
        int separator = name.lastIndexOf('-');
        if (separator <= 0) return false;
        try {
            var identity = name.substring(0, separator);
            var counter = name.substring(separator + 1);
            int ordinal = Integer.parseInt(counter);
            return UUID.fromString(identity).toString().equals(identity)
                    && ordinal >= 0 && Integer.toString(ordinal).equals(counter);
        } catch (IllegalArgumentException invalid) {
            return false;
        }
    }

    /** Original ordinary write owners do not own the separately admitted maintenance index role. */
    public void requireOrdinary() {
        if (kind != PaimonStagedObjectKind.ORDINARY) {
            throw new IllegalArgumentException("Expected an ordinary Paimon reservation");
        }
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
