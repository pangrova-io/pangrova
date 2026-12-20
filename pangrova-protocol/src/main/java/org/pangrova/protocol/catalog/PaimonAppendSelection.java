package org.pangrova.protocol.catalog;

import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;

import java.net.URI;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** The sole immutable catalog-owned append input; latest SDK metadata is never reconstructed by the Worker. */
@Internal
public record PaimonAppendSelection(PaimonRetainedPublication.Root root, UUID revision, long snapshot,
        PaimonInitialSchema seed, Optional<PaimonRetainedPublication> parent) {
    public PaimonAppendSelection {
        Objects.requireNonNull(root);
        Objects.requireNonNull(revision);
        Objects.requireNonNull(seed);
        parent = Objects.requireNonNull(parent);
        if (snapshot < 0 || snapshot == Long.MAX_VALUE || root.schemaId() > 1
                || (root.schemaId() == 1 && (!root.scope().tableRoot().startsWith("s3://")
                    || !seed.objectUri().equals(root.scope().tableRoot() + "/schema/schema-1")))
                || !Sha256Digests.equalSha256(root.schemaFingerprint(), seed.fingerprint())
                || !Sha256Digests.isSha256Hex(root.scope().namespaceId())
                || (snapshot == 0) != parent.isEmpty()) {
            throw new IllegalArgumentException("Invalid original Paimon append selection");
        }
        StorageObjectScope.object(URI.create(root.scope().tableRoot()).getScheme(), root.scope().tableRoot(),
                seed.objectUri());
        if (parent.isPresent()) {
            var accepted = parent.orElseThrow();
            if (!root.equals(accepted.root()) || !revision.equals(accepted.revision())
                    || snapshot != accepted.snapshot()
                    || accepted.memberCount() > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
                throw new IllegalArgumentException("Paimon append parent differs from its accepted publication");
            }
        }
    }

    public long workerBaseSnapshot() { return snapshot == 0 ? -1 : snapshot; }
}
