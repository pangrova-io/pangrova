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
        PaimonInitialSchema seed, Optional<PaimonRetainedPublication> parent, String parentSeedSha256) {
    /** Empty and same-schema appends bind the original seed directly. */
    public PaimonAppendSelection(PaimonRetainedPublication.Root root, UUID revision, long snapshot,
            PaimonInitialSchema seed, Optional<PaimonRetainedPublication> parent) {
        this(root, revision, snapshot, seed, parent, seed.sha256());
    }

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
        boolean addition = parent.isPresent() && root.followsOriginal(parent.orElseThrow().root());
        if (!Sha256Digests.isSha256Hex(parentSeedSha256)
                || addition == Sha256Digests.equalSha256(parentSeedSha256, seed.sha256())) {
            throw new IllegalArgumentException("Paimon append must bind the original parent schema digest");
        }
        if (parent.isPresent()) {
            var accepted = parent.orElseThrow();
            if ((!root.equals(accepted.root()) && !root.followsOriginal(accepted.root()))
                    || !revision.equals(accepted.revision())
                    || snapshot != accepted.snapshot()
                    || accepted.memberCount() > PaimonRetainedPublication.MAX_SDK_INVENTORY_OBJECTS) {
                throw new IllegalArgumentException("Paimon append parent differs from its accepted publication");
            }
        }
    }

    public String parentSchemaUri() {
        var original = parent.orElseThrow().root();
        return root.followsOriginal(original) ? original.scope().tableRoot() + "/schema/schema-0" : seed.objectUri();
    }

    public long workerBaseSnapshot() { return snapshot == 0 ? -1 : snapshot; }
}
