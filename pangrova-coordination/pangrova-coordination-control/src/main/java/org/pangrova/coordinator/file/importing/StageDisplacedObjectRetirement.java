package org.pangrova.coordinator.file.importing;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.IOException;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Applies one exact, never-selected Stage version under its existing live owner and installed storage scope. */
public final class StageDisplacedObjectRetirement {
    @FunctionalInterface
    public interface DeploymentAuthority {
        /** Must revalidate the installed retirement role and immutable provider destination. */
        void requireCurrent(ObjectLocation destination);
    }

    private final StageImportStore imports;
    private final DeploymentAuthority deployment;

    public StageDisplacedObjectRetirement(StageImportStore imports, DeploymentAuthority deployment) {
        this.imports = Objects.requireNonNull(imports);
        this.deployment = Objects.requireNonNull(deployment);
    }

    /** Revalidates the installed role and durable owner at each provider retirement checkpoint. */
    public Optional<ExactObjectReclaimEvidence> reclaim(StageImportManifest manifest, UUID candidate,
            UserIdentity actor, ExecutionAnchor owner, ObjectLocation destination, ObjectStoreAccessor provider)
            throws IOException {
        deployment.requireCurrent(destination);
        var displaced = imports.inspectDisplacedVersion(
                manifest.importId(), manifest.sha256(), candidate, actor, owner);
        if (displaced.isEmpty()) return Optional.empty();
        var original = displaced.orElseThrow();
        if (provider.storageType() != destination.profile().type()
                || !Sha256Digests.equalSha256(original.revision().scopeSha256(), destination.revisionScopeSha256())) {
            throw new IllegalStateException("Stage retirement differs from the installed storage scope");
        }
        destination.requireRevisionPath(provider.storageType(), original.revision());
        Runnable checkpoint = () -> {
            deployment.requireCurrent(destination);
            if (Thread.currentThread().isInterrupted()
                    || imports.inspectDisplacedVersion(manifest.importId(), manifest.sha256(), candidate, actor, owner)
                        .filter(original::equals).isEmpty()) {
                throw new IllegalStateException("Stage retirement lost its original exact owner or target");
            }
        };
        checkpoint.run();
        var retired = provider.reclaimRevisionWithEvidence(destination, original.revision(),
                original.contentSha256(), checkpoint);
        checkpoint.run();
        if (!original.revision().equals(retired.revision())
                || !Sha256Digests.equalSha256(original.contentSha256(), retired.checksumSha256())) {
            throw new IllegalStateException("Stage retirement response differs from the original exact object");
        }
        return Optional.of(retired);
    }
}
