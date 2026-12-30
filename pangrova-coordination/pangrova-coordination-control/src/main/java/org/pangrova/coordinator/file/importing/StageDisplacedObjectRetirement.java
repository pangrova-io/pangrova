package org.pangrova.coordinator.file.importing;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.coordinator.maintenance.PhysicalGcExecutor;
import org.pangrova.coordinator.maintenance.UnifiedGcCoordinator;
import org.pangrova.coordinator.maintenance.contract.ScheduledFence;
import org.pangrova.coordinator.maintenance.contract.ExactGcContext;
import org.pangrova.coordinator.maintenance.enums.DomainStatus;
import org.pangrova.coordinator.maintenance.enums.GcDomain;
import org.pangrova.file.api.importing.StageExactPublication;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.file.api.importing.StageImportManifest;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.persistence.file.api.importing.StageImportStore;
import org.pangrova.persistence.file.api.importing.ExactStagePreparation;
import org.pangrova.security.api.identity.UserIdentity;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Clock;
import java.time.Duration;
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

    private final ExactStagePreparation imports;
    private final DeploymentAuthority deployment;

    public StageDisplacedObjectRetirement(ExactStagePreparation imports, DeploymentAuthority deployment) {
        this.imports = Objects.requireNonNull(imports);
        this.deployment = Objects.requireNonNull(deployment);
    }

    /** Revalidates the installed role and durable owner at each provider retirement checkpoint. */
    public Optional<ExactObjectReclaimEvidence> reclaim(StageImportManifest manifest, UUID candidate,
            UserIdentity actor, ExecutionAnchor owner, ObjectLocation destination, ObjectStoreAccessor provider)
            throws IOException {
        deployment.requireCurrent(destination);
        if (manifest.publicationMode() != StagePublicationMode.EXACT_VERSIONED
                || !manifest.executionId().equals(owner.executionId())
                || !manifest.principal().equals(actor.principal())
                || !Sha256Digests.equalSha256(manifest.backendSha256(), destination.revisionScopeSha256())) {
            throw new IllegalStateException("Stage retirement differs from its admitted manifest");
        }
        String digest = manifest.sha256();
        var displaced = imports.inspectDisplacedVersion(manifest.importId(), digest, candidate, actor, owner);
        if (displaced.isEmpty()) return Optional.empty();
        var original = displaced.orElseThrow();
        String path = StageExactPublication.publicationPath(candidate, Sha256Digests.sha256Hex(manifest.tenantId()));
        if (!candidate.equals(original.candidate()) || provider.storageType() != destination.profile().type()
                || !path.equals(destination.requireRevisionPath(provider.storageType(), original.revision()))) {
            throw new IllegalStateException("Stage retirement differs from the original exact destination");
        }
        deployment.requireCurrent(destination);
        if (!imports.reserveDisplacedVersion(manifest.importId(), digest, original, actor, owner)) {
            throw new IllegalStateException("Stage displaced object version is held by another owner");
        }
        var fence = new ScheduledFence(GcDomain.FILE, owner.fencingToken(), epoch -> {
            deployment.requireCurrent(destination);
            return epoch == owner.fencingToken() && !Thread.currentThread().isInterrupted()
                    && imports.inspectDisplacedVersion(manifest.importId(), digest, candidate, actor, owner)
                            .filter(original::equals).isPresent();
        });
        var pass = new FilePass(destination, provider, original);
        try {
            var observation = UnifiedGcCoordinator.runScheduledDomain(pass, Clock.systemUTC(), fence);
            if (observation.status() != DomainStatus.COMPLETED) {
                throw new IllegalStateException("Stage retirement lost its original exact owner or target");
            }
            return Optional.of(pass.receipt);
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    /** One explicit, never-selected version. No table scan, standby role or independent timer can admit it. */
    private static final class FilePass implements PhysicalGcExecutor {
        private final ObjectLocation destination;
        private final ObjectStoreAccessor provider;
        private final StageImportStore.DisplacedVersion original;
        private ExactObjectReclaimEvidence receipt;

        private FilePass(ObjectLocation destination, ObjectStoreAccessor provider,
                StageImportStore.DisplacedVersion original) {
            this.destination = destination;
            this.provider = provider;
            this.original = original;
        }

        @Override public GcDomain domain() { return GcDomain.FILE; }

        /** Only the original durable displacement proof admits this candidate. There is no age-based selection. */
        @Override public Duration minimumRetention() { return Duration.ZERO; }

        @Override public Result collectExact(ExactGcContext context) {
            try {
                receipt = provider.reclaimRevisionWithEvidence(destination, original.revision(),
                        original.contentSha256(), context.requireCurrent());
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            if (!original.revision().equals(receipt.revision())
                    || !Sha256Digests.equalSha256(original.contentSha256(), receipt.checksumSha256())) {
                throw new IllegalStateException("Stage retirement response differs from the original exact object");
            }
            int reclaimed = receipt.observation() == ExactObjectReclaimObservation.AFTER_DELETE_REQUEST ? 1 : 0;
            return new Result(reclaimed, 0, 0);
        }
    }
}
