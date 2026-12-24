package org.pangrova.coordinator.feature;

import org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.IndependentTarget;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaim;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.ArtifactReclaimCompletion;
import org.pangrova.ai.control.feature.TrainingDatasetLifecycleStore.Version;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectReclaimVerifier;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessor;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.storage.ArtifactStorageAuthorityContract;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.security.secret.resolution.SecretTemplates;

import java.io.IOException;
import java.time.Clock;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.LongSupplier;

/** Exact backend-version reclaim under the immutable catalog and generation scope. */
final class TrainingDatasetArtifactReclaimer {
    private final CatalogRegistry catalogs;
    private final SecretResolver secrets;
    private final TrainingDatasetLifecycleStore lifecycle;
    private final Clock clock;
    private final org.pangrova.ai.control.feature.FeatureCatalogStore catalog;

    TrainingDatasetArtifactReclaimer(CatalogRegistry catalogs, SecretResolver secrets,
            TrainingDatasetLifecycleStore lifecycle, Clock clock,
            org.pangrova.ai.control.feature.FeatureCatalogStore catalog) {
        this.catalogs = Objects.requireNonNull(catalogs);
        this.secrets = Objects.requireNonNull(secrets);
        this.lifecycle = Objects.requireNonNull(lifecycle);
        this.clock = Objects.requireNonNull(clock);
        this.catalog = Objects.requireNonNull(catalog);
    }

    void reclaim(Version version, java.util.List<ArtifactReclaim> receipts,
            java.util.function.Consumer<ArtifactReclaimCompletion> acknowledged) {
        if (receipts.isEmpty()) {
            return;
        }
        var key = version.definition().key();
        ArtifactStorageAuthority authority = TrainingDatasetStorageAuthority.requireCurrentTarget(catalogs, version,
                lifecycle.sourceHolds(key).size(), independentTarget(version));
        var storageProvider = ArtifactStorageAuthorityContract.qualifiedVersionProvider(authority);
        if (storageProvider.isEmpty()) {
            throw new IllegalStateException("Storage backend lacks an exact generation reclaim contract");
        }
        // Resolve only local credential settings, never accept client or task-supplied credentials.
        var descriptor = catalogs.getCatalog(authority.getCatalog().getCatalogName()).getDescriptor();
        if (!org.pangrova.coordinator.metadata.CatalogExecutionBindingFactory.from(descriptor)
                .equals(authority.getCatalog())) {
            throw new IllegalStateException("Training Dataset reclaim catalog changed before storage binding");
        }
        Map<String, String> properties = descriptor.properties();
        String tenant = version.definition().key().id().tenantId();
        var credentials = new HashMap<String, String>();
        String prefix = storageProvider.orElseThrow() == StorageType.OSS
                ? "native.storage.oss." : "native.storage.s3.";
        credentials.put("access-key-id", secret(properties, prefix + "access-key", tenant));
        credentials.put("secret-access-key", secret(properties, prefix + "secret-key", tenant));
        String token = properties.getOrDefault(prefix + "security-token", "");
        if (!token.isEmpty()) {
            credentials.put("session-token", SecretTemplates.resolve(secrets, token, tenant));
        }
        var location = TrainingDatasetStorageAuthority.exactLocation(authority, descriptor, credentials);
        try (var provider = ObjectStoreProviders.open(location.profile().type(), getClass().getClassLoader())) {
            var accessor = provider.accessor(location.profile());
            for (ArtifactReclaim receipt : receipts) {
                var revision = revisionFor(authority, version.export().orElseThrow().jobId(), location, receipt);
                requireCurrent(version, receipt);
                if (!lifecycle.reserveArtifactReclaim(key, receipt, revision, clock.instant())) {
                    throw new IllegalStateException("Training Dataset artifact version is held by another owner");
                }
                TrainingDatasetArtifactGc.reclaim(clock, version.definition().retentionUntil(), receipt,
                        () -> requireCurrent(version, receipt),
                        owner -> reclaimOriginal(authority, version.export().orElseThrow().jobId(),
                                location, receipt, accessor, owner), acknowledged);
            }
        }
    }

    /** The actual provider operation and typed projection, with an already enrolled retirement owner. */
    static ArtifactReclaimCompletion reclaimOriginal(ArtifactStorageAuthority authority, String jobId,
            ObjectLocation location, ArtifactReclaim receipt, ObjectStoreAccessor accessor, Runnable requireOwner) {
        var revision = revisionFor(authority, jobId, location, receipt);
        ExactObjectReclaimEvidence observed;
        try {
            observed = accessor.reclaimRevisionWithEvidence(location, revision, receipt.checksumSha256(), requireOwner);
        } catch (IOException failure) {
            throw new IllegalStateException("Exact Training Dataset artifact reclaim failed", failure);
        }
        if (!revision.equals(observed.revision()) || !receipt.checksumSha256().equals(observed.checksumSha256())) {
            throw new IllegalStateException("Physical reclaim observation differs from the original receipt");
        }
        return new ArtifactReclaimCompletion(receipt, observed);
    }

    /**
     * Source release is monotonic and closes read admission. Revalidate the
     * exact durable retirement before and after provider I/O and periodically
     * while streaming, rather than resolving the same PG row every 64 KiB.
     */
    static final class ReclaimOwner implements ExactObjectReclaimVerifier.ReclaimOwner {
        private static final long CHECK_INTERVAL_MILLIS = 250;
        private static final long CHECK_INTERVAL_NANOS = Duration.ofMillis(CHECK_INTERVAL_MILLIS).toNanos();
        private final Runnable verifyCurrent;
        private final LongSupplier monotonicNanos;
        private long lastChecked;

        ReclaimOwner(Runnable verifyCurrent, LongSupplier monotonicNanos) {
            this.verifyCurrent = Objects.requireNonNull(verifyCurrent);
            this.monotonicNanos = Objects.requireNonNull(monotonicNanos);
        }

        @Override
        public void run() {
            verifyCurrent.run();
            lastChecked = monotonicNanos.getAsLong();
        }

        @Override
        public void checkReadProgress() {
            if (Thread.currentThread().isInterrupted() || monotonicNanos.getAsLong() - lastChecked
                    >= CHECK_INTERVAL_NANOS) {
                run();
            }
        }
    }

    private void requireCurrent(Version version, ArtifactReclaim receipt) {
        if (Thread.currentThread().isInterrupted()
                || !lifecycle.artifactReclaimCurrent(version.definition().key(), receipt, clock.instant())) {
            throw new IllegalStateException("Training Dataset reclaim lost its exact drained retirement owner");
        }
        // Current authority may have changed independently of a retired dataset row.
        TrainingDatasetStorageAuthority.requireCurrentTarget(catalogs, version,
                lifecycle.sourceHolds(version.definition().key()).size(), independentTarget(version));
    }

    private java.util.Optional<IndependentTarget>
            independentTarget(Version version) {
        var key = version.definition().key();
        var logical = catalog.findTrainingDataset(key.id(), key.version()).orElseThrow(
                () -> new IllegalStateException("Original Dataset definition is unavailable during reclaim"));
        return org.pangrova.ai.control.feature.DatasetTypedMaterializedQualification.independentTarget(logical);
    }

    /** Adapt historical S3-only metadata only after requireCurrent confirms the stored deployment. */
    static ExactObjectRevision revisionFor(ArtifactStorageAuthority authority, String approvedJobId,
            ObjectLocation location, ArtifactReclaim receipt) {
        boolean oss = ArtifactStorageAuthorityContract.isOssCandidate(authority);
        var root = TrainingDatasetStorageAuthority.canonicalRoot(authority.getRootUri(), oss);
        String prefix = "/" + location.baseKey() + "/";
        if ((!authority.getRequireS3Version() && !oss)
                || location.profile().type() != (oss ? StorageType.OSS : StorageType.S3)
                || !(oss ? "oss" : "s3").equals(root.getScheme())
                || !location.profile().bucket().equals(root.getAuthority())
                || !prefix.equals(root.getPath().replaceAll("/+$", "") + "/")
                || !TrainingDatasetStorageAuthority.ownsObject(authority, receipt.uri())
                || !approvedJobId.equals(receipt.jobId())) {
            throw new IllegalStateException("Training Dataset reclaim receipt escapes stored export authority");
        }
        String objectPath = TrainingDatasetStorageAuthority.canonicalRoot(receipt.uri(), oss).getPath();
        String revision = oss ? receipt.exactRevision().orElseThrow().versionId() : receipt.s3VersionId();
        var expected = location.exactRevision(objectPath.substring(prefix.length()), revision, receipt.sizeBytes());
        if (authority.getExactRevisionScopeSha256().isEmpty()) {
            if (oss || receipt.exactRevision().isPresent()) {
                throw new IllegalStateException("Historical authority cannot adopt a new revision proof");
            }
            return expected;
        }
        if (!expected.scopeSha256().equals(java.util.HexFormat.of()
                        .formatHex(authority.getExactRevisionScopeSha256().toByteArray()))
                || receipt.exactRevision().isEmpty() || !receipt.exactRevision().orElseThrow().equals(expected)) {
            throw new IllegalStateException("Persisted artifact revision differs from retirement authority");
        }
        return receipt.exactRevision().orElseThrow();
    }

    private String secret(Map<String, String> properties, String key, String tenant) {
        String result = SecretTemplates.resolve(secrets, properties.get(key), tenant);
        if (result == null || result.isBlank()) {
            throw new IllegalStateException("Training Dataset backend credentials are unavailable");
        }
        return result;
    }

}
