package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.enums.ExactObjectReclaimObservation;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.security.api.secret.SecretResolver;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

/** One original metadata version from a signed private refresh retirement plan. */
final class MetaMaterializationReclaim implements AutoCloseable {
    private final ObjectLocation route;
    private final MetadataReceipt original;
    private final ObjectStoreAccessorProvider provider;
    private final AtomicBoolean readOnly = new AtomicBoolean();

    private MetaMaterializationReclaim(ObjectLocation route, MetadataReceipt original) {
        this.route = route;
        this.original = original;
        provider = ObjectStoreProviders.openExplicit(route.profile());
    }

    static MetaMaterializationReclaim open(Map<String, String> properties, SecretResolver secrets, String tenant,
            String execution, MetadataReceipt original) {
        if (tenant.isBlank() || execution.isBlank()
                || original.revision().sizeBytes() > ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
            throw new IllegalArgumentException("Invalid materialization retirement identity or size");
        }
        var root = MetaRefreshStorage.root(properties, tenant, execution);
        var directory = StorageObjectScope.directory("s3", properties.get("warehouse"), root);
        StorageObjectScope.object("s3", directory + "metadata", original.uri());
        var route = CatalogMetadataLocation.s3(properties, secrets, tenant, root,
                ExactSourceReadContract.ICEBERG_REVISION_PROFILE);
        MetaIcebergOriginals.requireReceipt(directory, route, original);
        return new MetaMaterializationReclaim(route, original);
    }

    /** Only the owner of a fresh ENTERED transition may call this once. */
    ExactObjectReclaimEvidence reclaim(Runnable requireCurrent) throws IOException {
        if (!readOnly.compareAndSet(false, true)) {
            throw new IllegalStateException("An unresolved materialization retirement can only be observed");
        }
        requireCurrent.run();
        var evidence = provider.accessor(route.profile()).reclaimRevisionWithEvidence(
                route, original.revision(), original.sha256(), requireCurrent);
        requireCurrent.run();
        return checked(evidence);
    }

    /** Recovery has no mutation right, even if the exact version is still present. */
    Optional<ExactObjectReclaimEvidence> observe(Runnable requireCurrent) throws IOException {
        readOnly.set(true);
        requireCurrent.run();
        var result = provider.accessor(route.profile()).observeRevisionAbsence(
                route, original.revision(), original.sha256(), requireCurrent);
        requireCurrent.run();
        if (result.isEmpty()) return Optional.empty();
        var evidence = checked(result.orElseThrow());
        if (evidence.observation() != ExactObjectReclaimObservation.ALREADY_ABSENT) {
            throw new IOException("Invalid read-only materialization absence proof");
        }
        return Optional.of(evidence);
    }

    private ExactObjectReclaimEvidence checked(ExactObjectReclaimEvidence evidence) throws IOException {
        if (!original.revision().equals(evidence.revision()) || !original.sha256().equals(evidence.checksumSha256())) {
            throw new IOException("Materialization absence proof differs from the signed version");
        }
        return evidence;
    }

    @Override
    public void close() {
        provider.close();
    }
}
