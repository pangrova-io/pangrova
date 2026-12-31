package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.security.api.secret.SecretResolver;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;

/** One authorized storage scope and one aggregate read budget for the original Iceberg metadata. */
record MetaIcebergOriginals(String directory, ObjectLocation route, CoordinatorMetaCatalogAuthority.Access access,
        MetadataReceipt metadata) {
    static MetaIcebergOriginals open(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access, Input input) {
        return open(properties, secrets, access, input.table().location(),
                new MetadataReceipt(input.table().metadataLocation(), input.metadata(), input.metadataSha256()));
    }

    static MetaIcebergOriginals open(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access, String root, MetadataReceipt receipt) {
        String scheme = StorageObjectScope.requireRemoteProvider(root).name().toLowerCase(java.util.Locale.ROOT);
        String directory = StorageObjectScope.directory(scheme, properties.get("warehouse"), root);
        StorageObjectScope.object(scheme, directory + "metadata", receipt.uri());
        access.requireLive();
        var route = CatalogMetadataLocation.managedIceberg(properties, secrets, access.tenant(), root,
                ExactSourceReadContract.ICEBERG_REVISION_PROFILE, false);
        requireReceipt(directory, route, receipt);
        return new MetaIcebergOriginals(directory, route, access, receipt);
    }

    static void requireReceipt(String directory, ObjectLocation route, MetadataReceipt receipt) {
        var provider = route.profile().type();
        String relative = route.requireRevisionPath(provider, receipt.revision());
        if (!receipt.uri().equals(directory + relative)) {
            throw new CatalogBackendException("Managed Iceberg receipt differs from the selected object");
        }
    }

    /** One uploader on either enrolled provider: reserve, fresh START, exact ACK, verify; never latest HEAD. */
    static MetadataObject createOrdinary(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access, String root, String uri, byte[] bytes,
            java.util.function.Function<org.pangrova.metastore.client.TransferTarget,
                    org.pangrova.metastore.client.OrdinaryIcebergSeedClient.Intent> authorize,
            java.time.Instant deadline, Runnable requireCurrent) {
        String scheme = StorageObjectScope.requireRemoteProvider(root).name().toLowerCase(java.util.Locale.ROOT);
        String directory = StorageObjectScope.directory(scheme, properties.get("warehouse"), root);
        StorageObjectScope.object(scheme, directory + "metadata", uri);
        requireCurrent.run();
        var route = CatalogMetadataLocation.managedIceberg(properties, secrets, access.tenant(), root,
                ExactSourceReadContract.ICEBERG_REVISION_PROFILE, true);
        try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
            var objects = new MetaSourceObjects(route, providers);
            var draft = objects.prepare(uri.substring(directory.length()), bytes,
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(bytes),
                    Math.toIntExact(ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES));
            var seed = authorize.apply(new org.pangrova.metastore.client.TransferTarget(draft.target(), draft.digest()));
            requireCurrent.run();
            var client = access.runtime().icebergSeeds();
            MetaSourceObjects.committed(client.reserve(seed, deadline, access.workflow()));
            var verified = objects.transferVerified(draft, seed, client, deadline, access.workflow(), requireCurrent);
            var receipt = new MetadataReceipt(uri, verified.original(), draft.digest());
            requireReceipt(directory, route, receipt);
            return new MetadataObject(receipt, bytes);
        } catch (IOException failure) {
            throw new CatalogBackendException("Ordinary Iceberg original transfer was not verified", failure);
        }
    }

    /** Observe only a fresh SDK output before publication. Previously committed parents always use exact receipts. */
    static MetadataObject capture(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access, String root, String uri) {
        String scheme = StorageObjectScope.requireRemoteProvider(root).name().toLowerCase(java.util.Locale.ROOT);
        var directory = StorageObjectScope.directory(scheme, properties.get("warehouse"), root);
        StorageObjectScope.object(scheme, directory + "metadata", uri);
        var relative = uri.substring(directory.length());
        access.requireLive();
        var route = CatalogMetadataLocation.managedIceberg(properties, secrets, access.tenant(), root,
                ExactSourceReadContract.ICEBERG_REVISION_PROFILE, true);
        access.requireLive();
        try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
            var accessor = providers.accessor(route.profile());
            var revision = accessor.headExactVersion(route, relative);
            if (!relative.equals(route.requireRevisionPath(route.profile().type(), revision))
                    || revision.sizeBytes() <= 0
                    || revision.sizeBytes() > ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES) {
                throw new CatalogBackendException("Invalid new Iceberg metadata identity or size");
            }
            var bytes = new java.io.ByteArrayOutputStream(Math.toIntExact(revision.sizeBytes()));
            var sha = ExactObjectRangeTransfer.streamRevisionTo(accessor, route, revision,
                    ExactObjectRangeTransfer.MAX_RANGE_BYTES, bytes, ignored -> access.requireLive(),
                    ignored -> access.requireLive(), access::requireLive);
            access.requireLive();
            return new MetadataObject(new MetadataReceipt(uri, revision, sha), bytes.toByteArray());
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot verify new Iceberg metadata", failure);
        }
    }

    static ManagedIcebergDeclaration decoder() {
        var declarations = ServiceLoader.load(ManagedIcebergDeclaration.class).stream().limit(2).toList();
        if (declarations.size() != 1) {
            throw new CatalogBackendException("A unique managed Iceberg declaration provider is required");
        }
        return declarations.get(0).get();
    }

    MetadataObject primary() {
        return read(List.of(metadata)).get(0);
    }

    MetadataObject data(MetadataReceipt receipt, long maxBytes) {
        if (receipt == null || maxBytes <= 0 || receipt.revision().sizeBytes() <= 0
                || receipt.revision().sizeBytes() > maxBytes || receipt.revision().sizeBytes() > 128L * 1024 * 1024) {
            throw new CatalogBackendException("Original Iceberg data exceeds its bounded read");
        }
        requireReceipt(directory, route, receipt);
        access.requireLive();
        var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("iceberg-data-read");
        try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
            var accessor = providers.accessor(route.profile());
            var bytes = ExactObjectRangeTransfer.readVerifiedReservedWhole(accessor, route,
                    receipt.revision(), receipt.sha256(), receipt.revision().sizeBytes(),
                    size -> {
                        if (size != receipt.revision().sizeBytes()) {
                            throw new CatalogBackendException("Unexpected Iceberg data size");
                        }
                    }, () -> Duration.ofNanos(access.workflow().remainingNanos()),
                    cancellation, access::requireLive);
            access.requireLive();
            return new MetadataObject(receipt, bytes);
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot read the original Iceberg data", failure);
        } finally {
            cancellation.shutdownNow();
        }
    }

    List<MetadataObject> read(List<MetadataReceipt> receipts) {
        long remaining = ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES;
        for (var receipt : receipts) {
            requireReceipt(directory, route, receipt);
            if (receipt.revision().sizeBytes() > remaining) {
                throw new CatalogBackendException("Managed Iceberg metadata exceeds the read budget");
            }
            remaining -= receipt.revision().sizeBytes();
        }
        access.requireLive();
        var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("iceberg-metadata-read");
        try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
            var accessor = providers.accessor(route.profile());
            var originals = new ArrayList<MetadataObject>();
            for (var receipt : receipts) {
                var bytes = ExactObjectRangeTransfer.readVerifiedReservedWhole(accessor, route,
                        receipt.revision(), receipt.sha256(), receipt.revision().sizeBytes(),
                        size -> {
                            if (size != receipt.revision().sizeBytes()) {
                                throw new CatalogBackendException("Unexpected Iceberg metadata size");
                            }
                        }, () -> Duration.ofNanos(access.workflow().remainingNanos()),
                        cancellation, access::requireLive);
                originals.add(new MetadataObject(receipt, bytes));
            }
            access.requireLive();
            return List.copyOf(originals);
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot read the original Iceberg metadata", failure);
        } finally {
            cancellation.shutdownNow();
        }
    }
}
