package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.StorageType;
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
record MetaIcebergOriginals(ObjectLocation route, CoordinatorMetaCatalogAuthority.Access access,
        MetadataReceipt metadata) {
    static MetaIcebergOriginals open(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access, Input input) {
        return open(properties, secrets, access, input.table().location(),
                new MetadataReceipt(input.table().metadataLocation(), input.metadata(), input.metadataSha256()));
    }

    static MetaIcebergOriginals open(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access, String root, MetadataReceipt receipt) {
        StorageObjectScope.directory("s3", properties.get("warehouse"), root);
        StorageObjectScope.object("s3", root + "/metadata", receipt.uri());
        var route = CatalogMetadataLocation.s3(properties, secrets, access.tenant(), root,
                ExactSourceReadContract.ICEBERG_REVISION_PROFILE);
        route.requireRevisionPath(StorageType.S3, receipt.revision());
        return new MetaIcebergOriginals(route, access, receipt);
    }

    /** Observe only a fresh SDK output before publication. Previously committed parents always use exact receipts. */
    static MetadataObject capture(Map<String, String> properties, SecretResolver secrets,
            CoordinatorMetaCatalogAuthority.Access access, String root, String uri) {
        var directory = StorageObjectScope.directory("s3", properties.get("warehouse"), root);
        StorageObjectScope.object("s3", directory + "metadata", uri);
        var relative = uri.substring(directory.length());
        var route = CatalogMetadataLocation.s3(properties, secrets, access.tenant(), root,
                ExactSourceReadContract.ICEBERG_REVISION_PROFILE);
        access.requireLive();
        try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
            var accessor = providers.accessor(route.profile());
            var revision = accessor.headExactVersion(route, relative);
            if (!relative.equals(route.requireRevisionPath(StorageType.S3, revision))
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

    List<MetadataObject> read(List<MetadataReceipt> receipts) {
        long remaining = ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES;
        for (var receipt : receipts) {
            route.requireRevisionPath(StorageType.S3, receipt.revision());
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
