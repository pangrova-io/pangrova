package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.ServiceLoader;
import java.util.stream.Collectors;

/** Binds a declaration from one current Meta cut and the original versioned bytes, never from the latest URI. */
record MetaIcebergPlanningRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets)
        implements MetaPlanningCatalog.Read {
    @Override
    public Optional<Selection> select(ConnectorSession session, QualifiedTableName table,
            OptionalLong snapshot, CatalogSnapshot catalog, CoordinatorMetaCatalogAuthority.Access access) {
        var target = new IcebergInputReader.Target(access.tenant(), session.getUser(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), table.schema(), table.table());
        var selected = access.runtime().managedIcebergCatalogAuthority().inputs().read(target, Optional.empty(),
                Optional.empty(), Optional.empty(), access.deadline(), access.workflow());
        if (!(selected instanceof Input input)
                || snapshot.isPresent() && snapshot.getAsLong() != input.snapshot().snapshotId()) {
            throw new AccessDeniedException("Managed Iceberg snapshot is unavailable to this subject");
        }
        var descriptor = projection.getCatalogDescriptor(catalog.name()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(() ->
                        new CatalogBackendException("The managed Iceberg deployment changed"));
        var fields = input.columns().stream().collect(Collectors.toUnmodifiableMap(
                IcebergInputReader.Column::id, IcebergInputReader.Column::name));
        var declarations = ServiceLoader.load(ManagedIcebergDeclaration.class).stream().limit(2).toList();
        if (declarations.size() != 1) {
            throw new CatalogBackendException("A unique managed Iceberg declaration provider is required");
        }
        var metadata = original(descriptor.properties(), access, input);
        var declaration = declarations.get(0).get().bind(new SchemaTableName(table.schema(), table.table()),
                input.uuid(), input.table().location(), input.snapshot().snapshotId(), fields, metadata);
        access.requireLive();
        var deployment = new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision());
        var proof = new SelectedTableRead(access.tenant(), session.getUser(), access.revision(), deployment, table,
                declaration.schemaIdentity().orElseThrow().tableIdentity(), input.snapshot().headRevision(),
                input.snapshot().snapshotId(), input.snapshot().headSha256(), metadata.receipt());
        return Optional.of(new Selection(declaration, proof));
    }

    private MetadataObject original(Map<String, String> properties, CoordinatorMetaCatalogAuthority.Access access,
            Input input) {
        String warehouse = properties.get("warehouse");
        var type = StorageObjectScope.requireRemoteProvider(warehouse);
        String scheme = type == StorageType.S3 ? "s3" : "oss";
        String uri = input.table().metadataLocation();
        StorageObjectScope.directory(scheme, warehouse, input.table().location());
        StorageObjectScope.object(scheme, input.table().location(), uri);
        var receipt = new MetadataReceipt(uri, input.metadata(), input.metadataSha256());
        var route = type == StorageType.S3
                ? CatalogMetadataLocation.s3(properties, secrets, access.tenant(), warehouse, "managed-iceberg")
                : CatalogMetadataLocation.oss(properties, secrets, access.tenant(), warehouse, "managed-iceberg");
        route.requireRevisionPath(type, input.metadata());
        access.requireLive();
        var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("iceberg-metadata-read");
        try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
            var bytes = ExactObjectRangeTransfer.readVerifiedReservedWhole(providers.accessor(route.profile()), route,
                    input.metadata(), input.metadataSha256(), ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES,
                    size -> {
                        if (size != receipt.revision().sizeBytes()) {
                            throw new CatalogBackendException("Unexpected Iceberg metadata size");
                        }
                    }, () -> Duration.ofNanos(access.workflow().remainingNanos()), cancellation, access::requireLive);
            return new MetadataObject(receipt, bytes);
        } catch (IOException failure) {
            throw new CatalogBackendException("Cannot read the original Iceberg metadata", failure);
        } finally {
            cancellation.shutdownNow();
        }
    }
}
