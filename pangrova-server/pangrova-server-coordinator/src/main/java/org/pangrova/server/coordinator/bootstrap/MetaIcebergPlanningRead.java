package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.planner.metadata.catalog.PlanningCatalog.Selection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.IcebergInputReader.Input;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;

/** Binds a declaration from one current Meta cut and the original versioned bytes, never from the latest URI. */
record MetaIcebergPlanningRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets,
        Optional<EmptyPlanning> emptyPlanning, Optional<MetaOrdinaryDatasetSnapshots> datasetSnapshots) implements MetaPlanningCatalog.Read {
    @FunctionalInterface
    interface EmptyPlanning {
        Optional<Selection> select(ConnectorSession session, QualifiedTableName table, CatalogSnapshot catalog,
                CoordinatorMetaCatalogAuthority.Access access);
    }

    MetaIcebergPlanningRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets) {
        this(projection,secrets,Optional.empty(), Optional.empty());
    }
    MetaIcebergPlanningRead(MetaCatalogDeploymentProjection projection, SecretResolver secrets,
            Optional<EmptyPlanning> emptyPlanning) {
        this(projection, secrets, emptyPlanning, Optional.empty());
    }

    @Override
    public Optional<Selection> select(ConnectorSession session, QualifiedTableName table,
            OptionalLong snapshot, CatalogSnapshot catalog, CoordinatorMetaCatalogAuthority.Access access) {
        var target = new IcebergInputReader.Target(access.tenant(), session.getUser(), access.revision(),
                catalog.name(), catalog.incarnationId(), catalog.revision(), table.schema(), table.table());
        var pinned = snapshot.isPresent() && datasetSnapshots.isPresent()
                ? datasetSnapshots.orElseThrow().select(session, table, snapshot.getAsLong(), target, access)
                : Optional.<MetaOrdinaryDatasetSnapshots.Selected>empty();
        var selected = pinned.isPresent() ? pinned.orElseThrow().input()
                : access.runtime().managedIcebergCatalogAuthority().inputs().read(target, Optional.empty(),
                        Optional.empty(), Optional.empty(), access.deadline(), access.workflow());
        if (selected instanceof IcebergInputReader.Unavailable && snapshot.isEmpty() && emptyPlanning.isPresent()) {
            var empty=emptyPlanning.orElseThrow().select(session,table,catalog,access);
            if (empty.isPresent()) return empty;
        }
        if (!(selected instanceof Input input)
                || snapshot.isPresent() && snapshot.getAsLong() != input.snapshot().snapshotId()) {
            throw new AccessDeniedException("Managed Iceberg snapshot is unavailable to this subject");
        }
        var selectedDeclaration = declaration(table, catalog, access, input);
        var declaration = selectedDeclaration.selection();
        access.requireLive();
        var deployment = new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision());
        var proof = new SelectedTableRead(access.tenant(), session.getUser(), access.revision(), deployment, table,
                declaration.schemaIdentity().orElseThrow().tableIdentity(), input.snapshot().headRevision(),
                input.snapshot().snapshotId(), input.snapshot().headSha256(), selectedDeclaration.original().receipt(),
                pinned.map(MetaOrdinaryDatasetSnapshots.Selected::pin));
        return Optional.of(new Selection(declaration, proof));
    }

    record Declaration(ConnectorReadSelection selection, MetadataObject original) {}

    Declaration declaration(QualifiedTableName table, CatalogSnapshot catalog,
            CoordinatorMetaCatalogAuthority.Access access, Input input) {
        var descriptor = projection.getCatalogDescriptor(catalog.name()).filter(catalog::matches)
                .filter(MetaCatalogDeploymentProjection::managedIceberg).orElseThrow(() ->
                        new CatalogBackendException("The managed Iceberg deployment changed"));
        var fields = input.columns().stream().collect(Collectors.toUnmodifiableMap(
                IcebergInputReader.Column::id, IcebergInputReader.Column::name));
        var metadata = MetaIcebergOriginals.open(descriptor.properties(), secrets, access, input).primary();
        var name=new SchemaTableName(table.schema(), table.table());
        var decoder=MetaIcebergOriginals.decoder();
        var declaration = input.snapshot().emptyDeclarationProof().isPresent()
                ? decoder.bindEmptyDeclaration(name,input.uuid(),input.table().location(),fields,metadata)
                : decoder.bind(name,input.uuid(),input.table().location(),input.snapshot().snapshotId(),fields,metadata);
        return new Declaration(declaration, metadata);
    }
}
