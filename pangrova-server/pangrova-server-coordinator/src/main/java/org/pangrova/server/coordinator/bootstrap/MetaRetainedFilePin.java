package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.metastore.client.LanceScalarRead;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;

import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;

/** A FILE policy pass may select its one original field. It cannot issue an ordinary scalar scan. */
final class MetaRetainedFilePin implements SelectedTableRead.RetainedFilePin, ConnectorTableHandle {
    private final ConnectorQueryAuthority owner;
    private final MetaProtectedLanceRead issuer;
    private final String acceptance;
    private final LanceScalarRead.Ordinary original;
    private final String column;
    private final ConnectorReadSelection binding;
    private final SelectedTableRead read;

    MetaRetainedFilePin(Access access, QualifiedTableName key, SourceCatalogDeployment deployment,
            ConnectorQueryAuthority owner, MetaProtectedLanceRead issuer, String acceptance,
            LanceScalarRead.Ordinary original, String column, ConnectorReadSelection declaration) {
        this.owner = owner;
        this.issuer = issuer;
        this.acceptance = acceptance;
        this.original = original;
        this.column = column;
        var source = original.source();
        var identity = new TableIdentity("LANCE", source.tableId(), source.datasetUri(), original.schemaSha256());
        if (!declaration.handle().tableIdentity().filter(identity::equals).isPresent()
                || declaration.snapshotId().orElseThrow() != original.version()
                || declaration.declaration().requireExactDeclaration().fileColumns().stream().noneMatch(
                        field -> column.equals(field.columnName()) && field.storage()
                                == org.pangrova.connector.api.enums.FileColumnStorageMode.MANAGED)) {
            throw new SecurityException("Changed FILE declaration");
        }
        var receipt = original.manifest();
        this.read = new SelectedTableRead(access.tenant(), access.principal(), access.revision(), deployment, key,
                identity, original.headRevision(), original.version(), original.fingerprint(),
                new MetadataReceipt(receipt.uri(), receipt.revision(), receipt.sha256()), Optional.of(this));
        this.binding = declaration.withHandle(this);
    }

    @Override public String queryId() { return owner.queryId(); }
    @Override public String column() { return column; }
    @Override public Optional<TableIdentity> tableIdentity() { return Optional.of(read.identity()); }
    ConnectorReadSelection binding() { return binding; }

    PlanningCatalog.Selection select(Access access, ConnectorQueryAuthority query, QualifiedTableName key,
            OptionalLong snapshot, ConnectorReadSelection selected) {
        if (query != owner || !read.name().equals(key) || !snapshot.equals(binding.snapshotId()) || selected != binding) {
            throw new SecurityException("Changed FILE policy selection");
        }
        require(access, read);
        return new PlanningCatalog.Selection(binding, read);
    }

    Set<String> require(Access access, SelectedTableRead evidence) {
        if (evidence != read || owner.isClosed() || !access.tenant().equals(read.tenant())
                || !access.principal().equals(read.principal()) || access.revision() != read.authorizationRevision()) {
            throw new SecurityException("Changed FILE read authority");
        }
        var catalog = access.catalog(read.name().catalog()).orElseThrow();
        var deployment = new SourceCatalogDeployment(catalog.name(), catalog.incarnationId(), catalog.revision());
        if (!read.deployment().equals(deployment) || !original.equals(issuer.ordinary.decision(
                access, read.name(), read.snapshot(), catalog, owner, acceptance))) {
            throw new SecurityException("FILE authorization or publication changed");
        }
        access.requireLive();
        return Set.of(column);
    }
}
