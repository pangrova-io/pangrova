package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.EmptySelectedRead;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metastore.client.IcebergInputReader;
import org.pangrova.metastore.client.SourceCatalogIntentCodec.DdlOwner;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.security.api.secret.SecretResolver;

import java.util.Optional;

/** Opaque original foreground owner + verified empty declaration; no native scan or file grant. */
final class MetaIcebergEmptyRead implements EmptySelectedRead {
    private final ConnectorQueryAuthority lifetime;
    private final DdlOwner owner;
    private final String acceptance;
    private final IcebergInputReader.Target target;
    private final IcebergInputReader.Input original;
    private final QualifiedTableName name;
    private final ConnectorReadSelection binding;
    private final MetaIcebergPlanningRead reader;
    private final CoordinatorMetaCatalogAuthority.Access originalAccess;

    private MetaIcebergEmptyRead(ConnectorQueryAuthority lifetime,DdlOwner owner,String acceptance,
            IcebergInputReader.Target target,IcebergInputReader.Input original,QualifiedTableName name,
            ConnectorReadSelection binding,MetaIcebergPlanningRead reader,CoordinatorMetaCatalogAuthority.Access access) {
        this.lifetime=lifetime;
        this.owner=owner;
        this.acceptance=acceptance;
        this.target=target;
        this.original=original;
        this.name=name;
        this.binding=binding;
        this.reader=reader;
        this.originalAccess=access;
        if (lifetime.isClosed() || !lifetime.queryId().equals(owner.anchor().executionId())) throw denied();
        requireBinding(binding);
    }

    static Optional<MetaIcebergEmptyRead> select(ConnectorQueryAuthority lifetime,DdlOwner owner,String acceptance,
            QualifiedTableName name,CatalogSnapshot catalog,CoordinatorMetaCatalogAuthority.Access access,
            MetaCatalogDeploymentProjection projection,SecretResolver secrets) {
        var target=new IcebergInputReader.Target(access.tenant(),access.principal(),access.revision(),
                catalog.name(),catalog.incarnationId(),catalog.revision(),name.schema(),name.table());
        var inputs=access.runtime().managedIcebergCatalogAuthority().inputs();
        var result=inputs.readEmptyDeclaration(target,Optional.empty(),Optional.empty(),owner,acceptance,
                access.deadline(),access.workflow());
        if (!(result instanceof IcebergInputReader.Input original)) return Optional.empty();
        var reader=new MetaIcebergPlanningRead(projection,secrets);
        var binding=reader.declaration(name,catalog,access,original).selection();
        return Optional.of(new MetaIcebergEmptyRead(lifetime,owner,acceptance,target,original,name,binding,reader,access));
    }

    @Override public String tenant() { return target.tenant(); }
    @Override public String principal() { return target.principal(); }
    @Override public long authorizationRevision() { return target.authorizationRevision(); }
    @Override public QualifiedTableName name() { return name; }
    @Override public SourceCatalogDeployment deployment() {
        return new SourceCatalogDeployment(target.catalog(),target.incarnation(),target.catalogRevision());
    }
    @Override public TableIdentity identity() { return binding.schemaIdentity().orElseThrow().tableIdentity(); }

    ConnectorReadSelection binding() { return binding; }
    IcebergInputReader.Target target() { return target; }
    IcebergInputReader.Input original() { return original; }
    ConnectorReadSelection recheckOriginal(ConnectorQueryAuthority owner) { return recheck(originalAccess,owner); }


    @Override public void requireBinding(ConnectorReadSelection selected) {
        if (!binding.equals(selected) || selected.state()!=ReadSnapshotState.EMPTY || selected.snapshotId().isPresent()
                || selected.physicalOwner().isPresent() || selected.statistics().rowCount()!=0
                || selected.statistics().dataSize()!=0 || selected.statistics().sourceWorkUnits()!=0
                || original.snapshot().emptyDeclarationProof().isEmpty()
                || !identity().formatTableUuid().equals(original.uuid().toString())
                || !identity().location().equals(original.table().location())) throw denied();
    }

    ConnectorReadSelection recheck(CoordinatorMetaCatalogAuthority.Access access,ConnectorQueryAuthority ownerLifetime) {
        if (ownerLifetime!=lifetime || lifetime.isClosed()
                || !tenant().equals(access.tenant()) || !principal().equals(access.principal())
                || authorizationRevision()!=access.revision()) throw denied();
        access.requireLive();
        var catalog=access.catalog(name.catalog()).orElseThrow(MetaIcebergEmptyRead::denied);
        if (!catalog.incarnationId().equals(target.incarnation()) || catalog.revision()!=target.catalogRevision()) throw denied();
        var selected=access.runtime().managedIcebergCatalogAuthority().inputs().readEmptyDeclaration(target,
                Optional.of(original.uuid()),Optional.of(original.snapshot()),owner,acceptance,access.deadline(),access.workflow());
        if (!(selected instanceof IcebergInputReader.Input current) || !original.uuid().equals(current.uuid())
                || !original.table().equals(current.table()) || !original.snapshot().equals(current.snapshot())
                || !original.metadata().equals(current.metadata()) || !original.metadataSha256().equals(current.metadataSha256())
                || !original.columns().equals(current.columns()) || original.tagRevision()!=current.tagRevision()) throw denied();
        var exact=reader.declaration(name,catalog,access,current).selection();
        requireBinding(exact);
        access.requireLive();
        return binding;
    }

    private static SecurityException denied() {
        return new SecurityException("Original empty Iceberg source differs from the accepted query and exact CREATE");
    }
}
