package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceDeclarationClient.Name;
import org.pangrova.metastore.client.LanceDeclarationClient.Observed;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

/** The same Meta runtime owns the serving deployment, task custody and stage receipts. */
final class MetaNativeDatasetAuthorities {
    private final CoordinatorMetaRuntime runtime;
    private final MetaCatalogDeploymentProjection projection;
    private final MetaLanceOrdinarySlots files;
    private final MetaRealtimeEventStages events;
    private final Supplier<OptionalLong> maintenance;

    MetaNativeDatasetAuthorities(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection catalogs,
            Supplier<OptionalLong> maintenance) {
        this.runtime = Objects.requireNonNull(runtime);
        this.projection = Objects.requireNonNull(catalogs);
        files = new MetaLanceOrdinarySlots(runtime, catalogs);
        this.maintenance = Objects.requireNonNull(maintenance);
        events = new MetaRealtimeEventStages(runtime, maintenance);
    }

    /** A deployment handle alone never authorizes an original Lance read or INSERT. */
    static Observed lanceHead(Access access, MetaCatalogDeploymentProjection projection,
            CatalogDescriptor descriptor, QualifiedTableName table, String principal) {
        var tenant = access.tenant();
        if (!principal.equals(access.principal()) || !table.catalog().equals(descriptor.name())
                || !"lance".equals(descriptor.provider())) {
            throw new SecurityException("Lance principal or deployment changed");
        }
        var selected = access.catalog(table.catalog()).filter(c -> c.matches(descriptor)).orElseThrow();
        projection.requireCurrent(tenant, List.of(selected));
        var runtime = access.runtime();
        var name = new Name(tenant, principal, access.revision(), descriptor.name(),
                descriptor.incarnationId(), descriptor.revision(), table.schema(), table.table());
        var deadline = access.deadline();
        var row = runtime.sourcePublicationAuthority().lanceDeclarations().read(
                runtime.sourceActor(deadline), name, deadline, access.workflow());
        if (!row.storageScope().equals(OrdinaryPublicationStorage.declarationScope(descriptor, row.uri()))) {
            throw new SecurityException("Lance requires the original storage deployment");
        }
        projection.requireCurrent(tenant, List.of(selected));
        access.requireLive();
        return row;
    }

    MetaLanceMaintenanceSource maintenance(CatalogDescriptor descriptor,
            org.pangrova.connector.runtime.lifecycle.ConnectorServiceAccess inventory, MetaCompactionStages stages) {
        return new MetaLanceMaintenanceSource(runtime, projection, descriptor, inventory, stages);
    }

    MetaLanceOrdinarySlots files() {
        return files;
    }

    MetaRealtimeEventPublication eventPublication() {
        return new MetaRealtimeEventPublication(runtime, maintenance);
    }

    MetaRealtimeEventStages events() {
        return events;
    }

    /** External SDK catalogs and retained declarations cannot receive the managed DDL port. */
    Optional<ManagedTableCatalogAuthority> tables(CatalogDescriptor descriptor) {
        if (!MetaCatalogDeploymentProjection.managedIceberg(descriptor)) return Optional.empty();
        return Optional.of(new CoordinatorMetaIcebergCatalogAuthority(runtime, descriptor));
    }
}
