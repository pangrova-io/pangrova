package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.ManagedTableCatalogAuthority;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.metadata.NativeDatasetControlClient;
import org.pangrova.coordinator.metadata.OrdinaryPublicationStorage;
import org.pangrova.coordinator.metadata.WorkerNativeDatasetControl;
import org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.protocol.catalog.PaimonAcceptedSnapshotPlacementSource;
import org.pangrova.protocol.catalog.PaimonOssLogicalReadSource;
import org.pangrova.protocol.catalog.StageFileSnapshotAuthority;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.LanceDeclarationClient.Name;
import org.pangrova.metastore.client.LanceDeclarationClient.Observed;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** The same Meta runtime owns the serving deployment, task custody and stage receipts. */
final class MetaNativeDatasetAuthorities {
    private final CoordinatorMetaRuntime runtime;
    private final MetaCatalogDeploymentProjection projection;
    private final MetaLanceOrdinarySlots files;
    private final MetaRealtimeEventStages events;
    private final Supplier<OptionalLong> maintenance;
    private final Optional<CoordinatorMetaCatalogAuthority> authority;
    private final Supplier<MetaIcebergServingReads> iceberg;

    MetaNativeDatasetAuthorities(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection catalogs,
            Supplier<OptionalLong> maintenance) {
        this(runtime, catalogs, maintenance, null, () -> {
            throw new CatalogBackendException("The admitted Iceberg read owner is unavailable");
        });
    }

    MetaNativeDatasetAuthorities(CoordinatorMetaRuntime runtime, MetaCatalogDeploymentProjection catalogs,
            Supplier<OptionalLong> maintenance, CoordinatorMetaCatalogAuthority authority,
            Supplier<MetaIcebergServingReads> iceberg) {
        this.iceberg = Objects.requireNonNull(iceberg);
        this.runtime = Objects.requireNonNull(runtime);
        this.projection = Objects.requireNonNull(catalogs);
        files = new MetaLanceOrdinarySlots(runtime, catalogs);
        this.maintenance = Objects.requireNonNull(maintenance);
        events = new MetaRealtimeEventStages(runtime, maintenance);
        this.authority = Optional.ofNullable(authority);
    }

    long executionAuthorityEpoch() {
        return runtime.executionAuthorityEpoch();
    }

    /** Native read placement installed by the independently trusted release owners. */
    record EligibleReads(Predicate<PaimonOssLogicalReadSource> logicalRoot,
                         Predicate<PaimonAcceptedSnapshotPlacementSource> history,
                         Predicate<RetainedIcebergSnapshot> equality,
                         Predicate<RetainedIcebergSnapshot> mixed) {}

    private Optional<CatalogDescriptor> descriptorDuringInstall(String name) {
        var published = projection.getCatalogDescriptor(name);
        return published.isPresent() ? published : projection.getPreparedCatalogDescriptor(name);
    }

    /** One exact currently published Meta deployment; no archived catalog declaration is accepted. */
    private CatalogDescriptor requireDeployment(SourceCatalogDeployment deployment) {
        var descriptor = descriptorDuringInstall(deployment.catalog())
                .filter(value -> deployment.incarnation().equals(value.incarnationId())
                        && deployment.revision() == value.revision())
                .orElseThrow(() -> new CatalogBackendException("Meta source deployment is unavailable"));
        if (descriptor.deploymentUse() != org.pangrova.metadata.api.enums.CatalogDeploymentUse.SERVING
                || !MetaCatalogDeploymentProjection.supportsNameListing(descriptor)) {
            throw new CatalogBackendException("Meta source deployment is not a managed serving catalog");
        }
        return descriptor;
    }

    /** Connector-boundary source authority exists only for the currently installed managed deployment. */
    Optional<ManagedSourceCatalog> sourceCatalog(CatalogDescriptor descriptor, EligibleReads eligible) {
        if (!descriptorDuringInstall(descriptor.name()).filter(descriptor::equals).isPresent()
                || !MetaCatalogDeploymentProjection.supportsNameListing(descriptor)
                || descriptor.properties().containsKey("external_read_root")) {
            return Optional.empty();
        }
        return Optional.of(servingCatalog(descriptor, eligible));
    }

    ManagedSourceCatalog catalog(SourceCatalogDeployment deployment, EligibleReads eligible) {
        return servingCatalog(requireDeployment(deployment), eligible);
    }

    private ManagedSourceCatalog servingCatalog(CatalogDescriptor descriptor, EligibleReads eligible) {
        if (MetaCatalogDeploymentProjection.managedIceberg(descriptor)) {
            return new MetaSelectedIcebergCatalog(descriptor, eligible, projection,
                    authority.orElseThrow(() -> new CatalogBackendException("Missing Iceberg catalog authority")),
                    iceberg);
        }
        return new MetaNativeSourceCatalog(descriptor, eligible, new MetaStageFileAuthority(runtime, descriptor),
                runtime, projection, authority.orElse(null));
    }

    StageFileSnapshotAuthority stageFiles(SourceCatalogDeployment deployment) {
        return new MetaStageFileAuthority(runtime, requireDeployment(deployment));
    }

    LanceOrdinaryFileAuthority ordinaryFiles(SourceCatalogDeployment deployment) {
        requireDeployment(deployment);
        return new MetaLanceOrdinaryFileAuthority(files, runtime);
    }

    NativeDatasetControlPlane controlPlane(CatalogDescriptor descriptor,
            WorkerNativeDatasetControl.Dependencies dependencies, NativeDatasetControlClient client,
            Optional<WorkerRealtimeEventPublisher> realtimeEvents) {
        descriptorDuringInstall(descriptor.name()).filter(descriptor::equals)
                .orElseThrow(() -> new CatalogBackendException("Meta Native control catalog is unavailable"));
        return new MetaNativeDatasetControl(descriptor, dependencies, client, realtimeEvents);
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
