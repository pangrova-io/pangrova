package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.IcebergInitialWriteSeed;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.RetainedIcebergSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metastore.client.ManagedIcebergCatalogAuthorityClient;
import org.pangrova.server.coordinator.bootstrap.CoordinatorMetaCatalogAuthority.Access;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.function.Supplier;

/** Selected connector reads use the admitted query, its current catalog revision and one ACL cut. */
final class MetaSelectedIcebergCatalog extends MetaNativeSourceCatalog implements ManagedSourceCatalog.SelectedNative {
    private final CatalogDescriptor descriptor;
    private final MetaCatalogDeploymentProjection projection;
    private final CoordinatorMetaCatalogAuthority authority;
    private final Supplier<MetaIcebergServingReads> reads;

    MetaSelectedIcebergCatalog(CatalogDescriptor descriptor, MetaNativeDatasetAuthorities.EligibleReads eligible,
            MetaCatalogDeploymentProjection projection, CoordinatorMetaCatalogAuthority authority,
            Supplier<MetaIcebergServingReads> reads) {
        super(descriptor, eligible, new MetaStageFileAuthority());
        if (!MetaCatalogDeploymentProjection.managedIceberg(descriptor)
                || descriptor.properties().containsKey("external_read_root")) {
            throw new SecurityException("Iceberg selection requires a managed serving deployment");
        }
        this.descriptor = descriptor;
        this.projection = Objects.requireNonNull(projection);
        this.authority = Objects.requireNonNull(authority);
        this.reads = Objects.requireNonNull(reads);
    }

    @Override public SourceCatalogDeclaration selectedDeclaration() {
        return descriptor.sourceDeclaration();
    }

    @Override public Optional<IcebergInitialWriteSeed> retainedIcebergInitialSeed(SourceTableKey key) {
        throw new SecurityException("Selected Iceberg seed requires the original query session");
    }

    @Override public List<String> selectedSchemaNames(ConnectorSession session) {
        return authorized(session, Optional.empty(), cut -> schemas(cut));
    }

    @Override public Optional<Map<String, String>> selectedSchemaProperties(ConnectorSession session, String schema) {
        return authorized(session, Optional.empty(), cut -> {
            var access = cut.access();
            if (reserved(schema) || !access.canShowSchemas(descriptor.name())
                    || !access.canAccessSchema(descriptor.name(), schema)) throw denied();
            return cut.point(new ManagedIcebergCatalogAuthorityClient.NamespaceName(schema))
                    .namespaces().stream().findFirst().map(ManagedIcebergCatalogAuthorityClient.Namespace::properties);
        });
    }

    @Override public List<SchemaTableName> selectedTables(ConnectorSession session, Optional<String> schema) {
        return authorized(session, Optional.empty(), cut -> {
            var result = new ArrayList<SchemaTableName>();
            for (var name : schema.map(List::of).orElseGet(() -> schemas(cut))) {
                if (reserved(name) || !cut.access().canAccessSchema(descriptor.name(), name)
                        || !cut.access().canShowTables(descriptor.name(), name)) continue;
                for (var table : cut.access().visibleNames(cut.catalog(), Optional.of(name))) {
                    result.add(new SchemaTableName(name, table));
                }
            }
            return List.copyOf(result);
        });
    }

    private List<String> schemas(Cut cut) {
        if (!cut.access().canShowSchemas(descriptor.name())) return List.of();
        return cut.access().visibleNames(cut.catalog(), Optional.empty()).stream()
                .filter(name -> !reserved(name) && cut.access().canAccessSchema(descriptor.name(), name)).toList();
    }

    private static boolean reserved(String schema) {
        return InternalNamespace.SCHEMA_NAME.equalsIgnoreCase(schema) || InternalNamespace.isReservedSchema(schema);
    }

    @Override public Optional<RetainedIcebergSnapshot> selectedIcebergSnapshot(ConnectorSession session,
            SourceTableKey key, OptionalLong version) {
        return authorized(session, Optional.of(key), cut -> cut.reader().snapshot(cut, key, version));
    }

    @Override public Optional<IcebergInitialWriteSeed> selectedIcebergInitialSeed(ConnectorSession session,
            SourceTableKey key, boolean retained) {
        return authorized(session, Optional.of(key), cut -> cut.reader().initial(cut, key, retained));
    }

    record Cut(MetaIcebergServingReads reader, ConnectorQueryAuthority query,
            Access access, CatalogSnapshot catalog, MetaCatalogDeploymentProjection projection,
            SourceCatalogDeclaration declaration) {
        ManagedIcebergCatalogAuthorityClient.ManagedObservation point(ManagedIcebergCatalogAuthorityClient.Query query) {
            var result = access.runtime().managedIcebergCatalogAuthority().read(access.tenant(), access.principal(),
                    catalog.name(), catalog.incarnationId(), catalog.revision(), query, access.deadline(), access.workflow());
            if (result instanceof ManagedIcebergCatalogAuthorityClient.Observation observation) return observation.value();
            var reason = ((ManagedIcebergCatalogAuthorityClient.ReadUnavailable) result).reason();
            if (reason == org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason.PERMISSION_DENIED) {
                throw denied();
            }
            throw new CatalogBackendException("Managed Iceberg catalog lookup unavailable: " + reason);
        }
    }

    private <T> T authorized(ConnectorSession session, Optional<SourceTableKey> key, Function<Cut, T> action) {
        if (session == null || !session.getCatalog().equals(Optional.of(descriptor.name()))) throw denied();
        var tenant = session.getProperties().get("tenant_id");
        var principal = session.getUser();
        var query = session.getQueryAuthority().orElseThrow(MetaSelectedIcebergCatalog::denied);
        if (tenant == null || tenant.isBlank() || principal == null || principal.isBlank()
                || key.isPresent() && !key.orElseThrow().tenant().equals(tenant)
                || !descriptor.allowedTenants().isEmpty() && !descriptor.allowedTenants().contains(tenant)
                || query.isClosed() || query.queryId() == null || query.queryId().isBlank()
                || !query.queryId().equals(session.getProperties().get("queryId"))) throw denied();
        try (var operation = query.enterOperation()) {
            var reader = reads.get();
            var state = reader.requireOwner(query, tenant, principal);
            var access = authority.read(tenant, principal);
            if (!tenant.equals(access.tenant()) || !principal.equals(access.principal())) throw denied();
            var catalog = access.catalog(descriptor.name()).filter(value -> value.matches(descriptor))
                    .orElseThrow(MetaSelectedIcebergCatalog::denied);
            requireCurrent(access, catalog);
            key.ifPresent(source -> {
                var name = source.table();
                if (reserved(name.schema()) || !access.canAccessSchema(descriptor.name(), name.schema())
                        || !access.canSelectTable(descriptor.name(), name.schema(), name.table())) throw denied();
            });
            var selected = action.apply(new Cut(reader, query, access, catalog, projection, selectedDeclaration()));
            requireCurrent(access, catalog);
            if (reader.requireOwner(query, tenant, principal) != state) throw denied();
            return selected;
        }
    }

    private void requireCurrent(Access access, CatalogSnapshot catalog) {
        if (projection.getCatalogDescriptor(descriptor.name()).filter(descriptor::equals).isEmpty()) throw denied();
        projection.requireCurrent(access.tenant(), List.of(catalog));
        access.requireLive();
    }

    private static SecurityException denied() {
        return new SecurityException("Selected Iceberg read requires its live tenant, query and catalog authority");
    }
}
