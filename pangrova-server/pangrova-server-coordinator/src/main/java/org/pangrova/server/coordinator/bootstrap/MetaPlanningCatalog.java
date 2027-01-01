package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.planner.metadata.catalog.PlanningSnapshotSelectors;
import org.pangrova.connector.api.metadata.ConnectorMetadataScope;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.planner.metadata.catalog.PlanningCatalog;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;

/** One lazy ACL observation per admitted compiler. A listing never authorizes a physical read. */
final class MetaPlanningCatalog implements PlanningCatalog {
    @FunctionalInterface
    interface Read {
        /** Bind the exact current UUID, approved head and native declaration on this authorization revision. */
        Optional<Selection> select(ConnectorSession session, QualifiedTableName table,
                OptionalLong snapshot, CatalogSnapshot catalog, CoordinatorMetaCatalogAuthority.Access access);
    }

    private final ConnectorSession session;
    private final CatalogMetadataAuthority authority;
    private final MetaCatalogDeploymentProjection projection;
    private final Read read;
    private final Optional<org.pangrova.coordinator.materialization.MaterializationReadPins> materializations;
    private CoordinatorMetaCatalogAuthority.Access observation;

    MetaPlanningCatalog(ConnectorSession session, CatalogMetadataAuthority authority,
            MetaCatalogDeploymentProjection projection, Read read) {
        this(session, authority, projection, read, Optional.empty());
    }

    MetaPlanningCatalog(ConnectorSession session, CatalogMetadataAuthority authority,
            MetaCatalogDeploymentProjection projection, Read read,
            Optional<org.pangrova.coordinator.materialization.MaterializationReadPins> materializations) {
        this.session = session;
        this.authority = Objects.requireNonNull(authority);
        this.projection = Objects.requireNonNull(projection);
        this.read = Objects.requireNonNull(read);
        this.materializations = Objects.requireNonNull(materializations);
    }

    private synchronized <T> T authorized(Function<CoordinatorMetaCatalogAuthority.Access, T> operation) {
        var owner = session.getQueryAuthority().orElseThrow(() ->
                new AccessDeniedException("A managed read requires its admitted query owner"));
        String tenant = session.getProperties().get("tenant_id");
        if (owner.isClosed() || !owner.queryId().equals(session.getProperties().get("queryId"))
                || tenant == null || tenant.isBlank() || session.getUser() == null || session.getUser().isBlank()) {
            throw new AccessDeniedException("A managed read requires its authenticated session");
        }
        try (var ignored = owner.enterOperation()) {
            if (observation == null) {
                var result = authority.read(tenant, session.getUser());
                if (!(result instanceof CoordinatorMetaCatalogAuthority.Access access)
                        || !tenant.equals(access.tenant())) {
                    throw new AccessDeniedException("The current Meta catalog authority is required");
                }
                observation = access;
            }
            observation.requireLive();
            var result = operation.apply(observation);
            observation.requireLive();
            if (owner.isClosed()) throw new AccessDeniedException("Query admission has closed");
            return result;
        }
    }

    private Optional<CatalogSnapshot> current(CoordinatorMetaCatalogAuthority.Access access, String name) {
        return access.catalog(name).filter(snapshot -> {
            projection.requireCurrent(access.tenant(), List.of(snapshot));
            var descriptor = projection.getCatalogDescriptor(name).orElseThrow(() ->
                    new CatalogBackendException("The selected catalog is no longer installed"));
            if (!snapshot.matches(descriptor)) {
                throw new CatalogBackendException("The selected catalog deployment changed");
            }
            return MetaCatalogDeploymentProjection.managedIceberg(descriptor)
                    || MetaCatalogDeploymentProjection.managedPaimon(descriptor) && (insert(name).isPresent()
                            || authority instanceof CoordinatorMetaCatalogAuthority managed && managed.paimon().isPresent())
                    || "lance".equals(descriptor.provider()) && (lanceInsert(name).isPresent()
                            || PlanningSnapshotSelectors.history(session).filter(base -> {
                                var deployment = base.requireAdmission().deployment();
                                return name.equals(deployment.catalog())
                                        && deployment.incarnation().equals(descriptor.incarnationId())
                                        && deployment.revision() == descriptor.revision();
                            }).isPresent())
                    || session.getQueryAuthority().isPresent() && authority instanceof CoordinatorMetaCatalogAuthority local
                            && local.protectedLance().filter(role->role.supports(descriptor)).isPresent()
                    || authority instanceof CoordinatorMetaCatalogAuthority source
                            && source.externalLance().filter(role -> role.supports(descriptor)).isPresent();
        });
    }

    @Override
    public List<String> catalogs() {
        return authorized(access -> access.visibleCatalogNames().stream()
                .filter(name -> current(access, name).isPresent()).toList());
    }

    @Override
    public boolean hasCatalog(String catalog) {
        // An exact schema grant need not grant SELECT on every schema in its catalog.
        return authorized(access -> current(access, catalog).isPresent());
    }

    @Override
    public List<String> schemas(String catalog) {
        return authorized(access -> access.canShowSchemas(catalog)
                ? current(access, catalog).map(snapshot -> access.visibleNames(snapshot, Optional.empty()).stream()
                        .filter(schema -> !InternalNamespace.SCHEMA_NAME.equalsIgnoreCase(schema)
                                && access.canAccessSchema(catalog, schema)).toList()).orElse(List.of())
                : List.of());
    }

    @Override
    public boolean hasSchema(String catalog, String schema) {
        if (InternalNamespace.SCHEMA_NAME.equalsIgnoreCase(schema)) {
            if (materializations.filter(pins -> !pins.physicalNames(catalog, schema).isEmpty()).isPresent()) return true;
            return InternalNamespace.isReservedSchema(schema) && refresh(catalog).map(lease ->
                    authorized(access -> {
                        lease.requirePlanning(session, current(access, catalog).orElseThrow(), access);
                        return true;
                    })).orElse(false);
        }
        return authorized(access -> access.canAccessSchema(catalog, schema) && current(access, catalog).isPresent());
    }

    @Override
    public List<String> tables(String catalog, String schema) {
        if (InternalNamespace.SCHEMA_NAME.equalsIgnoreCase(schema)) {
            // No enumeration of the private namespace; only names already pinned by this compilation.
            return materializations.map(pins -> pins.physicalNames(catalog, schema)).orElse(List.of());
        }
        return authorized(access -> access.canAccessSchema(catalog, schema) && access.canShowTables(catalog, schema)
                ? current(access, catalog).map(snapshot -> access.visibleNames(snapshot, Optional.of(schema)))
                        .orElse(List.of())
                : List.of());
    }

    private Optional<MetaManagedInsert.RefreshLease> refresh(String catalog) {
        return session.getQueryAuthority().filter(ConnectorMetadataScope.class::isInstance)
                .map(ConnectorMetadataScope.class::cast)
                .flatMap(owner -> owner.begunMetadata(catalog)).filter(MetaManagedInsert.RefreshLease.class::isInstance)
                .map(MetaManagedInsert.RefreshLease.class::cast);
    }

    private Optional<MetaLanceInsert> lanceInsert(String catalog) {
        return session.getQueryAuthority().filter(ConnectorMetadataScope.class::isInstance)
                .map(ConnectorMetadataScope.class::cast)
                .flatMap(owner -> owner.begunMetadata(catalog)).filter(MetaLanceInsert.class::isInstance)
                .map(MetaLanceInsert.class::cast);
    }

    private Optional<MetaPaimonInsert> insert(String catalog) {
        return session.getQueryAuthority().filter(ConnectorMetadataScope.class::isInstance)
                .map(ConnectorMetadataScope.class::cast)
                .flatMap(owner -> owner.begunMetadata(catalog)).filter(MetaPaimonInsert.class::isInstance)
                .map(MetaPaimonInsert.class::cast);
    }

    @Override
    public Optional<ConnectorTableMetadata> unpublishedInsert(QualifiedTableName table) {
        if (InternalNamespace.SCHEMA_NAME.equalsIgnoreCase(table.schema())) {
            return refresh(table.catalog()).map(lease -> authorized(access -> lease.declaration(session, table,
                    current(access, table.catalog()).orElseThrow(), access)));
        }
        var lance = lanceInsert(table.catalog());
        if (lance.isPresent()) {
            return lance.map(lease -> authorized(access -> lease.declaration(session, table,
                    current(access, table.catalog()).orElseThrow(), access)));
        }
        var enrolled = insert(table.catalog()).filter(MetaPaimonInsert::privateFirstWriter);
        if (enrolled.isPresent()) {
            return Optional.of(enrolled.orElseThrow().privateDeclaration(session, table));
        }
        return insert(table.catalog()).map(lease -> authorized(access -> {
            var catalog = current(access, table.catalog()).orElseThrow(() ->
                    new AccessDeniedException("Missing unpublished INSERT catalog"));
            return lease.declaration(session, table, catalog, access);
        }));
    }

    @Override
    public Optional<Selection> select(QualifiedTableName key, OptionalLong snapshot) {
        if (InternalNamespace.isReservedSchema(key.schema())
                && materializations.filter(pins -> pins.ownsPhysical(key)).isPresent()) {
            return Optional.of(materializations.orElseThrow().selectPhysical(key, snapshot));
        }
        return authorized(access -> {
            var file = PlanningSnapshotSelectors.retainedFile(session, key);
            if (file.isPresent()) {
                var selected = file.orElseThrow();
                if (!(selected.handle() instanceof MetaRetainedFilePin pin)) {
                    throw new AccessDeniedException("A Meta-issued FILE policy selection is required");
                }
                return Optional.of(pin.select(access, session.getQueryAuthority().orElseThrow(), key, snapshot, selected));
            }
            var writer = insert(key.catalog());
            var mutation = writer.flatMap(MetaPaimonInsert::mutation);
            if (writer.isPresent() && (mutation.isEmpty() || !mutation.orElseThrow().policy().target().equals(key))) {
                throw new AccessDeniedException("Unpublished INSERT cannot authorize a physical read");
            }
            // Name-only grants cannot follow a drop and recreation under a different physical UUID.
            if (InternalNamespace.SCHEMA_NAME.equalsIgnoreCase(key.schema())
                    || !access.canAccessSchema(key.catalog(), key.schema())
                    || !access.canSelectTable(key.catalog(), key.schema(), key.table())) {
                throw new AccessDeniedException("Missing managed table SELECT privilege");
            }
            var catalog = current(access, key.catalog()).orElseThrow(() ->
                    new AccessDeniedException("Managed catalog is not available"));
            var history = PlanningSnapshotSelectors.history(session);
            if (history.isPresent()) {
                var base = history.orElseThrow();
                var evidence = base.requireAdmission();
                if (!key.equals(evidence.name()) || !snapshot.equals(base.selection().snapshotId())
                        || !(evidence.queryPin().orElse(null) instanceof MetaEventHistoryPin pin)
                        || !session.getQueryAuthority().orElseThrow().queryId().equals(pin.queryId())) {
                    throw new AccessDeniedException("Retained history can only resolve its own event declaration");
                }
                pin.require(access, evidence);
                return Optional.of(new Selection(base.selection(), evidence));
            }
            if (authority instanceof CoordinatorMetaCatalogAuthority managed
                    && projection.getCatalogDescriptor(key.catalog())
                            .filter(MetaCatalogDeploymentProjection::managedPaimon).isPresent()) {
                var paimon = managed.paimon().orElseThrow();
                var owner = session.getQueryAuthority();
                if (mutation.isPresent()) {
                    return Optional.of(paimon.reselectMutation(managed,access,key,snapshot,owner.orElseThrow(),
                            mutation.orElseThrow()));
                }
                return Optional.of(owner.isPresent()
                        ? paimon.select(managed, access, key, snapshot, owner.orElseThrow(), session)
                        : paimon.select(managed, access, key, snapshot));
            }
            if (authority instanceof CoordinatorMetaCatalogAuthority source
                    && source.externalLance().filter(role -> role.role().inventory().table().equals(key)).isPresent()) {
                var external = source.externalLance().orElseThrow();
                if (snapshot.isPresent()
                        && snapshot.getAsLong() != external.role().inventory().registration().version()) {
                    throw new AccessDeniedException("External read differs from the registered snapshot");
                }
                return external.select(access, session.getUser())
                        .map(current -> new ExternalLancePlanning(external.role(), current).declaration());
            }
            if(authority instanceof CoordinatorMetaCatalogAuthority managed && managed.protectedLance().isPresent()
                    && projection.getCatalogDescriptor(key.catalog()).filter(managed.protectedLance().orElseThrow()::supports).isPresent()) {
                var owner=session.getQueryAuthority().orElseThrow(()->new AccessDeniedException("Protected Lance read requires original SQL"));
                return Optional.of(managed.protectedLance().orElseThrow().select(access,key,snapshot,catalog,owner));
            }
            var selected = read.select(session, key, snapshot, catalog, access);
            selected.ifPresent(binding -> {
                var identity = binding.binding().schemaIdentity().orElseThrow(() ->
                        new CatalogBackendException("Missing native schema evidence")).tableIdentity();
                if (!ConnectorFormat.ICEBERG.formatName().equals(identity.format())) {
                    throw new CatalogBackendException("Unexpected native table format");
                }
            });
            projection.requireCurrent(access.tenant(), List.of(catalog));
            return selected;
        });
    }

    @Override
    public void requireLive(String catalog) {
        authorized(access -> current(access, catalog).orElseThrow(() ->
                new CatalogBackendException("The selected managed catalog is no longer available")));
    }
}
