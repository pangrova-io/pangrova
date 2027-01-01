package org.pangrova.server.coordinator.http.endpoint.catalog;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import jakarta.ws.rs.WebApplicationException;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.exception.CatalogNotFoundException;
import org.pangrova.metadata.api.exception.MetadataException;
import org.pangrova.metadata.api.exception.TableNotFoundException;
import org.pangrova.metadata.api.object.ColumnMetadata;
import org.pangrova.metadata.api.object.ColumnType;
import org.pangrova.metadata.api.object.QualifiedTableRef;
import org.pangrova.metadata.api.object.TableMetadata;
import org.pangrova.metadata.api.resolution.MetadataService;
import org.pangrova.metadata.api.resolution.ResolvedTable;
import org.pangrova.metadata.api.session.MetadataSessionContext;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogMetadataReadAuthority.Declaration;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogMetadataReadAuthority.Declarations;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.CreateNamespaceResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.FieldPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.GetNamespaceResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.LoadTableResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.PartitionFieldPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.PartitionSpecPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.SchemaPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.TableIdentifier;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.TableMetadataPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.response.CatalogRestResponse.UpdatePropertiesResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Maps REST catalog API operations to Pangrova's internal {@link MetadataService}.
 *
 * <p>The REST catalog specification uses a multi-level namespace model while Pangrova uses a
 * three-part qualified reference (catalog.schema.table). A single-level namespace identifies a
 * catalog; a two-level namespace identifies one schema inside a catalog. Table operations always
 * resolve the namespace to exactly one (catalog, schema) pair, so listing, loading, creating and
 * dropping cannot disagree about which schema they address.</p>
 *
 * <p>Every operation runs under the authenticated caller and its resolved tenant, and every
 * mutation and lookup passes the existing access-control decisions before touching metadata.
 * Nothing here invents a table identity, location or metadata file: values that the connector
 * owner does not publish are reported as absent.</p>
 */
public final class CatalogRestOperations {

    private static final Logger LOG = LoggerFactory.getLogger(CatalogRestOperations.class);

    private static final com.fasterxml.jackson.databind.ObjectMapper JSON =
            new com.fasterxml.jackson.databind.ObjectMapper();

    /** Separator used by the REST catalog specification for multi-level namespace path segments. */
    public static final String NAMESPACE_SEPARATOR = "\u001F";

    /** Schema used when a single-level namespace addresses tables of a catalog. */
    public static final String DEFAULT_SCHEMA = "default";

    /**
     * Reserved catalog property declaring the comma-separated tenants allowed to use the catalog.
     * An empty tenant allowlist means every tenant may use the catalog, so it is never implied.
     */
    public static final String ALLOWED_TENANTS_PROPERTY = "allowed-tenants";

    /** Reserved catalog property that explicitly opts a catalog into every tenant. */
    public static final String ALLOW_ALL_TENANTS_PROPERTY = "allow-all-tenants";

    private static final int HTTP_STATUS_NOT_IMPLEMENTED = 501;

    private final MetadataService metadataService;
    private final AccessControl accessControl;
    private final CatalogMetadataReadAuthority metadataReads;

    public CatalogRestOperations(MetadataService metadataService, AccessControl accessControl) {
        this.metadataService = checkNotNull(metadataService, "metadataService must not be null");
        this.accessControl = checkNotNull(accessControl, "accessControl must not be null");
        this.metadataReads = accessControl instanceof CatalogMetadataReadAuthority authority ? authority : null;
    }

    /** The authenticated caller and the tenant its catalog visibility is resolved against. */
    public record Actor(UserIdentity user, String tenantId, java.util.function.Consumer<String> submit) {
        public Actor {
            checkNotNull(user, "user must not be null");
            checkNotNull(submit, "catalog submission must not be null");
            checkNotNull(tenantId, "tenantId must not be null");
        }
    }

    /** A namespace resolved to the catalog and schema it addresses. */
    public record NamespaceRef(String catalog, String schema, List<String> levels) {
        public NamespaceRef {
            levels = List.copyOf(levels);
        }

        /** True when the namespace names a catalog rather than one schema inside it. */
        public boolean catalogLevel() {
            return levels.size() == 1;
        }
    }

    /** Splits a namespace path segment into its levels and validates each one. */
    public static List<String> namespaceLevels(String namespace) {
        if (namespace == null || namespace.isBlank()) {
            throw new IllegalArgumentException("namespace must not be null or blank");
        }
        List<String> levels = List.of(namespace.split(NAMESPACE_SEPARATOR, -1));
        if (levels.isEmpty() || levels.size() > 2) {
            throw new IllegalArgumentException(
                    "namespace must have one or two levels: " + namespace.replace(NAMESPACE_SEPARATOR, "|"));
        }
        for (String level : levels) {
            CatalogRestResource.validateIdentifier(level, "namespace level");
        }
        return levels;
    }

    /** Resolves a namespace to the single (catalog, schema) pair every table operation uses. */
    public static NamespaceRef namespace(String namespace) {
        List<String> levels = namespaceLevels(namespace);
        return levels.size() == 1
                ? new NamespaceRef(levels.get(0), DEFAULT_SCHEMA, levels)
                : new NamespaceRef(levels.get(0), levels.get(1), levels);
    }

    // ─── Namespace Operations ────────────────────────────────────────────────────

    /**
     * Lists namespaces. Root listing returns the catalogs this caller may access; a catalog parent
     * returns its schemas. A schema parent has no deeper level and therefore lists nothing.
     */
    public List<List<String>> listNamespaces(Actor actor, String parent) {
        if (parent == null || parent.isEmpty()) {
            return metadataService.listDurableCatalogs(session(actor, null, null)).stream()
                    .filter(catalog -> canAccessCatalog(actor, catalog))
                    .map(List::of)
                    .toList();
        }
        List<String> levels = namespaceLevels(parent);
        if (levels.size() == 2) {
            return List.of();
        }
        String catalog = levels.get(0);
        var descriptor = requireCatalogAccess(actor, catalog);
        accessControl.checkCanShowSchemas(actor.user(), catalog);
        var schemas = visibleSchemas(actor, descriptor);
        if (schemas.isPresent()) {
            return schemas.get().stream().map(schema -> List.of(catalog, schema)).toList();
        }
        requireCatalogMetadataRead(actor, descriptor);
        return metadataService.listSchemas(session(actor, catalog, null), catalog).stream()
                .map(schema -> List.of(catalog, schema))
                .toList();
    }

    /**
     * Creates a namespace. A single-level namespace registers a catalog and therefore requires an
     * explicit provider property and an explicit tenant policy; a two-level namespace creates a
     * schema in an existing catalog.
     */
    public CreateNamespaceResponse createNamespace(
            Actor actor, List<String> namespace, Map<String, String> properties) {
        if (namespace == null || namespace.isEmpty() || namespace.size() > 2) {
            throw new IllegalArgumentException("namespace must have one or two levels");
        }
        namespace.forEach(level -> CatalogRestResource.validateIdentifier(level, "namespace level"));
        Map<String, String> declared = properties == null ? Map.of() : Map.copyOf(properties);
        if (namespace.size() == 1) {
            String catalog = namespace.get(0);
            accessControl.checkCanCreateCatalog(actor.user(), catalog);
            String provider = declared.get("connector");
            if (provider == null || provider.isBlank()) {
                throw new IllegalArgumentException(
                        "Creating a catalog namespace requires an explicit 'connector' provider property");
            }
            Set<String> allowedTenants = declaredTenantPolicy(catalog, declared);
            if (!allowedTenants.equals(Set.of(actor.tenantId()))) {
                throw new AccessDeniedException("Creation requires exactly the active tenant");
            }
            actor.submit().accept(CatalogDdl.create(catalog, withoutTenantPolicy(declared)));
            var registered = visibleCatalog(actor, catalog);
            if (registered.isEmpty() || !registered.get().allowedTenants().equals(allowedTenants)
                    || !provider.equalsIgnoreCase(registered.get().provider())) {
                throw new MetadataException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                        "Catalog registration could not be confirmed: " + catalog);
            }
            LOG.info("event=rest_catalog_created catalog={} provider={} tenants={}", catalog, provider,
                    allowedTenants.isEmpty() ? "all" : allowedTenants.size());
            return new CreateNamespaceResponse(namespace, CatalogDdl.visible(registered.get().properties()));
        }
        String catalog = namespace.get(0);
        String schema = namespace.get(1);
        requireCatalogAccess(actor, catalog);
        accessControl.checkCanCreateSchema(actor.user(), catalog, schema);
        try {
            metadataService.createSchema(session(actor, catalog, schema), catalog, schema, declared);
        } catch (UnsupportedOperationException noCapability) {
            throw unsupported("Creating a schema namespace is not supported by this catalog provider");
        }
        // Report what the connector actually persisted, never the request echo.
        Map<String, String> persisted = schemaProperties(actor, catalog, schema);
        LOG.info("event=rest_schema_created catalog={} schema={} published_properties={}",
                catalog, schema, persisted == null ? "none" : persisted.size());
        return new CreateNamespaceResponse(namespace, persisted);
    }

    /** Gets namespace metadata. Returns null when the namespace does not exist. */
    public GetNamespaceResponse getNamespace(Actor actor, String namespace) {
        NamespaceRef ref = namespace(namespace);
        if (ref.catalogLevel()) {
            return visibleCatalog(actor, ref.catalog())
                    .map(descriptor -> {
                        requireCatalogMetadataRead(actor, descriptor);
                        return new GetNamespaceResponse(ref.levels(), CatalogDdl.visible(descriptor.properties()));
                    })
                    .orElse(null);
        }
        var descriptor = requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanAccessSchema(actor.user(), ref.catalog(), ref.schema());
        var schemas = visibleSchemas(actor, descriptor);
        if (schemas.isPresent()) {
            return schemas.get().contains(ref.schema()) ? new GetNamespaceResponse(ref.levels(), null) : null;
        }
        requireSchemaMetadataRead(actor, descriptor, ref.schema());
        try {
            return new GetNamespaceResponse(ref.levels(), schemaProperties(actor, ref.catalog(), ref.schema()));
        } catch (SchemaNotFoundException absent) {
            return null;
        }
    }

    /** Checks if a namespace exists. */
    public boolean namespaceExists(Actor actor, String namespace) {
        return getNamespace(actor, namespace) != null;
    }

    /**
     * Drops a namespace. A single-level namespace drops the catalog; a schema namespace is removed
     * by the connector that owns it, which rejects a schema that still owns tables.
     */
    public boolean dropNamespace(Actor actor, String namespace) {
        NamespaceRef ref = namespace(namespace);
        if (!ref.catalogLevel()) {
            requireCatalogAccess(actor, ref.catalog());
            accessControl.checkCanDropSchema(actor.user(), ref.catalog(), ref.schema());
            try {
                metadataService.dropSchema(session(actor, ref.catalog(), ref.schema()), ref.catalog(), ref.schema());
                LOG.info("event=rest_schema_dropped catalog={} schema={}", ref.catalog(), ref.schema());
                return true;
            } catch (SchemaNotFoundException absent) {
                LOG.debug("event=rest_schema_drop_absent catalog={} schema={}", ref.catalog(), ref.schema());
                return false;
            } catch (UnsupportedOperationException noCapability) {
                throw unsupported("Dropping a schema namespace is not supported by this catalog provider");
            }
        }
        requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanDropCatalog(actor.user(), ref.catalog());
        try {
            if (visibleCatalog(actor, ref.catalog()).isEmpty()) return false;
            actor.submit().accept(CatalogDdl.drop(ref.catalog()));
            LOG.info("event=rest_catalog_dropped catalog={}", ref.catalog());
            return true;
        } catch (CatalogNotFoundException absent) {
            return false;
        }
    }

    /** Updates namespace properties. Returns null if the namespace does not exist. */
    public UpdatePropertiesResponse updateNamespaceProperties(
            Actor actor, String namespace, List<String> removals, Map<String, String> updates) {
        NamespaceRef ref = namespace(namespace);
        requireCatalogAccess(actor, ref.catalog());
        if (!ref.catalogLevel()) {
            accessControl.checkCanAlterSchema(actor.user(), ref.catalog(), ref.schema());
            try {
                var mutation = metadataService.alterSchemaProperties(
                        session(actor, ref.catalog(), ref.schema()), ref.catalog(), ref.schema(),
                        updates == null ? Map.of() : updates, removals == null ? List.of() : removals);
                LOG.info("event=rest_schema_properties_updated catalog={} schema={} updated={} removed={} missing={}",
                        ref.catalog(), ref.schema(),
                        mutation.updated().size(), mutation.removed().size(), mutation.missing().size());
                return new UpdatePropertiesResponse(mutation.updated(), mutation.removed(), mutation.missing());
            } catch (SchemaNotFoundException absent) {
                return null;
            } catch (UnsupportedOperationException noCapability) {
                throw unsupported("Schema namespace properties are not supported by this catalog provider");
            }
        }
        accessControl.checkCanAlterCatalog(actor.user(), ref.catalog());
        rejectTenantPolicyMutation(ref.catalog(), updates, removals);
        var prior = visibleCatalog(actor, ref.catalog());
        if (prior.isEmpty()) return null;
        return CatalogDdl.alter(actor.submit(), prior.orElseThrow(),
                updates == null ? Map.of() : updates, removals == null ? List.of() : removals);
    }

    // ─── Table Operations ────────────────────────────────────────────────────────

    /** Lists the tables of exactly the schema this namespace addresses. */
    public List<TableIdentifier> listTables(Actor actor, String namespace) {
        NamespaceRef ref = namespace(namespace);
        var descriptor = requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanShowTables(actor.user(), ref.catalog(), ref.schema());
        var declarations = declarations(actor, descriptor, ref.schema());
        if (declarations.isPresent()) {
            return declarations.get().visibleTables().stream()
                    .map(name -> new TableIdentifier(ref.levels(), name)).toList();
        }
        requireSchemaMetadataRead(actor, descriptor, ref.schema());
        if (!catalogExists(ref.catalog())) {
            return null;
        }
        List<TableIdentifier> visible = new ArrayList<>();
        for (var table : metadataService.listTables(
                session(actor, ref.catalog(), ref.schema()), ref.catalog(), ref.schema())) {
            String name = table.table();
            try {
                requireTableVisibility(actor, descriptor, ref.catalog(), ref.schema(), name);
                if (metadataReads != null) {
                    ResolvedTable resolved = resolve(actor, ref, name);
                    if (resolved == null) {
                        continue;
                    }
                    requireTableMetadataRead(actor, descriptor, ref.catalog(), ref.schema(), name, resolved);
                }
            } catch (AccessDeniedException denied) {
                // A hidden table is omitted rather than counted or named in the listing.
                LOG.debug("event=rest_table_listing_hidden catalog={} schema={} table={}",
                        ref.catalog(), ref.schema(), name);
                continue;
            }
            visible.add(new TableIdentifier(ref.levels(), name));
        }
        return visible;
    }

    /** Creates a table in the namespace's schema and returns its real connector projection. */
    public LoadTableResponse createTable(Actor actor, String namespace, CreateTableRequest request) {
        NamespaceRef ref = namespace(namespace);
        requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanCreateTable(actor.user(), ref.catalog(), ref.schema(), request.name());
        if (!catalogExists(ref.catalog())) {
            return null;
        }
        TableMetadata tableMetadata = new TableMetadata(
                ref.catalog(), ref.schema(), request.name(),
                convertFields(request.schema()), Map.of(), List.of(), request.properties(), null, null);
        metadataService.createTable(session(actor, ref.catalog(), ref.schema()),
                new QualifiedTableRef(ref.catalog(), ref.schema(), request.name()), tableMetadata);
        LOG.info("event=rest_table_created catalog={} schema={} table={}",
                ref.catalog(), ref.schema(), request.name());
        return loadTable(actor, namespace, request.name());
    }

    /** Loads the real connector projection of a table. Returns null when it does not exist. */
    public LoadTableResponse loadTable(Actor actor, String namespace, String table) {
        NamespaceRef ref = namespace(namespace);
        var descriptor = requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanShowColumns(actor.user(), ref.catalog(), ref.schema(), table);
        var declaration = declaration(actor, descriptor, ref.schema(), table);
        if (declaration.isPresent()) return projection(declaration.get());
        requireTableVisibility(actor, descriptor, ref.catalog(), ref.schema(), table);
        ResolvedTable resolved = resolve(actor, ref, table);
        if (resolved == null) {
            return null;
        }
        requireTableMetadataRead(actor, descriptor, ref.catalog(), ref.schema(), table, resolved);
        return projection(resolved);
    }

    /** Checks if a table exists. */
    public boolean tableExists(Actor actor, String namespace, String table) {
        NamespaceRef ref = namespace(namespace);
        var descriptor = requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanShowColumns(actor.user(), ref.catalog(), ref.schema(), table);
        if (declaration(actor, descriptor, ref.schema(), table).isPresent()) return true;
        requireTableVisibility(actor, descriptor, ref.catalog(), ref.schema(), table);
        ResolvedTable resolved = resolve(actor, ref, table);
        if (resolved == null) {
            return false;
        }
        requireTableMetadataRead(actor, descriptor, ref.catalog(), ref.schema(), table, resolved);
        return true;
    }

    /** Drops a table. Returns false if the table does not exist. */
    public boolean dropTable(Actor actor, String namespace, String table) {
        NamespaceRef ref = namespace(namespace);
        requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanDropTable(actor.user(), ref.catalog(), ref.schema(), table);
        try {
            metadataService.dropTable(session(actor, ref.catalog(), ref.schema()),
                    new QualifiedTableRef(ref.catalog(), ref.schema(), table));
            LOG.info("event=rest_table_dropped catalog={} schema={} table={}",
                    ref.catalog(), ref.schema(), table);
            return true;
        } catch (AccessDeniedException denied) {
            throw denied;
        } catch (TableNotFoundException | CatalogNotFoundException absent) {
            LOG.debug("event=rest_table_drop_absent catalog={} schema={} table={}",
                    ref.catalog(), ref.schema(), table);
            return false;
        } catch (RuntimeException failure) {
            // Do not turn connector, control-store, or other uncertain outcomes
            // into a successful absence response through the HTTP mapper.
            throw new MetadataException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "DROP TABLE could not be confirmed", failure);
        }
    }

    /** Views are not served by this catalog API; an empty list would misreport them as absent. */
    public void listViews(Actor actor, String namespace) {
        NamespaceRef ref = namespace(namespace);
        // The route stays 501 even for an unknown catalog; an existing catalog is still
        // fenced by its tenant policy and the caller's grant before that answer.
        metadataService.getCatalogDescriptor(ref.catalog())
                .ifPresent(descriptor -> requireTenantPolicy(descriptor, actor));
        accessControl.checkCanAccessCatalog(actor.user(), ref.catalog());
        throw unsupported("Listing views is not supported by this catalog API");
    }

    // ─── Internal Helpers ────────────────────────────────────────────────────────

    /**
     * Reads the tenant policy a catalog namespace declares. An empty result means the catalog is
     * explicitly opened to every tenant; a policy is never inferred, because an absent declaration
     * would silently widen the tenant boundary of the new catalog.
     */
    private static Set<String> declaredTenantPolicy(String catalog, Map<String, String> declared) {
        String tenants = declared.get(ALLOWED_TENANTS_PROPERTY);
        String allTenants = declared.get(ALLOW_ALL_TENANTS_PROPERTY);
        if (tenants != null && allTenants != null) {
            throw new IllegalArgumentException("Catalog namespace declares both '" + ALLOWED_TENANTS_PROPERTY
                    + "' and '" + ALLOW_ALL_TENANTS_PROPERTY + "'; exactly one tenant policy is required: " + catalog);
        }
        if (allTenants != null) {
            if (!"true".equalsIgnoreCase(allTenants.trim())) {
                throw new IllegalArgumentException("'" + ALLOW_ALL_TENANTS_PROPERTY
                        + "' must be 'true' when declared: " + catalog);
            }
            return Set.of();
        }
        if (tenants == null) {
            throw new IllegalArgumentException("Creating a catalog namespace requires an explicit tenant policy: "
                    + "declare '" + ALLOWED_TENANTS_PROPERTY + "' or '" + ALLOW_ALL_TENANTS_PROPERTY + "=true'");
        }
        Set<String> parsed = new LinkedHashSet<>();
        for (String tenant : tenants.split(",", -1)) {
            String candidate = tenant.trim();
            if (candidate.isEmpty() || !parsed.add(candidate)) {
                throw new IllegalArgumentException(
                        "Invalid or duplicate catalog tenant in '" + ALLOWED_TENANTS_PROPERTY + "': " + catalog);
            }
        }
        return Set.copyOf(parsed);
    }

    /** The tenant policy is catalog metadata, so it never reaches the connector's own properties. */
    private static Map<String, String> withoutTenantPolicy(Map<String, String> declared) {
        if (!declared.containsKey(ALLOWED_TENANTS_PROPERTY) && !declared.containsKey(ALLOW_ALL_TENANTS_PROPERTY)) {
            return declared;
        }
        Map<String, String> connectorProperties = new LinkedHashMap<>(declared);
        connectorProperties.remove(ALLOWED_TENANTS_PROPERTY);
        connectorProperties.remove(ALLOW_ALL_TENANTS_PROPERTY);
        return Map.copyOf(connectorProperties);
    }

    /**
     * A catalog's tenant policy is fixed when the catalog is registered, so a namespace property
     * update that names a policy key is rejected instead of being stored as an inert property.
     */
    private static void rejectTenantPolicyMutation(
            String catalog, Map<String, String> updates, List<String> removals) {
        boolean declared = updates != null
                && (updates.containsKey(ALLOWED_TENANTS_PROPERTY) || updates.containsKey(ALLOW_ALL_TENANTS_PROPERTY));
        boolean removed = removals != null
                && (removals.contains(ALLOWED_TENANTS_PROPERTY) || removals.contains(ALLOW_ALL_TENANTS_PROPERTY));
        if (declared || removed) {
            throw new IllegalArgumentException("Catalog tenant policy is fixed at creation and cannot be changed "
                    + "through namespace properties: " + catalog);
        }
    }

    private Optional<List<String>> visibleSchemas(Actor actor, CatalogDescriptor descriptor) {
        if (metadataReads == null) return Optional.empty();
        return metadataReads.visibleSchemas(actor.user(), actor.tenantId(), descriptor);
    }

    private Optional<Declarations> declarations(Actor actor, CatalogDescriptor descriptor, String schema) {
        if (metadataReads == null) return Optional.empty();
        return metadataReads.declarations(actor.user(), actor.tenantId(), descriptor, schema);
    }

    private Optional<Declaration> declaration(Actor actor, CatalogDescriptor descriptor,
            String schema, String table) {
        var reader = declarations(actor, descriptor, schema);
        if (reader.isEmpty()) return Optional.empty();
        var value = reader.get().describe(table);
        var name = value.metadata().table();
        if (!schema.equals(name.schema()) || !table.equals(name.table())) {
            throw new AccessDeniedException("Catalog declaration differs from the requested table");
        }
        return Optional.of(value);
    }

    private ResolvedTable resolve(Actor actor, NamespaceRef ref, String table) {
        try {
            return metadataService.resolveTable(session(actor, ref.catalog(), ref.schema()),
                    new QualifiedTableRef(ref.catalog(), ref.schema(), table));
        } catch (AccessDeniedException
                | org.pangrova.metadata.api.exception.CatalogAccessDeniedException denied) {
            throw denied;
        } catch (TableNotFoundException | CatalogNotFoundException absent) {
            return null;
        } catch (RuntimeException failure) {
            throw new MetadataException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                    "Table lookup could not be confirmed", failure);
        }
    }

    /**
     * Reads the properties the connector itself published for one schema. Null means the connector
     * publishes no schema properties at all; an absent schema is a typed failure.
     */
    private Map<String, String> schemaProperties(Actor actor, String catalog, String schema) {
        return metadataService.schemaProperties(session(actor, catalog, schema), catalog, schema).orElse(null);
    }

    private boolean catalogExists(String catalog) {
        return metadataService.getCatalogDescriptor(catalog).isPresent();
    }

    /**
     * Requires both the catalog RBAC grant and the deployment's declared tenant policy.
     * The RBAC check alone would let a broadly granted user reach another tenant's catalog.
     */
    private CatalogDescriptor requireCatalogAccess(Actor actor, String catalog) {
        return visibleCatalog(actor, catalog).orElseThrow(() ->
                new CatalogNotFoundException("Catalog '" + catalog + "' not found"));
    }

    /** Returns the current descriptor only when the caller may both see and access it. */
    private Optional<CatalogDescriptor> visibleCatalog(Actor actor, String catalog) {
        var descriptor = metadataService.getCatalogDescriptor(catalog);
        if (descriptor.isEmpty()) {
            return descriptor;
        }
        requireTenantPolicy(descriptor.orElseThrow(), actor);
        accessControl.checkCanAccessCatalog(actor.user(), catalog);
        return descriptor;
    }

    private boolean canAccessCatalog(Actor actor, String catalog) {
        try {
            var descriptor = visibleCatalog(actor, catalog);
            if (descriptor.isEmpty()) {
                return false;
            }
            requireCatalogMetadataRead(actor, descriptor.orElseThrow());
            return true;
        } catch (AccessDeniedException denied) {
            return false;
        }
    }

    private void requireCatalogMetadataRead(Actor actor, CatalogDescriptor descriptor) {
        if (metadataReads != null) {
            metadataReads.requireMetadataRead(actor.user(), actor.tenantId(), descriptor, null, null, null);
        }
    }

    private void requireSchemaMetadataRead(Actor actor, CatalogDescriptor descriptor, String schema) {
        if (metadataReads != null) {
            metadataReads.requireMetadataRead(actor.user(), actor.tenantId(), descriptor, schema, null, null);
        }
    }

    /**
     * Requires the base-table metadata visibility decision before a table is resolved, so an
     * unauthorized caller cannot turn denial into a missing-table response.
     */
    private void requireTableVisibility(Actor actor, CatalogDescriptor descriptor,
            String catalog, String schema, String table) {
        if (metadataReads != null) {
            metadataReads.requireMetadataRead(actor.user(), actor.tenantId(), descriptor, schema, table, null);
            return;
        }
        accessControl.beginReadAuthorization(actor.user())
                .requireUnfilteredMetadata(catalog, schema, table);
    }

    /**
     * Binds the resolved table's stable identity to the metadata policy decision before any
     * schema or property is returned. The generic access-control SPI checked its policy pass above.
     */
    private void requireTableMetadataRead(Actor actor, CatalogDescriptor descriptor,
            String catalog, String schema, String table, ResolvedTable resolved) {
        if (metadataReads == null) {
            return;
        }
        var identity = resolved.tableMetadata().identity().orElseThrow(() ->
                new org.pangrova.security.api.exception.AuthorizationDeniedException(
                        "REST table metadata requires a stable table identity"));
        metadataReads.requireMetadataRead(actor.user(), actor.tenantId(), descriptor, schema, table, identity);
    }

    private static void requireTenantPolicy(CatalogDescriptor descriptor, Actor actor) {
        if (!descriptor.allowedTenants().isEmpty()
                && !descriptor.allowedTenants().contains(actor.tenantId())) {
            throw new AccessDeniedException(
                    "Catalog '" + descriptor.name() + "' is not available to this tenant");
        }
    }

    private static MetadataSessionContext session(Actor actor, String catalog, String schema) {
        return new MetadataSessionContext(actor.user().principal(), catalog, schema, "UTC", "en",
                Map.of(), actor.tenantId(), null, null);
    }

    private static WebApplicationException unsupported(String message) {
        return new WebApplicationException(message, HTTP_STATUS_NOT_IMPLEMENTED);
    }

    private static List<ColumnMetadata> convertFields(CreateTableRequest.SchemaDefinition schema) {
        if (schema == null || schema.fields() == null) {
            return List.of();
        }
        return schema.fields().stream()
                .map(f -> new ColumnMetadata(
                        f.name(),
                        ColumnType.of(f.type() != null ? f.type() : "string"),
                        !f.required(),
                        "",
                        Map.of()))
                .toList();
    }

    private static List<FieldPayload> fields(ConnectorTableMetadata declared) {
        return declared.typedColumns().stream()
                .map(column -> new FieldPayload(
                        column.fieldId().isPresent() ? column.fieldId().getAsInt() : null,
                        column.name(),
                        column.type().name(),
                        null))
                .toList();
    }

    private static LoadTableResponse projection(Declaration declaration) {
        var identity = declaration.identity();
        var schema = new SchemaPayload(declaration.schemaId(), fields(declaration.metadata()));
        var metadata = new TableMetadataPayload(null, identity.formatTableUuid(), identity.location(),
                List.of(schema), declaration.schemaId(), List.of(), null, declaration.metadata().properties());
        return new LoadTableResponse(null, null, metadata);
    }

    /**
     * Projects the connector's own declaration. Field identifiers, format version, table identity
     * and location are emitted only when the connector publishes them; a missing value stays null
     * instead of being replaced by an invented one.
     */
    private static LoadTableResponse projection(ResolvedTable resolved) {
        var declared = resolved.tableMetadata();
        List<FieldPayload> fields = fields(declared);
        Map<String, String> properties = declared.properties();
        var identity = declared.identity();
        var handle = resolved.tableHandle();
        Integer schemaId = handle.declaredSchemaId().isPresent() ? handle.declaredSchemaId().getAsInt() : null;
        Integer specId = handle.declaredPartitionSpecId().isPresent()
                ? handle.declaredPartitionSpecId().getAsInt() : null;
        List<PartitionFieldPayload> specFields = handle.declaredPartitionFields().stream()
                .map(field -> new PartitionFieldPayload(
                        field.name(), field.transform(), field.sourceId(), field.fieldId()))
                .toList();
        SchemaPayload schema = new SchemaPayload(schemaId, fields);
        List<PartitionSpecPayload> partitionSpecs = specId == null && specFields.isEmpty()
                ? List.of() : List.of(new PartitionSpecPayload(specId, specFields));
        var handleVersion = handle.declaredFormatVersion();
        TableMetadataPayload payload = new TableMetadataPayload(
                handleVersion.isPresent() ? handleVersion.getAsInt() : null,
                identity.filter(TableIdentity::hasFormatUuid).map(TableIdentity::formatTableUuid).orElse(null),
                identity.map(TableIdentity::location).filter(location -> !location.isBlank()).orElse(null),
                List.of(schema),
                schemaId,
                partitionSpecs,
                specId,
                properties);
        return new LoadTableResponse(handle.declaredMetadataLocation().orElse(null),
                formatMetadata(handle), payload);
    }

    /**
     * Reads the connector's own format document. A document the connector published but that cannot be
     * parsed is a failure, never a silently absent metadata field.
     */
    private static com.fasterxml.jackson.databind.JsonNode formatMetadata(
            org.pangrova.connector.api.metadata.table.ConnectorTableHandle handle) {
        return handle.declaredFormatMetadataJson().map(document -> {
            try {
                return JSON.readTree(document);
            } catch (com.fasterxml.jackson.core.JsonProcessingException unreadable) {
                throw new IllegalStateException(
                        "Connector published an unreadable format metadata document", unreadable);
            }
        }).orElse(null);
    }
}
