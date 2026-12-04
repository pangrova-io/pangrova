package org.pangrova.server.coordinator.http.endpoint.catalog;

import static org.pangrova.common.validation.Preconditions.checkNotNull;

import jakarta.ws.rs.WebApplicationException;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.connector.api.exception.SchemaNotFoundException;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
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
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.CreateNamespaceResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.FieldPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.GetNamespaceResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.LoadTableResponse;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.PartitionFieldPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.PartitionSpecPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.SchemaPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.TableIdentifier;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.TableMetadataPayload;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogRestResponse.UpdatePropertiesResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;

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

    private static final int HTTP_STATUS_NOT_IMPLEMENTED = 501;

    private final MetadataService metadataService;
    private final AccessControl accessControl;

    public CatalogRestOperations(MetadataService metadataService, AccessControl accessControl) {
        this.metadataService = checkNotNull(metadataService, "metadataService must not be null");
        this.accessControl = checkNotNull(accessControl, "accessControl must not be null");
    }

    /** The authenticated caller and the tenant its catalog visibility is resolved against. */
    public record Actor(UserIdentity user, String tenantId) {
        public Actor {
            checkNotNull(user, "user must not be null");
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
        accessControl.checkCanShowSchemas(actor.user(), catalog);
        return metadataService.listSchemas(session(actor, catalog, null), catalog).stream()
                .map(schema -> List.of(catalog, schema))
                .toList();
    }

    /**
     * Creates a namespace. A single-level namespace registers a catalog and therefore requires an
     * explicit provider property; a two-level namespace creates a schema in an existing catalog.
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
            metadataService.createCatalog(session(actor, catalog, null), new CatalogDescriptor(
                    catalog, CatalogType.CONNECTOR, provider, CatalogState.ACTIVE, declared, "", java.util.Set.of()));
            var registered = metadataService.getCatalogDescriptor(catalog);
            if (registered.isEmpty()) {
                throw new MetadataException(PangrovaErrorCode.METADATA_METASTORE_ERROR,
                        "Catalog registration could not be confirmed: " + catalog);
            }
            LOG.info("event=rest_catalog_created catalog={} provider={}", catalog, provider);
            return new CreateNamespaceResponse(namespace, registered.get().properties());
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
        requireCatalogAccess(actor, ref.catalog());
        if (ref.catalogLevel()) {
            return metadataService.getCatalogDescriptor(ref.catalog())
                    .map(descriptor -> new GetNamespaceResponse(ref.levels(), descriptor.properties()))
                    .orElse(null);
        }
        accessControl.checkCanAccessSchema(actor.user(), ref.catalog(), ref.schema());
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
            metadataService.dropCatalog(session(actor, ref.catalog(), null), ref.catalog(), true);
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
        if (metadataService.getCatalogDescriptor(ref.catalog()).isEmpty()) {
            return null;
        }
        var mutation = metadataService.alterCatalogProperties(session(actor, ref.catalog(), null), ref.catalog(),
                updates == null ? Map.of() : updates, removals == null ? List.of() : removals);
        LOG.info("event=rest_catalog_properties_updated catalog={} updated={} removed={} missing={}",
                ref.catalog(), mutation.updated().size(), mutation.removed().size(), mutation.missing().size());
        return new UpdatePropertiesResponse(mutation.updated(), mutation.removed(), mutation.missing());
    }

    // ─── Table Operations ────────────────────────────────────────────────────────

    /** Lists the tables of exactly the schema this namespace addresses. */
    public List<TableIdentifier> listTables(Actor actor, String namespace) {
        NamespaceRef ref = namespace(namespace);
        requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanShowTables(actor.user(), ref.catalog(), ref.schema());
        if (!catalogExists(ref.catalog())) {
            return null;
        }
        return metadataService.listTables(session(actor, ref.catalog(), ref.schema()), ref.catalog(), ref.schema())
                .stream()
                .map(table -> new TableIdentifier(ref.levels(), table.table()))
                .toList();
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
        requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanShowColumns(actor.user(), ref.catalog(), ref.schema(), table);
        ResolvedTable resolved = resolve(actor, ref, table);
        return resolved == null ? null : projection(resolved);
    }

    /** Checks if a table exists. */
    public boolean tableExists(Actor actor, String namespace, String table) {
        NamespaceRef ref = namespace(namespace);
        requireCatalogAccess(actor, ref.catalog());
        accessControl.checkCanShowColumns(actor.user(), ref.catalog(), ref.schema(), table);
        return resolve(actor, ref, table) != null;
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

    /** Lists views in a namespace. Pangrova does not manage views through this API. */
    public List<TableIdentifier> listViews(Actor actor, String namespace) {
        NamespaceRef ref = namespace(namespace);
        requireCatalogAccess(actor, ref.catalog());
        return catalogExists(ref.catalog()) ? List.of() : null;
    }

    // ─── Internal Helpers ────────────────────────────────────────────────────────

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

    private void requireCatalogAccess(Actor actor, String catalog) {
        accessControl.checkCanAccessCatalog(actor.user(), catalog);
    }

    private boolean canAccessCatalog(Actor actor, String catalog) {
        try {
            accessControl.checkCanAccessCatalog(actor.user(), catalog);
            return true;
        } catch (AccessDeniedException denied) {
            return false;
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

    /**
     * Projects the connector's own declaration. Field identifiers, format version, table identity
     * and location are emitted only when the connector publishes them; a missing value stays null
     * instead of being replaced by an invented one.
     */
    private static LoadTableResponse projection(ResolvedTable resolved) {
        var declared = resolved.tableMetadata();
        List<FieldPayload> fields = declared.typedColumns().stream()
                .map(column -> new FieldPayload(
                        column.fieldId().isPresent() ? column.fieldId().getAsInt() : null,
                        column.name(),
                        column.type().name(),
                        null))
                .toList();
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
