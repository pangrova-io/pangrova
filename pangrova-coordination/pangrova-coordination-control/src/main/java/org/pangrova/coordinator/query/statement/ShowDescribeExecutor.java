package org.pangrova.coordinator.query.statement;

import org.pangrova.coordinator.query.session.SessionContextConverter;
import org.pangrova.query.session.SessionTableNames;
import org.pangrova.query.statement.DescribeRelation;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.FileColumnDeclaration;
import org.pangrova.metadata.resolution.ConnectorTableLookup;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority;
import org.pangrova.metadata.api.catalog.CatalogRootNames;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogAccess;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogProjection;
import org.pangrova.metadata.api.catalog.CatalogMetadataAuthority.CatalogSnapshot;
import org.pangrova.metadata.api.exception.CatalogAccessDeniedException;
import org.pangrova.metadata.api.exception.CatalogBackendException;
import org.pangrova.metadata.catalog.registry.CatalogRegistry;
import org.pangrova.table.api.ownership.TableControlRecord;
import org.pangrova.table.ownership.TableControlService;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.parser.api.ast.ShowSchemasStatement;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.parser.api.ast.statement.ShowTableControlsStatement;
import org.pangrova.parser.api.ast.statement.ShowTablesStatement;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.types.value.TypedRow;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Executes SHOW and DESCRIBE statements: SHOW SCHEMAS, SHOW TABLES,
 * SHOW CATALOGS, DESCRIBE TABLE.
 * Read-only metadata queries that bypass Calcite planner.
 *
 * <p>When {@link AccessControl} is provided, SHOW TABLES filters results
 * to only include tables the user has SELECT permission on.</p>
 */
public final class ShowDescribeExecutor {

    private static final Logger LOG = LoggerFactory.getLogger(ShowDescribeExecutor.class);

    private final CatalogRegistry catalogRegistry;
    private final AccessControl accessControl;
    private final CatalogMetadataAuthority catalogAuthority;
    private final CatalogProjection projection;

    /** Convenience constructor when access control is not configured. */
    public ShowDescribeExecutor(CatalogRegistry catalogRegistry) {
        this(catalogRegistry, null);
    }

    /** Uses the configured connector registry and its local access control for metadata reads. */
    public ShowDescribeExecutor(CatalogRegistry catalogRegistry, AccessControl accessControl) {
        this.catalogRegistry = Objects.requireNonNull(catalogRegistry, "catalogRegistry");
        this.accessControl = accessControl;
        this.catalogAuthority = null;
        this.projection = null;
    }

    /** Bind the proven Meta ACL and physical deployment together for connector metadata reads. */
    public ShowDescribeExecutor(CatalogRegistry catalogRegistry, CatalogMetadataAuthority catalogAuthority,
            CatalogProjection projection) {
        this.catalogRegistry = Objects.requireNonNull(catalogRegistry, "catalogRegistry");
        this.accessControl = null;
        this.catalogAuthority = Objects.requireNonNull(catalogAuthority, "catalogAuthority");
        this.projection = Objects.requireNonNull(projection, "catalog projection");
    }

    /**
     * Executes SHOW SCHEMAS with optional schema-level access control filtering.
     * When {@code user} is non-null and {@code accessControl} is configured,
     * schemas the user cannot access are excluded from the result.
     */
    public List<TypedRow> executeShowSchemas(ShowSchemasStatement stmt, QuerySession context) {
        UserIdentity user = context.userIdentity();
        String catalog = stmt.catalogName();
        CatalogAccess authority = currentAuthority(context);
        if (authority != null) {
            requireAuthorityCatalog(authority, catalog, context.tenantId());
        }
        ConnectorSession session = SessionContextConverter.toConnectorSession(context, catalog,
                SessionTableNames.defaultSchema(context));
        ConnectorMetadata metadata = ConnectorTableLookup.getMetadata(
                catalogRegistry, catalog, session);
        List<String> schemas = metadata.listSchemaNames(session);
        var rows = schemaRows(schemas, schema -> authority != null
                ? authority.canAccessSchema(catalog, schema)
                : accessControl == null || user == null || canAccessSchema(user, catalog, schema));
        return checkedRows(authority, catalog, context.tenantId(), rows);
    }

    /** Ordinary schema names in connector order, independently of the result transport. */
    public static List<String> schemaNames(List<String> schemas, java.util.function.Predicate<String> visible) {
        return visibleSchemas(schemas, visible).toList();
    }

    private static java.util.stream.Stream<String> visibleSchemas(
            List<String> schemas, java.util.function.Predicate<String> visible) {
        return schemas.stream().filter(name -> !InternalNamespace.isReservedSchema(name)).filter(visible);
    }

    /** Keep connector order and omit internal names before applying per-schema visibility. */
    public static List<TypedRow> schemaRows(List<String> schemas, java.util.function.Predicate<String> visible) {
        return visibleSchemas(schemas, visible)
                .map(name -> TypedRow.builder().putString("schema_name", name).build()).toList();
    }

    private boolean canAccessSchema(UserIdentity user, String catalog, String schema) {
        try {
            accessControl.checkCanAccessSchema(user, catalog, schema);
            return true;
        } catch (Exception e) {
            LOG.debug("event=schema_filtered_by_access_control catalog={} schema={}"
                    + " user={}", catalog, schema,
                    user != null ? user.principal() : "anonymous");
            return false;
        }
    }

    /**
     * Executes SHOW TABLES with optional table-level access control filtering.
     * When {@code user} is non-null and {@code accessControl} is configured,
     * tables the user cannot SELECT from are excluded from the result.
     */
    public List<TypedRow> executeShowTables(ShowTablesStatement stmt, QuerySession context) {
        UserIdentity user = context.userIdentity();
        var target = tableNamespace(stmt, context);
        String catalog = target.catalog();
        String schema = target.schema();
        CatalogAccess authority = currentAuthority(context);
        if (authority != null) {
            requireAuthorityCatalog(authority, catalog, context.tenantId());
        }
        ConnectorSession session = SessionContextConverter.toConnectorSession(context, catalog, schema);
        ConnectorMetadata metadata = ConnectorTableLookup.getMetadata(
                catalogRegistry, catalog, session);
        List<SchemaTableName> tables = metadata.listTables(
                session, Optional.of(schema));
        var rows = tableRows(tables.stream().map(SchemaTableName::table).toList(), name -> authority != null
                ? authority.canSelectTable(catalog, schema, name)
                : accessControl == null || user == null || canSelectTable(user, catalog, schema, name));
        return checkedRows(authority, catalog, context.tenantId(), rows);
    }

    /** The namespace selected by SHOW TABLES after session default resolution. */
    public record TableNamespace(String catalog, String schema) {}

    /** Resolve the user-selected namespace before either catalog reader can access it. */
    public static TableNamespace tableNamespace(ShowTablesStatement statement, QuerySession context) {
        var parts = statement.qualifiedName();
        if (parts.size() != 1 && parts.size() != 2) {
            throw new IllegalArgumentException("SHOW TABLES requires a schema or catalog.schema");
        }
        String schema = parts.get(parts.size() - 1);
        rejectReservedNamespace(schema, null);
        return new TableNamespace(parts.size() == 2 ? parts.get(0) : SessionTableNames.defaultCatalog(context), schema);
    }

    /** Ordinary table names in connector order, independently of the result transport. */
    public static List<String> tableNames(List<String> tables, java.util.function.Predicate<String> visible) {
        return visibleTables(tables, visible).toList();
    }

    private static java.util.stream.Stream<String> visibleTables(
            List<String> tables, java.util.function.Predicate<String> visible) {
        return tables.stream().filter(name -> !InternalNamespace.isReservedTable(name)).filter(visible);
    }

    /** Preserve authorized listing order and exclude internal generations on both SQL paths. */
    public static List<TypedRow> tableRows(List<String> names, java.util.function.Predicate<String> visible) {
        return visibleTables(names, visible)
                .map(name -> TypedRow.builder().putString("table_name", name).build()).toList();
    }

    private boolean canSelectTable(UserIdentity user, String catalog,
                                   String schema, String table) {
        try {
            accessControl.checkCanSelectFromTable(user, catalog, schema, table);
            return true;
        } catch (Exception e) {
            LOG.debug("event=table_filtered_by_access_control catalog={} schema={}"
                    + " table={} user={}", catalog, schema, table,
                    user != null ? user.principal() : "anonymous");
            return false;
        }
    }

    /** Describes a table in the current session context. */
    public List<TypedRow> executeDescribeTable(DescribeTableStatement stmt, QuerySession context) {
        var target = DescribeRelation.resolve(stmt, context);
        var ref = target.base();
        rejectReservedNamespace(ref.schema(), ref.table());
        CatalogAccess authority = currentAuthority(context);
        if (authority != null) {
            requireAuthorityCatalog(authority, ref.catalog(), context.tenantId());
            boolean allowed = target.relation().metadataKind().isPresent()
                    ? authority.canSelectTable(ref.catalog(), ref.schema(), ref.table())
                    : authority.canShowColumns(ref.catalog(), ref.schema(), ref.table());
            if (!allowed) {
                throw new AccessDeniedException("Table metadata access denied for '"
                        + ref.catalog() + "." + ref.schema() + "." + ref.table() + "'");
            }
        }
        ConnectorSession session = SessionContextConverter.toConnectorSession(context, ref.catalog(), ref.schema());
        var control = catalogRegistry.tableControl();
        var owned = control.enabled() ? control.findForRead(ref, "DESCRIBE") : Optional.<TableControlRecord>empty();
        ConnectorMetadata metadata = catalogRegistry.metadataForQuery(ref.catalog(), session);
        var discovered = metadata.discoverRelation(session, ref.schema(), target.relation());
        if (discovered == null) {
            throw new PangrovaException(PangrovaErrorCode.METADATA_TABLE_NOT_FOUND,
                    "Table not found: " + ref.catalog() + "." + ref.schema() + "." + target.relation().displayName());
        }
        var relation = new SchemaTableName(ref.schema(), target.relation().displayName());
        if (stmt.extended()) {
            var rows = executeExtendedDescribe(discovered, session, control, owned, ref, relation);
            return checkedRows(authority, ref.catalog(), context.tenantId(), rows);
        }
        ConnectorTableMetadata tableMeta;
        if (owned.isPresent()) {
            var record = owned.orElseThrow();
            var read = bindOwnedDescribe(metadata, discovered, session, control, record);
            tableMeta = read.declaration().requireExactDeclaration();
            control.requireReadOwner(record, "DESCRIBE");
        } else {
            tableMeta = metadata.getTableMetadata(session, discovered.handle());
            requireStillUncontrolled(control, ref);
        }
        requireDescribeRelation(tableMeta, relation);
        return checkedRows(authority, ref.catalog(), context.tenantId(), describeRows(tableMeta));
    }

    /** Render the same ordinary DESCRIBE result for any authorized exact table declaration. */
    public static List<TypedRow> describeRows(ConnectorTableMetadata tableMeta) {
        return tableMeta.typedColumns().stream()
                .map(col -> TypedRow.builder()
                        .putString("column_name", col.name())
                        .putString("data_type", declaredType(col))
                        .build())
                .toList();
    }

    /** Connector I/O may outlive a catalog revision, its ACL observation, or local readiness. */
    private List<TypedRow> checkedRows(CatalogAccess authority, String catalog, String tenant, List<TypedRow> rows) {
        if (authority != null) {
            requireAuthorityCatalog(authority, catalog, tenant);
            authority.requireLive();
        }
        return rows;
    }

    private static List<TypedRow> executeExtendedDescribe(ConnectorReadDiscovery discovered,
            ConnectorSession session, TableControlService control, Optional<TableControlRecord> owned,
            QualifiedTableName ref,
            SchemaTableName relation) {
        var selected = owned.map(record ->
                bindOwnedDescribe(discovered.metadata(), discovered, session, control, record))
                .orElseGet(() -> discovered.binder().bind(session, discovered.handle(), null));
        var tableMeta = selected.declaration().requireExactDeclaration();
        requireDescribeRelation(tableMeta, relation);
        requireDescribeOwner(control, owned, ref);
        var rows = describeExtended(discovered.metadata(), session, selected, tableMeta);
        // Verify the same immutable selection before publication, not a fresh named lookup.
        discovered.metadata().validateReadBinding(session, selected);
        requireDescribeOwner(control, owned, ref);
        return rows;
    }

    private static ConnectorReadSelection bindOwnedDescribe(ConnectorMetadata metadata,
            ConnectorReadDiscovery discovered, ConnectorSession session, TableControlService control,
            TableControlRecord record) {
        var read = discovered.binder().bind(session, discovered.handle(),
                identity -> control.requireReadIdentity(record, identity, "DESCRIBE"));
        control.requireReadIdentity(record, read.schemaIdentity().map(ConnectorReadSchemaIdentity::tableIdentity)
                .or(() -> metadata.getTableIdentity(session, discovered.handle())), "DESCRIBE");
        return read;
    }

    /**
     * The type as this engine declares the column: the parameterized declaration when the connector supplies
     * one, so a client reads {@code DECIMAL(10,2)} and {@code ARRAY(VARCHAR)} rather than {@code DECIMAL} and
     * {@code ARRAY}, and the canonical type name otherwise.
     *
     * <p>Publishing only the unparameterized name forced every client to re-derive the declared domain by
     * guessing, and a client cannot guess a precision that the declaration no longer carries.</p>
     */
    private static String declaredType(ConnectorTableMetadata.Column column) {
        org.pangrova.types.Type declared = column.parameterizedType();
        return declared == null ? column.type().name() : declared.getDisplayName();
    }

    private static void requireDescribeRelation(ConnectorTableMetadata metadata, SchemaTableName relation) {
        if (!metadata.table().equals(relation)) {
            throw new IllegalStateException("DESCRIBE declaration resolved another relation");
        }
    }

    private static void requireDescribeOwner(TableControlService control, Optional<TableControlRecord> owned,
            QualifiedTableName ref) {
        if (owned.isPresent()) {
            control.requireReadOwner(owned.orElseThrow(), "DESCRIBE");
        } else {
            requireStillUncontrolled(control, ref);
        }
    }

    private static void requireStillUncontrolled(TableControlService control, QualifiedTableName ref) {
        if (control.enabled() && control.find(ref.catalog(), ref.schema(), ref.table()).isPresent()) {
            throw new AccessDeniedException("DESCRIBE owner changed during metadata discovery");
        }
    }

    private static List<TypedRow> describeExtended(ConnectorMetadata metadata, ConnectorSession session,
            ConnectorReadSelection selected, ConnectorTableMetadata tableMeta) {
        var storage = FileColumnDeclaration.selectedStorage(tableMeta.typedColumns(),
                metadata.getFileColumnDeclarations(session, selected.handle()));
        return tableMeta.typedColumns().stream().map(column -> {
            var mode = storage.get(column.name());
            return TypedRow.builder().putString("column_name", column.name())
                    .putString("data_type", declaredType(column))
                    .putString("file_storage", mode == null ? null : mode.name())
                    .putString("write_default", ColumnDefaultDisplay.value(column)).build();
        }).toList();
    }

    private static void rejectReservedNamespace(String schema, String table) {
        if (InternalNamespace.isReservedSchema(schema) || InternalNamespace.isReservedTable(table)) {
            throw new AccessDeniedException(
                    "Direct access to the materialization namespace is forbidden");
        }
    }

    /**
     * Executes SHOW TABLE CONTROLS.
     *
     * <p>Without a scope this lists persisted LINKED/MANAGED records only. With a
     * catalog/schema scope the live catalog listing is merged in as OBSERVED rows;
     * a single-table scope additionally resolves that table's live identity and
     * version. OBSERVED rows are never persisted by this statement.</p>
     */
    public List<TypedRow> executeShowTableControls(
            ShowTableControlsStatement stmt, QuerySession context) {
        TableControlService control = catalogRegistry.tableControl();
        CatalogAccess authority = currentAuthority(context);
        List<String> scope = stmt.scope();
        if (scope.isEmpty()) {
            if (authority == null) {
                return control.listLive().stream().map(this::controlRow).toList();
            }
            String tenantId = context.tenantId();
            var visible = new TreeMap<String, CatalogSnapshot>();
            var results = control.listLive().stream()
                    .filter(record -> {
                        if (!authority.canSelectTable(record.catalog(), record.schema(), record.table())) {
                            return false;
                        }
                        visible.computeIfAbsent(record.catalog(), name -> {
                            var snapshot = authority.catalog(name).filter(value -> name.equals(value.name()))
                                    .orElseThrow(() -> new CatalogBackendException(
                                            "Meta catalog roster changed during metadata read: " + name));
                            requireVisibleRevision(snapshot, tenantId);
                            return snapshot;
                        });
                        return true;
                    })
                    .map(this::controlRow)
                    .toList();
            var snapshots = List.copyOf(visible.values());
            snapshots.forEach(snapshot -> requireVisibleRevision(snapshot, tenantId));
            projection.requireCurrent(tenantId, snapshots);
            authority.requireLive();
            return results;
        }
        String catalog = scope.size() == 1 ? SessionTableNames.defaultCatalog(context) : scope.get(0);
        String schema = scope.size() == 1 ? scope.get(0) : scope.get(1);
        String table = scope.size() == 3 ? scope.get(2) : null;
        if (authority != null) {
            requireAuthorityCatalog(authority, catalog, context.tenantId());
        }

        UserIdentity user = context.userIdentity();
        Map<String, TypedRow> rows = new TreeMap<>();
        Map<String, TableControlRecord> controlled = new TreeMap<>();
        for (TableControlRecord record : control.listLive(catalog)) {
            if (!record.schema().equals(schema)
                    || (table != null && !record.table().equals(table))
                    || !canViewTable(authority, user, catalog, schema, record.table())) {
                continue;
            }
            controlled.put(record.table(), record);
            rows.put(record.table(), controlRow(record));
        }

        ConnectorSession session = SessionContextConverter.toConnectorSession(context, catalog, schema);
        ConnectorMetadata metadata = ConnectorTableLookup.getMetadata(catalogRegistry, catalog, session);
        List<SchemaTableName> live = metadata.listTables(session, Optional.of(schema)).stream()
                .filter(t -> !InternalNamespace.isReservedTable(t.table()))
                .filter(t -> table == null || t.table().equals(table))
                .filter(t -> canViewTable(authority, user, catalog, schema, t.table()))
                .toList();
        for (SchemaTableName name : live) {
            if (controlled.containsKey(name.table())) {
                continue;
            }
            rows.put(name.table(), observedRow(
                    catalog, schema, name.table(), metadata, session, table != null));
        }
        // Controlled tables the catalog can no longer resolve stay visible so a
        // STALE/QUARANTINED record is never hidden by the live listing.
        return checkedRows(authority, catalog, context.tenantId(), List.copyOf(rows.values()));
    }

    private boolean canViewTable(CatalogAccess authority, UserIdentity user, String catalog,
                                 String schema, String table) {
        if (authority != null) {
            return authority.canSelectTable(catalog, schema, table);
        }
        return accessControl == null || user == null || canSelectTable(user, catalog, schema, table);
    }

    private TypedRow controlRow(TableControlRecord record) {
        var statistics = catalogRegistry.tableStatistics().fresh(record);
        return TypedRow.builder()
                .putString("catalog_name", record.catalog())
                .putString("schema_name", record.schema())
                .putString("table_name", record.table())
                .putString("ownership_mode", record.ownershipMode().name())
                .putString("state", record.state().name())
                .putString("table_id", record.tableId().toString())
                .putString("format", record.format())
                .putString("format_table_uuid", record.formatTableUuid())
                .putString("version_token", record.versionToken())
                .putLong("metadata_revision", record.metadataRevision())
                .putString("provenance", record.provenance().name())
                .putString("updated_at", record.updatedAt() == null
                        ? null : record.updatedAt().toString())
                .putLong("stats_version", statistics
                        .map(org.pangrova.table.api.statistics.TableControlStatistics::statsVersion)
                        .orElse(-1L))
                .putLong("stats_row_count", statistics
                        .map(stats -> stats.statistics().rowCount()).orElse(-1L))
                .putLong("stats_data_size", statistics
                        .map(stats -> stats.statistics().dataSize()).orElse(-1L))
                .putString("stats_computed_at", statistics
                        .map(stats -> stats.computedAt().toString()).orElse(null))
                .build();
    }

    private static TypedRow observedRow(String catalog, String schema, String table,
            ConnectorMetadata metadata, ConnectorSession session, boolean resolveIdentity) {
        String format = null;
        String formatUuid = null;
        String versionToken = null;
        if (resolveIdentity) {
            ConnectorTableHandle handle = metadata.getTableHandle(
                    session, new SchemaTableName(schema, table));
            if (handle != null) {
                Optional<TableIdentity> identity = metadata.getTableIdentity(session, handle);
                if (identity.isPresent()) {
                    format = identity.get().format();
                    formatUuid = identity.get().formatTableUuid();
                }
                versionToken = metadata.observeVersion(session, handle)
                        .map(TableVersionToken::token)
                        .orElse(null);
            }
        }
        return TypedRow.builder()
                .putString("catalog_name", catalog)
                .putString("schema_name", schema)
                .putString("table_name", table)
                .putString("ownership_mode", "OBSERVED")
                .putString("state", null)
                .putString("table_id", null)
                .putString("format", format)
                .putString("format_table_uuid", formatUuid)
                .putString("version_token", versionToken)
                .putLong("metadata_revision", 0L)
                .putString("provenance", "DISCOVERED")
                .putString("updated_at", null)
                .putLong("stats_version", -1L)
                .putLong("stats_row_count", -1L)
                .putLong("stats_data_size", -1L)
                .putString("stats_computed_at", null)
                .build();
    }

    /** Returns public deployment fields from the authorized tenant-visible revision. */
    public TypedRow describeCatalog(String name, QuerySession session) {
        CatalogAccess authority = currentAuthority(session);
        CatalogDescriptor descriptor;
        if (authority != null) {
            var snapshot = authority.catalog(name).filter(value -> name.equals(value.name())).orElseThrow(() ->
                    new CatalogAccessDeniedException("Catalog '" + name + "' not found"));
            if (!authority.canAccessCatalog(name)) {
                throw new AccessDeniedException("Catalog metadata access denied for '" + name + "'");
            }
            descriptor = requireProjectionMatches(snapshot, session.tenantId());
        } else {
            descriptor = catalogRegistry.requireVisibleDescriptor(name, session.tenantId());
        }
        // Connector-defined properties, comments and tenant bindings can contain secrets.
        // Only fixed deployment metadata crosses the public SQL boundary.
        var row = TypedRow.builder().putString("catalog_name", descriptor.name())
                .putString("catalog_type", descriptor.type().name())
                .putString("provider", descriptor.provider())
                .putString("catalog_state", descriptor.state().name())
                .putLong("revision", descriptor.revision()).build();
        if (authority != null) authority.requireLive();
        return row;
    }

    /** Lists locally registered catalogs, or the exact Meta-visible authorized roster. */
    public List<TypedRow> executeShowCatalogs(QuerySession context) {
        if (catalogAuthority == null) return catalogRows(catalogRegistry.listCatalogNames());
        return executeShowCatalogs(context, catalogAuthority, projection);
    }

    /** Use one current ACL observation and the selected projection without opening connector handles. */
    public static List<TypedRow> executeShowCatalogs(QuerySession context, CatalogMetadataAuthority authority,
            CatalogProjection projection) {
        return CatalogRootNames.readProjected(requireAccess(context, authority), projection, context.tenantId(),
                ShowDescribeExecutor::catalogRows);
    }

    private static List<TypedRow> catalogRows(List<String> names) {
        return names.stream().map(name -> TypedRow.builder().putString("catalog_name", name).build()).toList();
    }

    private CatalogAccess currentAuthority(QuerySession context) {
        return catalogAuthority == null ? null : requireAccess(context, catalogAuthority);
    }

    private static CatalogAccess requireAccess(QuerySession context, CatalogMetadataAuthority authority) {
        if (context == null || context.tenantId() == null || context.tenantId().isBlank()
                || context.userIdentity() == null || context.userIdentity().principal() == null
                || context.userIdentity().principal().isBlank()) {
            throw new AccessDeniedException(
                    "Authenticated tenant and principal are required for catalog metadata");
        }
        String claim = context.userIdentity().attributes().get("tenant_id");
        if (claim != null && !claim.equals(context.tenantId())) {
            throw new AccessDeniedException("Catalog metadata requires the authenticated tenant");
        }
        return Objects.requireNonNull(authority.read(context.tenantId(), context.userIdentity().principal()),
                "Missing catalog ACL observation");
    }

    private void requireAuthorityCatalog(CatalogAccess authority, String catalog, String tenantId) {
        var snapshot = authority.catalog(catalog).filter(value -> catalog.equals(value.name())).orElseThrow(() ->
                new CatalogAccessDeniedException("Catalog '" + catalog + "' not found"));
        requireProjectionMatches(snapshot, tenantId);
    }

    private CatalogDescriptor requireProjectionMatches(CatalogSnapshot snapshot, String tenantId) {
        var descriptor = requireVisibleRevision(snapshot, tenantId);
        projection.requireCurrent(tenantId, List.of(snapshot));
        return descriptor;
    }

    private CatalogDescriptor requireVisibleRevision(CatalogSnapshot snapshot, String tenantId) {
        CatalogDescriptor descriptor;
        try {
            descriptor = catalogRegistry.requireVisibleDescriptor(snapshot.name(), tenantId);
        } catch (RuntimeException failure) {
            throw new CatalogBackendException(
                    "Meta catalog baseline projection is missing catalog '" + snapshot.name() + "'", failure);
        }
        if (!snapshot.matches(descriptor)) {
            throw new CatalogBackendException(
                    "Meta catalog baseline projection differs from current Meta catalog '"
                            + snapshot.name() + "'");
        }
        return descriptor;
    }
}
