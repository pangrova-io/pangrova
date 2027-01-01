package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.coordinator.query.statement.ShowDescribeExecutor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.SourceCatalogAclView.Check;
import org.pangrova.metastore.client.SourceCatalogAclView.ManagedDdl;
import org.pangrova.metastore.client.SourceCatalogAclView.Privilege;
import org.pangrova.protocol.catalog.PaimonMutationActions;
import org.pangrova.protocol.catalog.enums.PaimonFixedWriteMode;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.authorization.TableReadPolicySource;
import org.pangrova.security.api.authorization.TableReadPolicySource.MetadataScope;
import org.pangrova.security.api.authorization.TableReadPolicySource.Target;
import org.pangrova.security.api.exception.AccessDeniedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.TableColumnMasks;
import org.pangrova.server.coordinator.bootstrap.catalog.MetaCatalogDeploymentProjection;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogMetadataReadAuthority;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Metadata privileges attested by a live Meta catalog ACL. A metadata SELECT
 * grant never substitutes for table data, row filters, masks or a write policy.
 * QueryFileServices separately binds the selected FILE authority.
 */
final class CoordinatorMetaAccessControl implements AccessControl, CatalogMetadataReadAuthority {
    private final CoordinatorMetaCatalogAuthority catalogs;
    private final Optional<MetaIcebergPlanningRead> declarations;

    CoordinatorMetaAccessControl(CoordinatorMetaCatalogAuthority catalogs) {
        this(catalogs, Optional.empty());
    }

    CoordinatorMetaAccessControl(CoordinatorMetaCatalogAuthority catalogs,
            Optional<MetaIcebergPlanningRead> declarations) {
        this.catalogs = Objects.requireNonNull(catalogs, "catalogs");
        this.declarations = Objects.requireNonNull(declarations);
    }

    CoordinatorMetaCatalogAuthority catalogAuthority() {
        return catalogs;
    }

    @Override
    public void checkCanUseModel(UserIdentity user, String modelName) {
        requireTarget(modelName);
        catalogs.requireModel(user, modelName, false);
    }

    @Override
    public void checkCanManageModel(UserIdentity user, String modelName) {
        requireTarget(modelName);
        catalogs.requireModel(user, modelName, true);
    }

    @Override
    public void checkCanAccessCatalog(UserIdentity user, String catalog) {
        requireTarget(catalog);
        require(catalogs.authorized(user, new Check(Privilege.SELECT, catalog, null, null)), "catalog SELECT");
    }

    @Override
    public void checkCanAccessSchema(UserIdentity user, String catalog, String schema) {
        requireTarget(catalog, schema);
        require(catalogs.authorized(user, new Check(Privilege.SELECT, catalog, schema, null)), "schema SELECT");
    }

    @Override
    public void checkCanShowSchemas(UserIdentity user, String catalog) {
        requireTarget(catalog);
        require(catalogs.authorized(user, new Check(Privilege.SHOW_SCHEMAS, catalog, null, null)), "SHOW_SCHEMAS");
    }

    @Override
    public void checkCanShowTables(UserIdentity user, String catalog, String schema) {
        requireTarget(catalog, schema);
        require(catalogs.authorized(user, new Check(Privilege.SHOW_TABLES, catalog, schema, null)), "SHOW_TABLES");
    }

    @Override
    public void checkCanShowColumns(UserIdentity user, String catalog, String schema, String table) {
        requireTarget(catalog, schema, table);
        require(catalogs.authorized(user, new Check(Privilege.SHOW_COLUMNS, catalog, schema, table)), "SHOW_COLUMNS");
    }

    private static void requireTarget(String... names) {
        for (String name : names) {
            if (name == null || name.isBlank() || "*".equals(name) || name.indexOf('\0') >= 0) {
                throw new AuthorizationDeniedException("An exact catalog metadata target is required");
            }
        }
    }

    private static void require(boolean granted, String privilege) {
        if (!granted) {
            throw new AuthorizationDeniedException("Meta catalog ACL does not grant " + privilege);
        }
    }

    private static AuthorizationDeniedException unsupported(String capability) {
        return new AuthorizationDeniedException("Meta authorization does not cover " + capability);
    }

    @Override
    public void checkCanReferenceSource(UserIdentity user, String tenant, String catalog, String schema,
            String table) {
        requireTarget(catalog, schema, table);
        catalogs.requireSourceReference(user, tenant, catalog, schema, table);
    }

    @Override
    public void checkRetainedEventHistory(UserIdentity user, String tenant, String catalog,
            String schema, String table, boolean merge) {
        requireTarget(catalog, schema, table);
        if (user == null || tenant == null || !tenant.equals(user.attributes().getOrDefault("tenant_id", tenant))) {
            throw new AccessDeniedException("An authenticated event history tenant is required");
        }
        var access = catalogs.read(tenant, user.principal());
        var deployment = access.catalog(catalog).filter(c -> "lance".equals(c.provider()))
                .orElseThrow(() -> unsupported("event history"));
        require(access.canSelectTable(catalog, schema, table), "event SELECT");
        var request = org.pangrova.protocol.meta.v1.ReadRealtimeEventPublicationRequest.newBuilder()
                .setTenant(tenant).setPrincipal(user.principal()).setCatalog(catalog).setSchema(schema).setTable(table)
                .setCatalogIncarnation(deployment.incarnationId()).setCatalogRevision(deployment.revision())
                .setResolveAuthorizationRevision(access.revision()).build();
        var runtime = access.runtime();
        var call = new org.pangrova.metastore.client.RealtimeEventPostingClient.Call(
                runtime.sourceActor(access.deadline()), access.deadline(), access.workflow());
        require(runtime.streamDefinitions().eventPostings().permitsHistory(call, request, merge),
                merge ? "unrestricted event SELECT and ALTER" : "unrestricted event SELECT");
        access.requireLive();
    }

    @Override
    public void checkQualityRun(UserIdentity user, String tenant, String catalog, String schema,
            String table) {
        requireTarget(catalog, schema, table);
        var access = catalogs.qualityAccess(user, tenant, catalog, schema, false);
        if (!access.canAccessSchema(catalog, schema) || !access.canSelectTable(catalog, schema, table)) {
            throw new AuthorizationDeniedException("Missing quality run SELECT privilege");
        }
        access.requireLive();
    }

    @Override
    public void checkQualityRuleMetadata(UserIdentity user, String tenant, String catalog,
            String schema, String table, boolean mutation) {
        requireTarget(catalog, schema, table);
        catalogs.qualityAccess(user, tenant, catalog, schema, mutation);
    }

    @Override
    public ReadAuthorization beginReadAuthorization(UserIdentity user) {
        return new MetaTableReadAuthorization(user, catalogs);
    }

    @Override
    public ReadAuthorization beginReadAuthorization(UserIdentity user, Set<TableReadPolicySource.Target> targets) {
        if (targets.isEmpty()) return beginReadAuthorization(user);
        return new MetaTableReadAuthorization(user, catalogs,
                MetaReadPolicyScopes.bind(targets, declarations.orElseThrow(() -> unsupported("table metadata"))));
    }

    // Only a compiled physical selection can enter the policy pass. Direct name checks remain closed.
    @Override
    public void checkCanSelectFromTable(UserIdentity user, String catalog, String schema, String table) {
        throw unsupported("table data");
    }

    @Override
    public void checkCanReadTableMetadata(UserIdentity user, String catalog, String schema, String table) {
        throw unsupported("unfiltered table metadata");
    }

    /**
     * One fresh Meta-authorized metadata-read decision for the REST catalog boundary.
     * Catalog/schema targets validate the current tenant, live ACL and exact deployment; a table
     * target additionally requires base-table SELECT, and a resolved table identity binds the
     * current unfiltered-metadata policy of the typed Meta owner before metadata is returned.
     */
    @Override
    public void requireMetadataRead(UserIdentity user, String tenant, CatalogDescriptor catalog,
            String schema, String table, TableIdentity identity) {
        var access = metadataAccess(user, tenant, catalog, schema, table, identity);
        if (identity == null) return;
        if (!identity.hasFormatUuid() || identity.location().isBlank()) {
            throw new AuthorizationDeniedException("REST table metadata requires a stable table identity");
        }
        if (MetaCatalogDeploymentProjection.managedPaimon(catalog)) {
            var key = new QualifiedTableName(catalog.name(), schema, table);
            var current = paimon().metadataIdentity(access, key);
            if (!current.equals(identity)) {
                throw new AuthorizationDeniedException("Managed Paimon metadata identity changed");
            }
            return;
        }
        if (MetaCatalogDeploymentProjection.managedIceberg(catalog)) {
            if (!ConnectorFormat.ICEBERG.formatName().equals(identity.format()) || declarations.isEmpty()) {
                throw new AuthorizationDeniedException("Managed Iceberg metadata policy authority is unavailable");
            }
            var scope = new MetadataScope(new SourceCatalogDeployment(catalog.name(),
                    catalog.incarnationId(), catalog.revision()), tenant, identity);
            var target = new Target(catalog.name(), schema, table, Optional.of(scope));
            var scopes = MetaReadPolicyScopes.bind(Set.of(target), declarations.orElseThrow());
            var authorization = new MetaTableReadAuthorization(user, catalogs, access, scopes);
            authorization.requireUnfilteredMetadata(catalog.name(), schema, table);
            access.requireLive();
            return;
        }
        if ("iceberg".equals(catalog.provider())
                && ConnectorFormat.ICEBERG.formatName().equals(identity.format())) {
            // External Iceberg catalogs retain their own catalog authority and have no managed table policy scope.
            access.requireLive();
            return;
        }
        throw new AuthorizationDeniedException("Meta catalog ACL does not cover unfiltered metadata for provider "
                + catalog.provider());
    }

    private MetaPaimonRead paimon() {
        return catalogs.paimon().orElseThrow(() -> unsupported("Paimon metadata"));
    }

    @Override
    public Optional<List<String>> visibleSchemas(UserIdentity user, String tenant, CatalogDescriptor catalog) {
        if (!MetaCatalogDeploymentProjection.managedPaimon(catalog)) return Optional.empty();
        var access = metadataAccess(user, tenant, catalog, null, null, null);
        require(access.canShowSchemas(catalog.name()), "SHOW_SCHEMAS");
        var snapshot = access.catalog(catalog.name()).orElseThrow(() -> unsupported("Paimon metadata"));
        var names = ShowDescribeExecutor.schemaNames(access.visibleNames(snapshot, Optional.empty()),
                schema -> access.canAccessSchema(catalog.name(), schema));
        paimon().projection().requireCurrent(tenant, List.of(snapshot));
        access.requireLive();
        return Optional.of(names);
    }

    @Override
    public Optional<Declarations> declarations(UserIdentity user, String tenant, CatalogDescriptor catalog,
            String schema) {
        if (!MetaCatalogDeploymentProjection.managedPaimon(catalog)) return Optional.empty();
        requireTarget(schema);
        var access = metadataAccess(user, tenant, catalog, schema, null, null);
        return Optional.of(paimon().declarations(catalogs, access, catalog.name(), schema));
    }

    private CoordinatorMetaCatalogAuthority.Access metadataAccess(UserIdentity user, String tenant,
            CatalogDescriptor catalog, String schema, String table, TableIdentity identity) {
        if (user == null || user.principal() == null || user.principal().isBlank()
                || tenant == null || tenant.isBlank() || catalog == null) {
            throw new AccessDeniedException(
                    "REST catalog metadata read requires an authenticated tenant and principal");
        }
        String claim = user.attributes().get("tenant_id");
        if (claim != null && !claim.equals(tenant)) {
            throw new AccessDeniedException(
                    "Authenticated tenant differs from the catalog metadata read tenant");
        }
        if (schema == null && (table != null || identity != null)
                || schema != null && table == null && identity != null) {
            throw new AuthorizationDeniedException("An exact REST catalog metadata target is required");
        }
        requireTarget(catalog.name());
        if (schema != null) requireTarget(schema);
        if (table != null) requireTarget(table);
        var access = catalogs.read(tenant, user.principal());
        if (!tenant.equals(access.tenant()) || !user.principal().equals(access.principal())) {
            throw new AccessDeniedException("Meta catalog ACL observation differs from the authenticated caller");
        }
        var snapshot = access.catalog(catalog.name()).orElseThrow(() ->
                new AuthorizationDeniedException("Meta catalog deployment is not current for this metadata read"));
        if (!snapshot.matches(catalog)) {
            throw new AuthorizationDeniedException("Meta catalog deployment changed during this metadata read");
        }
        if (declarations.isPresent()) {
            declarations.orElseThrow().projection().requireCurrent(tenant, List.of(snapshot));
        }
        if (!access.canAccessCatalog(catalog.name())) {
            throw new AuthorizationDeniedException("Meta catalog ACL does not grant catalog access");
        }
        if (schema != null && !access.canAccessSchema(catalog.name(), schema)) {
            throw new AuthorizationDeniedException("Meta catalog ACL does not grant schema access");
        }
        if (table != null && !access.canSelectTable(catalog.name(), schema, table)) {
            throw new AuthorizationDeniedException("Meta catalog ACL does not grant base-table SELECT");
        }
        access.requireLive();
        return access;
    }

    @Override
    public void checkCanSelectFromColumns(UserIdentity user, String catalog, String schema,
            String table, Set<String> columns) {
        throw unsupported("column data");
    }

    @Override
    public Optional<String> getRowFilter(UserIdentity user, String catalog, String schema, String table) {
        throw unsupported("row filtering");
    }

    @Override
    public TableColumnMasks getColumnMasks(UserIdentity user, String catalog, String schema, String table) {
        throw unsupported("column masking");
    }

    @Override
    public void checkCanCreateCatalog(UserIdentity user, String catalog) {
        requireTarget(catalog);
        if (!catalogs.requireCreate(user, catalog).runtime().hasCatalogConfigProvider()) {
            throw unsupported("CREATE CATALOG");
        }
    }

    @Override
    public void checkCanDropCatalog(UserIdentity user, String catalog) {
        requireTarget(catalog);
        catalogs.requireDrop(user, catalog);
    }

    @Override
    public void checkCanAlterCatalog(UserIdentity user, String catalog) {
        requireTarget(catalog);
        if (!catalogs.requireAlter(user, catalog).runtime().hasCatalogConfigProvider()) {
            throw unsupported("ALTER CATALOG");
        }
    }

    @Override
    public void checkCanCreateSchema(UserIdentity user, String catalog, String schema) {
        requireTarget(catalog, schema);
        require(catalogs.read(user).canManage(ManagedDdl.CREATE_SCHEMA, catalog, schema), "CREATE_SCHEMA");
    }

    @Override
    public void checkCanDropSchema(UserIdentity user, String catalog, String schema) {
        requireTarget(catalog, schema);
        require(catalogs.read(user).canManage(ManagedDdl.DROP_SCHEMA, catalog, schema), "DROP_SCHEMA");
    }

    @Override
    public void checkCanAlterSchema(UserIdentity user, String catalog, String schema) {
        requireTarget(catalog, schema);
        require(catalogs.read(user).canManage(ManagedDdl.ALTER_SCHEMA, catalog, schema), "ALTER_SCHEMA");
    }

    @Override
    public void checkExternalRegistration(UserIdentity user, String catalog, String schema,
            String table, boolean register) {
        requireTarget(catalog, schema, table);
        require(catalogs.read(user).canChangeRegistration(catalog, schema, register),
                register ? "REGISTER TABLE" : "UNREGISTER TABLE");
    }

    @Override
    public void checkCanCreateTable(UserIdentity user, String catalog, String schema, String table) {
        requireTarget(catalog, schema, table);
        require(catalogs.read(user).canManage(ManagedDdl.CREATE_TABLE, catalog, schema), "CREATE_TABLE");
    }

    @Override
    public void checkCanDropTable(UserIdentity user, String catalog, String schema, String table) {
        requireTarget(catalog, schema, table);
        require(catalogs.read(user).canManage(ManagedDdl.DROP, catalog, schema), "DROP_TABLE");
    }

    @Override
    public void checkCanAlterTable(UserIdentity user, String catalog, String schema, String table) {
        requireTarget(catalog, schema, table);
        require(catalogs.read(user).canManage(ManagedDdl.ALTER, catalog, schema), "ALTER_TABLE");
    }

    @Override
    public void checkCanRenameTable(UserIdentity user, String catalog, String schema, String oldTable,
            String newCatalog, String newSchema, String newTable) {
        requireTarget(catalog, schema, oldTable, newCatalog, newSchema, newTable);
        require(catalog.equals(newCatalog), "same-catalog RENAME_TABLE");
        var access = catalogs.read(user);
        require(access.canManage(ManagedDdl.RENAME_TABLE, catalog, schema)
                && access.canManage(ManagedDdl.RENAME_TABLE, newCatalog, newSchema)
                && access.canManage(ManagedDdl.CREATE_TABLE, newCatalog, newSchema), "RENAME_TABLE");
    }

    @Override
    public void checkCanInsertIntoTable(UserIdentity user, String catalog, String schema, String table) {
        requireTarget(catalog, schema, table);
        catalogs.requireInsert(user, catalog, schema);
    }

    @Override
    public void checkCanUpdateTable(UserIdentity user, String catalog, String schema, String table) {
        // Only the matching clause of a foreground MERGE can reach managed write allocation.
        requireMutationAction(user, catalog, schema, table, new PaimonMutationActions(
                PaimonFixedWriteMode.PRIMARY_KEY_MERGE, PaimonMutationActions.UPDATE));
    }

    @Override
    public void checkCanDeleteFromTable(UserIdentity user, String catalog, String schema, String table) {
        requireMutationAction(user, catalog, schema, table, new PaimonMutationActions(
                PaimonFixedWriteMode.PRIMARY_KEY_DELETE, PaimonMutationActions.DELETE));
    }

    private void requireMutationAction(UserIdentity user, String catalog, String schema, String table,
            PaimonMutationActions actions) {
        requireTarget(catalog, schema, table);
        catalogs.requirePaimonAction(user, new MetaPaimonMutationPolicy(actions,
                new QualifiedTableName(catalog, schema, table)));
    }

    @Override
    public void checkCanCreateView(UserIdentity user, String catalog, String schema, String view, boolean replace) {
        throw unsupported("CREATE VIEW");
    }

    @Override
    public void checkCanDropView(UserIdentity user, String catalog, String schema, String view) {
        throw unsupported("DROP VIEW");
    }
}
