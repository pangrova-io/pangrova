package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metastore.client.SourceCatalogAclView;
import org.pangrova.security.api.authorization.AccessControl;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.mask.TableColumnMasks;
import org.pangrova.server.coordinator.http.endpoint.catalog.CatalogMetadataReadAuthority;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Access control for Coordinator Meta mode. Volume/Stage and storage-profile
 * decisions come from the authoritative Meta SourceAuthority ACL observation;
 * every other domain keeps its existing injected authorization provider without
 * adding a second FILE grant cache.
 */
final class CoordinatorMetaFileAccessControl implements AccessControl, CatalogMetadataReadAuthority {
    private final CoordinatorMetaFileAuthority fileAuthority;
    private final AccessControl delegate;

    CoordinatorMetaFileAccessControl(CoordinatorMetaFileAuthority fileAuthority, AccessControl delegate) {
        this.fileAuthority = Objects.requireNonNull(fileAuthority, "fileAuthority");
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    private CatalogMetadataReadAuthority metadata() {
        if (delegate instanceof CatalogMetadataReadAuthority authority) return authority;
        throw new AuthorizationDeniedException("Missing catalog metadata authority");
    }

    @Override
    public void requireMetadataRead(UserIdentity user, String tenant, CatalogDescriptor catalog,
            String schema, String table, TableIdentity identity) {
        metadata().requireMetadataRead(user, tenant, catalog, schema, table, identity);
    }

    @Override
    public Optional<List<String>> visibleSchemas(UserIdentity user, String tenant, CatalogDescriptor catalog) {
        return metadata().visibleSchemas(user, tenant, catalog);
    }

    @Override
    public Optional<Declarations> declarations(UserIdentity user, String tenant, CatalogDescriptor catalog,
            String schema) {
        return metadata().declarations(user, tenant, catalog, schema);
    }

    @Override
    public ReadAuthorization beginReadAuthorization(UserIdentity user) {
        return delegate.beginReadAuthorization(user);
    }

    @Override
    public ReadAuthorization beginReadAuthorization(UserIdentity user,
            Set<org.pangrova.security.api.authorization.TableReadPolicySource.Target> metadataTargets) {
        return delegate.beginReadAuthorization(user, metadataTargets);
    }

    @Override
    public void checkCanAccessCatalog(UserIdentity user, String catalog) {
        delegate.checkCanAccessCatalog(user, catalog);
    }

    @Override
    public void checkCanCreateCatalog(UserIdentity user, String catalog) {
        delegate.checkCanCreateCatalog(user, catalog);
    }

    @Override
    public void checkCanDropCatalog(UserIdentity user, String catalog) {
        delegate.checkCanDropCatalog(user, catalog);
    }

    @Override
    public void checkCanAlterCatalog(UserIdentity user, String catalog) {
        delegate.checkCanAlterCatalog(user, catalog);
    }

    @Override
    public void checkCanAccessSchema(UserIdentity user, String catalog, String schema) {
        delegate.checkCanAccessSchema(user, catalog, schema);
    }

    @Override
    public void checkCanCreateSchema(UserIdentity user, String catalog, String schema) {
        delegate.checkCanCreateSchema(user, catalog, schema);
    }

    @Override
    public void checkCanDropSchema(UserIdentity user, String catalog, String schema) {
        delegate.checkCanDropSchema(user, catalog, schema);
    }

    @Override
    public void checkCanAlterSchema(UserIdentity user, String catalog, String schema) {
        delegate.checkCanAlterSchema(user, catalog, schema);
    }

    @Override
    public void checkCanShowSchemas(UserIdentity user, String catalog) {
        delegate.checkCanShowSchemas(user, catalog);
    }

    @Override
    public void checkCanShowTables(UserIdentity user, String catalog, String schema) {
        delegate.checkCanShowTables(user, catalog, schema);
    }

    @Override
    public void checkCanReferenceSource(UserIdentity user, String tenant, String catalog, String schema,
            String table) {
        delegate.checkCanReferenceSource(user, tenant, catalog, schema, table);
    }

    @Override
    public void checkRetainedEventHistory(UserIdentity user, String tenant, String catalog, String schema,
            String table, boolean merge) {
        delegate.checkRetainedEventHistory(user, tenant, catalog, schema, table, merge);
    }

    @Override
    public void checkQualityRun(UserIdentity user, String tenant, String catalog, String schema,
            String table) {
        delegate.checkQualityRun(user, tenant, catalog, schema, table);
    }

    @Override
    public void checkQualityRuleMetadata(UserIdentity user, String tenant, String catalog,
            String schema, String table, boolean mutation) {
        delegate.checkQualityRuleMetadata(user, tenant, catalog, schema, table, mutation);
    }

    @Override
    public void checkCanSelectFromTable(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanSelectFromTable(user, catalog, schema, table);
    }

    @Override
    public void checkCanReadTableMetadata(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanReadTableMetadata(user, catalog, schema, table);
    }

    @Override
    public void checkCanInsertIntoTable(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanInsertIntoTable(user, catalog, schema, table);
    }

    @Override
    public void checkCanUpdateTable(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanUpdateTable(user, catalog, schema, table);
    }

    @Override
    public void checkCanDeleteFromTable(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanDeleteFromTable(user, catalog, schema, table);
    }

    @Override
    public void checkCanCreateTable(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanCreateTable(user, catalog, schema, table);
    }

    @Override
    public void checkCanDropTable(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanDropTable(user, catalog, schema, table);
    }

    @Override
    public void checkCanAlterTable(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanAlterTable(user, catalog, schema, table);
    }

    @Override
    public void checkCanRenameTable(UserIdentity user, String catalog, String schema, String oldTable,
            String newCatalog, String newSchema, String newTable) {
        delegate.checkCanRenameTable(user, catalog, schema, oldTable, newCatalog, newSchema, newTable);
    }

    @Override
    public void checkCanShowColumns(UserIdentity user, String catalog, String schema, String table) {
        delegate.checkCanShowColumns(user, catalog, schema, table);
    }

    @Override
    public void checkCanSelectFromColumns(UserIdentity user, String catalog, String schema,
            String table, Set<String> columns) {
        delegate.checkCanSelectFromColumns(user, catalog, schema, table, columns);
    }

    @Override
    public Optional<String> getRowFilter(UserIdentity user, String catalog, String schema, String table) {
        return delegate.getRowFilter(user, catalog, schema, table);
    }

    @Override
    public TableColumnMasks getColumnMasks(UserIdentity user, String catalog, String schema, String table) {
        return delegate.getColumnMasks(user, catalog, schema, table);
    }

    @Override
    public void checkCanCreateVolume(UserIdentity user, String catalog, String schema,
            String name, boolean external) {
        fileAuthority.require(user, SourceCatalogAclView.FileCheck.volume(
                external ? "CREATE_EXTERNAL_VOLUME" : "CREATE_VOLUME", catalog, schema, null));
    }

    @Override
    public void checkCanReadVolume(UserIdentity user, String catalog, String schema, String name) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.volume("READ_VOLUME", catalog, schema, name));
    }

    @Override
    public void checkCanWriteVolume(UserIdentity user, String catalog, String schema, String name) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.volume("WRITE_VOLUME", catalog, schema, name));
    }

    @Override
    public void checkCanManageVolume(UserIdentity user, String catalog, String schema, String name) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.volume("MANAGE_VOLUME", catalog, schema, name));
    }

    @Override
    public void checkCanCreateStage(UserIdentity user, String catalog, String schema, String name) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.stage("CREATE_STAGE", catalog, schema, null));
    }

    @Override
    public void checkCanUseStage(UserIdentity user, String catalog, String schema, String name) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.stage("USAGE_STAGE", catalog, schema, name));
    }

    @Override
    public void checkCanReadStage(UserIdentity user, String catalog, String schema, String name) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.stage("READ_STAGE", catalog, schema, name));
    }

    @Override
    public void checkCanWriteStage(UserIdentity user, String catalog, String schema, String name) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.stage("WRITE_STAGE", catalog, schema, name));
    }

    @Override
    public void checkCanManageStage(UserIdentity user, String catalog, String schema, String name) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.stage("OWNER", catalog, schema, name));
    }

    @Override
    public void checkCanViewStorageProfile(UserIdentity user, String profileName) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.storageProfile("VIEW_STORAGE_PROFILE", profileName));
    }

    @Override
    public void checkCanManageStorageProfile(UserIdentity user, String profileName) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.storageProfile("MANAGE_STORAGE_PROFILE", profileName));
    }

    @Override
    public void checkCanReadStorageProfile(UserIdentity user, String profileName) {
        fileAuthority.require(user,
                SourceCatalogAclView.FileCheck.storageProfile("READ_STORAGE_PROFILE", profileName));
    }

    @Override
    public void checkCanUseModel(UserIdentity user, String modelName) {
        delegate.checkCanUseModel(user, modelName);
    }

    @Override
    public void checkCanManageModel(UserIdentity user, String modelName) {
        delegate.checkCanManageModel(user, modelName);
    }

    @Override
    public void checkCanCreateView(UserIdentity user, String catalog, String schema, String view,
            boolean replace) {
        delegate.checkCanCreateView(user, catalog, schema, view, replace);
    }

    @Override
    public void checkCanDropView(UserIdentity user, String catalog, String schema, String view) {
        delegate.checkCanDropView(user, catalog, schema, view);
    }
}
