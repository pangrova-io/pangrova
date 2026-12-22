package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.protocol.catalog.LanceOrdinaryFileAuthority;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;

/** Current deployment, tenant and policy checks shared by catalog-owned publication transactions. */
final class JdbcCatalogWriteGuard {
    private final SourceCatalogDeployment deployment;
    private final CurrentModelAuthority modelAuthority;
    private final TableControlWriteAuthority writeAuthority;

    JdbcCatalogWriteGuard(SourceCatalogDeployment deployment, CurrentModelAuthority modelAuthority,
            TableControlWriteAuthority writeAuthority) {
        this.deployment = Objects.requireNonNull(deployment);
        this.modelAuthority = Objects.requireNonNull(modelAuthority);
        this.writeAuthority = Objects.requireNonNull(writeAuthority);
    }

    void requireCatalog(Connection connection, String tenant) throws SQLException {
        requireCatalog(connection, tenant, deployment);
    }

    static void requireCatalog(Connection connection, String tenant, SourceCatalogDeployment deployment)
            throws SQLException {
        if (tenant == null || tenant.isBlank()) throw new IllegalArgumentException("A tenant is required");
        try (var statement = connection.prepareStatement("SELECT incarnation_id,revision,state,"
            + "(allowed_tenants IS NULL OR allowed_tenants='[]'::jsonb OR allowed_tenants ?? ?) AS allowed "
            + "FROM catalog_definitions WHERE name=? FOR SHARE")) {
            statement.setString(1, tenant);
            statement.setString(2, deployment.catalog());
            try (var result = statement.executeQuery()) {
                if (!result.next() || !deployment.incarnation().equals(result.getString("incarnation_id"))
                    || deployment.revision() != result.getLong("revision")
                    || !"ACTIVE".equals(result.getString("state")) || !result.getBoolean("allowed")) {
                    throw new SecurityException("Managed source catalog deployment or tenant is no longer current");
                }
            }
        }
    }

    /** Reconstruct the unresolved catalog declaration after requireCatalog locks this exact deployment. */
    SourceCatalogDeclaration currentDeclaration(Connection connection) throws SQLException {
        return currentDeclaration(connection, deployment);
    }

    /** The caller must already hold the exact current deployment lock. */
    static SourceCatalogDeclaration currentDeclaration(Connection connection, SourceCatalogDeployment deployment)
            throws SQLException {
        try (var read = connection.prepareStatement(
                "SELECT provider,properties,allowed_tenants,storage_contract FROM catalog_definitions "
                    + "WHERE name=? AND incarnation_id=? AND revision=?")) {
            read.setString(1, deployment.catalog());
            read.setString(2, deployment.incarnation());
            read.setLong(3, deployment.revision());
            try (var row = read.executeQuery()) {
                if (!row.next()) throw new SecurityException("Catalog descriptor is no longer current");
                var properties = CanonicalJsonMapper.readValue(row.getString(2),
                        new com.fasterxml.jackson.core.type.TypeReference<java.util.Map<String, String>>() {});
                String allowed = row.getString(3);
                var tenants = allowed == null ? java.util.Set.<String>of()
                        : CanonicalJsonMapper.readValue(allowed,
                            new com.fasterxml.jackson.core.type.TypeReference<java.util.Set<String>>() {});
                String storageJson = row.getString(4);
                var storage = storageJson == null ? null : CanonicalJsonMapper.readValue(storageJson,
                        org.pangrova.connector.api.metadata.ConnectorStorageContract.class);
                return new SourceCatalogDeclaration(deployment, row.getString(1), properties, tenants, storage);
            } catch (com.fasterxml.jackson.core.JsonProcessingException failure) {
                throw new IllegalStateException("Invalid stored catalog deployment declaration", failure);
            }
        }
    }

    void requireWriteAuthority(Connection connection, WriteCommitEntry intent) throws SQLException {
        requireWriteAuthority(connection, intent.principal(), intent.tenantId(), intent.catalogName(),
                intent.tableName(), intent.authorizationReceipt());
    }

    void requireWriteAuthority(Connection connection, String principal, String tenant, String catalog, String table,
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt) throws SQLException {
        var scope = requireCanonicalWriteReceipt(receipt);
        JdbcTenantStore.requireDeferredTenant(connection, principal, tenant, scope);
        writeAuthority.requireCurrent(connection, principal, scope);
        scope.definitionSnapshot().ifPresent(definition -> {
            if (!definition.declaration().table().catalog().equals(catalog)
                || !(definition.declaration().table().schema() + "." + definition.declaration().table().table())
                .equals(table)) {
                throw new SecurityException("Source write definition receipt targets another table");
            }
        });
        if (scope.definitionSnapshot().isPresent()) {
            modelAuthority.requireCurrent(connection, principal, scope.definitionSnapshot().orElseThrow().models());
        }
    }

    /** Original event-table output admits immutable INSERT rows only; the business CDC privileges remain separate. */
    void requireRealtimeEventAuthority(Connection connection, String principal, String tenant, String catalog,
            String table, org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt) throws SQLException {
        var scope = requireCanonicalWriteReceipt(receipt);
        if (receipt.declaration().hasGeneratedColumns() || scope.permissions().stream().noneMatch(permission ->
                permission.privilege() == org.pangrova.security.api.enums.Privilege.INSERT
                && permission.table().equals(receipt.declaration().table()))) {
            throw new SecurityException("Realtime event output requires the original explicit INSERT authority");
        }
        requireWriteAuthority(connection, principal, tenant, catalog, table, receipt);
    }

    private static DeferredAuthorizationScope requireCanonicalWriteReceipt(
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt) {
        var scope = DeferredAuthorizationScopeCodec.decode(receipt.authorizationScope());
        if (!DeferredAuthorizationScopeCodec.decodeWriteReceipt(receipt.authorizationScope()).equals(receipt)) {
            throw new SecurityException("Noncanonical source write receipt");
        }
        return scope;
    }

    /** Check the sealed SQL actions again after the actual winner count distinguishes MERGE inserts. */
    static DeferredAuthorizationScope requireOrdinaryActions(
            org.pangrova.connector.api.commit.WriteAuthorizationReceipt receipt, String mode, boolean hasInserts) {
        var scope = requireCanonicalWriteReceipt(receipt);
        var definition = scope.definitionSnapshot().orElseThrow(() ->
                new SecurityException("Ordinary file requires the original write definition"));
        var target = receipt.declaration().table();
        if (!definition.declaration().equals(receipt.declaration())) {
            throw new SecurityException("Ordinary file differs from its original declaration");
        }
        if ("INSERT".equals(mode) || "OVERWRITE".equals(mode)) {
            if (scope.permissions().stream().noneMatch(permission -> permission.table().equals(target)
                    && permission.privilege() == Privilege.INSERT)) {
                throw new SecurityException("Ordinary file requires the exact original INSERT authority");
            }
            return scope;
        }
        var actions = java.util.EnumSet.noneOf(Privilege.class);
        boolean protectedTarget = false;
        for (var permission : scope.permissions()) {
            if (permission.privilege() == Privilege.SELECT) {
                protectedTarget |= permission.table().equals(target)
                        && permission.readMode() == AuthorizedReadMode.SECURITY_TRANSFORMED;
            } else if (permission.table().equals(target)) {
                actions.add(permission.privilege());
            } else {
                throw new SecurityException("Ordinary mutation has a different write target");
            }
        }
        boolean updateOnly = !hasInserts && actions.equals(java.util.Set.of(Privilege.UPDATE));
        boolean permitted = switch (mode) {
            case "UPDATE" -> updateOnly;
            case "MERGE" -> updateOnly || actions.equals(java.util.Set.of(Privilege.UPDATE, Privilege.INSERT));
            default -> false;
        };
        if (!protectedTarget || !permitted || receipt.declaration().hasGeneratedColumns()) {
            throw new SecurityException("Ordinary mutation requires the original protected read and SQL actions");
        }
        return scope;
    }

    /** Revalidate the same original action observation before one ordinary physical submission. */
    void requireOrdinaryFileAuthority(Connection connection, LanceOrdinaryFileAuthority.Issued original)
            throws SQLException {
        var scope = requireOrdinaryActions(original.authority(), original.writeMode(), false);
        var definition = scope.definitionSnapshot().orElseThrow();
        JdbcTenantStore.requireDeferredTenant(connection, original.principal(),
                original.source().key().tenant(), scope);
        writeAuthority.requireCurrent(connection, original.principal(), scope);
        modelAuthority.requireCurrent(connection, original.principal(), definition.models());
    }

    /** Initial ordinary deletion cohort requires the canonical protected SELECT+DELETE write definition. */
    void requireRowDeletionAuthority(Connection connection, String principal,
            org.pangrova.connector.api.metadata.SourceTableKey key, byte[] encoded) throws SQLException {
        var scope = DeferredAuthorizationScopeCodec.decode(encoded);
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                deployment.catalog(), key.table().schema(), key.table().table());
        var definition = scope.definitionSnapshot().orElseThrow(() ->
                new IllegalArgumentException("Selected row deletion requires the original write definition"));
        var permissions = scope.permissions();
        if (!java.util.Arrays.equals(encoded, DeferredAuthorizationScopeCodec.encode(scope))
                || !definition.declaration().table().equals(table)
                || definition.declaration().hasGeneratedColumns()
                || permissions.stream().noneMatch(permission ->
                        permission.privilege() == org.pangrova.security.api.enums.Privilege.SELECT)
                || permissions.stream().noneMatch(permission ->
                        permission.privilege() == org.pangrova.security.api.enums.Privilege.DELETE)
                || permissions.stream().anyMatch(permission -> !sameOrdinaryDeletionPermission(permission, table))) {
            throw new IllegalArgumentException("Row deletion requires exact untransformed same-table write authority");
        }
        JdbcTenantStore.requireDeferredTenant(connection, principal, key.tenant(), scope);
        writeAuthority.requireCurrent(connection, principal, scope);
    }

    private static boolean sameOrdinaryDeletionPermission(DeferredAuthorizationScope.TablePermission permission,
            org.pangrova.connector.api.metadata.table.QualifiedTableName table) {
        return permission.table().equals(table)
                && java.util.Set.of(org.pangrova.security.api.enums.Privilege.SELECT,
                        org.pangrova.security.api.enums.Privilege.DELETE).contains(permission.privilege())
                && permission.observedPolicy().rowFilter().isEmpty()
                && permission.observedPolicy().columnMasks().values().stream().noneMatch(java.util.Optional::isPresent);
    }

    /** Preserve the original CREATE INDEX contract: SELECT and ALTER on the same untransformed table. */
    void requireScalarIndexAuthority(Connection connection, String principal,
            org.pangrova.connector.api.metadata.SourceTableKey key, byte[] encoded) throws SQLException {
        requireUnfilteredSelectAndAlter(connection, principal, key, encoded);
    }

    void requireRealtimeMergeAuthority(Connection connection, String principal,
            org.pangrova.connector.api.metadata.SourceTableKey key, byte[] encoded) throws SQLException {
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                deployment.catalog(), key.table().schema(), key.table().table());
        var columns = java.util.Set.copyOf(org.pangrova.connector.api.metadata.RealtimeCdcEventSchema.names());
        var expected = DeferredAuthorizationScope.raw(table, columns, table);
        if (!java.util.Arrays.equals(encoded, DeferredAuthorizationScopeCodec.encode(expected))) {
            throw new IllegalArgumentException("Realtime merge requires raw access to the complete event schema");
        }
        requireUnfilteredSelectAndAlter(connection, principal, key, encoded);
    }

    private void requireUnfilteredSelectAndAlter(Connection connection, String principal,
            org.pangrova.connector.api.metadata.SourceTableKey key, byte[] encoded) throws SQLException {
        var scope = DeferredAuthorizationScopeCodec.decode(encoded);
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                deployment.catalog(), key.table().schema(), key.table().table());
        var privileges = java.util.Set.of(org.pangrova.security.api.enums.Privilege.SELECT,
                org.pangrova.security.api.enums.Privilege.ALTER);
        var permissions = scope.permissions();
        if (!java.util.Arrays.equals(encoded, DeferredAuthorizationScopeCodec.encode(scope))
                || scope.definitionSnapshot().isPresent()
                || !permissions.stream().map(DeferredAuthorizationScope.TablePermission::privilege)
                        .collect(java.util.stream.Collectors.toSet()).equals(privileges)
                || permissions.stream().anyMatch(permission -> !permission.table().equals(table)
                        || permission.observedPolicy().rowFilter().isPresent()
                        || permission.observedPolicy().columnMasks().values().stream()
                                .anyMatch(java.util.Optional::isPresent))) {
            throw new IllegalArgumentException("Maintenance requires exact untransformed SELECT and ALTER authority");
        }
        JdbcTenantStore.requireDeferredTenant(connection, principal, key.tenant(), scope);
        writeAuthority.requireCurrent(connection, principal, scope);
    }

    /** Reuse current deferred authority for private metadata-only schema preparation and adoption. */
    void requireSchemaMutationAuthority(Connection connection, String principal,
            org.pangrova.connector.api.metadata.SourceTableKey key, byte[] encoded) throws SQLException {
        var scope = DeferredAuthorizationScopeCodec.decode(encoded);
        var table = new org.pangrova.connector.api.metadata.table.QualifiedTableName(
                deployment.catalog(), key.table().schema(), key.table().table());
        if (!java.util.Arrays.equals(encoded, DeferredAuthorizationScopeCodec.encode(scope))
                || scope.definitionSnapshot().isPresent()
                || scope.permissions().stream().anyMatch(permission -> !permission.table().equals(table)
                    || !java.util.Set.of(org.pangrova.security.api.enums.Privilege.SELECT,
                        org.pangrova.security.api.enums.Privilege.ALTER).contains(permission.privilege()))) {
            throw new IllegalArgumentException("Schema mutation requires exact same-table deferred authority");
        }
        JdbcTenantStore.requireDeferredTenant(connection, principal, key.tenant(), scope);
        writeAuthority.requireCurrent(connection, principal, scope);
    }

}
