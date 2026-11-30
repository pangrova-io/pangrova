package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.security.postgresql.tenant.JdbcTenantStore;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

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

    void requireWriteAuthority(Connection connection, WriteCommitEntry intent) throws SQLException {
        DeferredAuthorizationScope scope =
                DeferredAuthorizationScopeCodec.decode(intent.authorizationReceipt().authorizationScope());
        if (!DeferredAuthorizationScopeCodec.decodeWriteReceipt(intent.authorizationReceipt().authorizationScope())
            .equals(intent.authorizationReceipt())) {
            throw new SecurityException("Noncanonical source write receipt");
        }
        JdbcTenantStore.requireDeferredTenant(connection, intent.principal(), intent.tenantId(), scope);
        writeAuthority.requireCurrent(connection, intent.principal(), scope);
        scope.definitionSnapshot().ifPresent(definition -> {
            if (!definition.declaration().table().catalog().equals(intent.catalogName())
                || !(definition.declaration().table().schema() + "." + definition.declaration().table().table())
                .equals(intent.tableName())) {
                throw new SecurityException("Source write definition receipt targets another table");
            }
        });
        if (scope.definitionSnapshot().isPresent()) {
            modelAuthority.requireCurrent(connection, intent.principal(),
                scope.definitionSnapshot().orElseThrow().models());
        }
    }

}
