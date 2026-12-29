package org.pangrova.coordinator.ai.embedding;

import org.pangrova.coordinator.query.security.AccessControlEnforcer;
import org.pangrova.persistence.jdbc.api.security.model.CurrentModelAuthority;
import org.pangrova.persistence.security.postgresql.tenant.PostgresDeferredTenantAuthority;
import org.pangrova.persistence.security.postgresql.transaction.AuthorizationTransactionGate;
import org.pangrova.persistence.workflow.api.security.TableControlWriteAuthority;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope.ModelSnapshot;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.List;

/** Preserves the transactional integration fixture without exposing a database on the SQL host. */
public record GeneratedWriteAuthorityFixture(DataSource database, CurrentModelAuthority models,
        TableControlWriteAuthority tables) implements GeneratedWriteAuthorization {

    @Override
    public List<ModelSnapshot> approve(Intent intent) {
        try (var connection = database.getConnection()) {
            connection.setAutoCommit(false);
            try {
                AuthorizationTransactionGate.lockPublication(connection);
                var versions = intent.models().isEmpty() ? List.<ModelSnapshot>of()
                        : models.observe(connection, intent.principal(), intent.models());
                var scope = intent.scope(versions);
                new PostgresDeferredTenantAuthority().requireCurrent(connection, intent.principal(),
                        intent.tenant(), scope, intent.internalMaterialization()
                                ? AccessControlEnforcer::isReservedDynamicTableGeneration : table -> false);
                if (!intent.internalMaterialization()) {
                    tables.requireCurrent(connection, intent.principal(), scope);
                }
                connection.commit();
                return versions;
            } catch (SQLException | RuntimeException failure) {
                try {
                    connection.rollback();
                } catch (SQLException rollback) {
                    failure.addSuppressed(rollback);
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw new IllegalStateException("Cannot observe current generated write authority", failure);
        }
    }
}
