package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.persistence.security.api.grant.PrivilegeMutationRepository;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.server.coordinator.sql.tenant.TenantStatementTasks;
import org.pangrova.server.coordinator.sql.security.PrivilegeStatementTasks;

import java.util.Optional;
import java.util.function.Function;

/** Role-specific composition: privilege mutation never becomes available through authentication bypass. */
final class SecurityAdministrationBootstrap {
    private SecurityAdministrationBootstrap() {}

    static void registerPrivileges(MetadataExecutionFactory factory, CoordinatorBootstrapConfig config,
            Optional<Function<StatementExecutionContext, PrivilegeMutationRepository>> authority) {
        boolean enabled = config.securityEnabled() && config.securityConfig() != null
                && config.securityConfig().authenticatesClients();
        new PrivilegeStatementTasks(enabled ? authority : Optional.empty()).register(factory);
    }

    static void registerTenants(MetadataExecutionFactory factory, CoordinatorBootstrapConfig config,
            Optional<TenantStatementTasks.Authority> authority) {
        boolean enabled = config.securityEnabled() && config.securityConfig() != null
                && config.securityConfig().authenticatesClients();
        new TenantStatementTasks(enabled ? authority : Optional.empty()).register(factory);
    }
}
