package org.pangrova.server.coordinator.sql.tenant;

import org.pangrova.security.api.enums.TenantMembershipOperation;
import org.pangrova.security.api.exception.AccessDeniedException;

import java.util.List;
import java.util.Optional;

import org.pangrova.coordinator.query.execution.dispatch.MetadataExecutionFactory;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.dispatch.StatementResult;
import org.pangrova.parser.api.ast.Identifier;
import org.pangrova.parser.api.ast.statement.tenant.GrantTenantStatement;
import org.pangrova.parser.api.ast.statement.tenant.RevokeTenantStatement;
import org.pangrova.query.api.enums.StatementCategory;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.tenant.TenantMembershipMutation;
import org.pangrova.types.value.TypedRow;

/** SQL adapter only; current membership authorization and mutation belong to the atomic store operation. */
public final class TenantStatementTasks {
    @FunctionalInterface
    public interface Authority {
        boolean mutate(StatementExecutionContext context, TenantMembershipMutation change);
    }

    private final Optional<Authority> authority;

    public TenantStatementTasks(Optional<Authority> authority) {
        this.authority = java.util.Objects.requireNonNull(authority, "authority");
    }

    /** Registers tenant membership statement handlers. */
    public void register(MetadataExecutionFactory factory) {
        factory.registerTask(GrantTenantStatement.class, (statement, context) -> execute(context,
                statement.tenantName(), statement.principal(), TenantMembershipOperation.GRANT));
        factory.registerTask(RevokeTenantStatement.class, (statement, context) -> execute(context,
                statement.tenantName(), statement.principal(), TenantMembershipOperation.REVOKE));
    }

    private StatementResult execute(StatementExecutionContext context, Identifier tenant, Identifier principal,
            TenantMembershipOperation operation) {
        var actor = context.session().userIdentity();
        if (actor == null) throw new AuthorizationDeniedException("Authenticated tenant administrator is required");
        if (tenant.parts().size() != 1 || principal.parts().size() != 1) {
            throw new IllegalArgumentException("Tenant ID and principal must each be a single identifier");
        }
        var mutation = new TenantMembershipMutation(tenant.parts().get(0), principal.parts().get(0), operation);
        var selected = authority.orElseThrow(() -> new AccessDeniedException(
                "Tenant membership administration requires authenticated Meta authority"));
        boolean changed = selected.mutate(context, mutation);
        return new StatementResult(List.of(TypedRow.builder().putString("tenant_id", mutation.tenantId())
                .putString("principal", mutation.principal()).putRaw("changed", changed).build()),
                List.of("tenant_id", "principal", "changed"), null, StatementCategory.TENANT);
    }
}
