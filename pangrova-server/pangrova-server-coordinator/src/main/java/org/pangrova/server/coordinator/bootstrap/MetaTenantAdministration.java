package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.client.TenantMembershipClient;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.exception.TenantMembershipOutcomeUnknownException;
import org.pangrova.security.api.tenant.TenantMembershipMutation;
import org.pangrova.server.coordinator.sql.tenant.TenantStatementTasks;

import java.time.Duration;
import java.time.Instant;
import java.util.function.Supplier;

/** Select only the actor's membership. The state machine checks the administrator role at commit. */
record MetaTenantAdministration(Supplier<CoordinatorMetaRuntime> selected) implements TenantStatementTasks.Authority {
    @Override
    public boolean mutate(StatementExecutionContext context, TenantMembershipMutation change) {
        var user = context.session().userIdentity();
        if (!change.tenantId().equals(context.session().tenantId())) throw denied();
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var runtime = selected.get();
        if (runtime == null) throw new QueryRejectedException("Tenant authority is unavailable");
        var current = new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireConfirmedReady)
                .resolve(user, Duration.ofSeconds(5));
        var actor = current.active();
        if (!actor.tenant().equals(change.tenantId())) throw denied();
        var action = switch (change.operation()) {
            case GRANT -> TenantMembershipClient.Action.GRANT;
            case REVOKE -> TenantMembershipClient.Action.REVOKE;
        };
        var intent = new TenantMembershipClient.Intent(binding.owner(), binding.acceptanceSha256(),
                actor.tenant(), actor.principal(), actor.authorizationRevision(), change.principal(), action);
        var deadline = earlier(actor.expiresAt(),
                earlier(binding.admissionExpiry(), binding.owner().anchor().expiresAt()));
        var workflow = current.workflow();
        workflow.limit(deadline);
        CoordinatorMetaSqlSessionAdmission.attestMembership(context.session().sqlSessionAdmission().orElseThrow(),
                runtime.sourceIssuerAuthority(), intent, deadline, workflow);
        current.requireCurrent().run();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) throw denied();
        var client = runtime.tenantMembership();
        TenantMembershipClient.Result result;
        try {
            result = client.mutate(intent, deadline, workflow);
        } catch (StatusRuntimeException unconfirmed) {
            throw new TenantMembershipOutcomeUnknownException(unconfirmed);
        }
        if (result instanceof TenantMembershipClient.Committed committed) return committed.changed();
        if (result instanceof TenantMembershipClient.Rejected rejected) {
            if (rejected.reason() == Reason.PERMISSION_DENIED) throw denied();
            throw new QueryRejectedException("Tenant membership change refused: " + rejected.reason());
        }
        throw new TenantMembershipOutcomeUnknownException(null);
    }

    private static Instant earlier(Instant a, Instant b) {
        return a.isBefore(b) ? a : b;
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("An active administrator of the selected tenant is required");
    }
}
