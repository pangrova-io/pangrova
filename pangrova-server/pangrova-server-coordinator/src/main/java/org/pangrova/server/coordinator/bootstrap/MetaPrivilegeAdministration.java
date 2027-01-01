package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.client.PrivilegeAuthorityClient;
import org.pangrova.persistence.security.api.grant.PrivilegeMutationRepository;
import org.pangrova.protocol.meta.v1.SourceAuthorityUnavailable.Reason;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.security.api.enums.RevokeBehavior;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.exception.PrivilegeMutationOutcomeUnknownException;
import org.pangrova.security.api.grant.PrivilegeMutation;
import org.pangrova.security.api.grant.PrivilegeMutationReceipt;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/** Binds delegation and receipt lookup to the executing statement and its admitted identity. */
record MetaPrivilegeAdministration(Supplier<CoordinatorMetaRuntime> selected, StatementExecutionContext context)
        implements PrivilegeMutationRepository {
    @Override
    public Optional<PrivilegeMutationReceipt> findReceipt(UserIdentity actor, UUID requestId) {
        return execute(actor, requestId, new PrivilegeAuthorityClient.Inspect(requestId));
    }

    @Override
    public PrivilegeMutationReceipt apply(UserIdentity actor, PrivilegeMutation mutation) {
        if (!mutation.requestId().toString().equals(context.queryId())) throw denied();
        var scope = mutation.scope();
        var operation = switch (mutation.operation()) {
            case GRANT -> PrivilegeAuthorityClient.Operation.GRANT;
            case REVOKE -> PrivilegeAuthorityClient.Operation.REVOKE;
            case REVOKE_GRANT_OPTION -> PrivilegeAuthorityClient.Operation.REVOKE_GRANT_OPTION;
        };
        var action = new PrivilegeAuthorityClient.Change(operation, mutation.withGrantOption(),
                mutation.revokeBehavior() == RevokeBehavior.CASCADE, scope.objectType().name(), scope.catalog(),
                scope.schema(), scope.object(), mutation.privileges().stream().map(Enum::name)
                        .collect(Collectors.toUnmodifiableSet()), mutation.roles());
        return execute(actor, mutation.requestId(), action).orElseThrow(
                () -> new PrivilegeMutationOutcomeUnknownException(mutation.requestId(), null));
    }

    private Optional<PrivilegeMutationReceipt> execute(UserIdentity user, UUID requestId,
            PrivilegeAuthorityClient.Action action) {
        if (!user.equals(context.session().userIdentity()) || context.session().internalMaterializationExecution()) {
            throw denied();
        }
        var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
        var runtime = selected.get();
        if (runtime == null) throw new QueryRejectedException("Privilege authority is unavailable");
        var current = new MetaTenantMembership(runtime.sourceCatalogAuthority(), runtime::requireConfirmedReady)
                .resolve(user, Duration.ofSeconds(5));
        var actor = current.active();
        if (!actor.tenant().equals(context.session().tenantId())) throw denied();
        var intent = new PrivilegeAuthorityClient.Intent(binding.owner(), binding.acceptanceSha256(),
                actor.tenant(), actor.principal(), actor.authorizationRevision(), action);
        var deadline = earlier(actor.expiresAt(),
                earlier(binding.admissionExpiry(), binding.owner().anchor().expiresAt()));
        var workflow = current.workflow();
        workflow.limit(deadline);
        CoordinatorMetaSqlSessionAdmission.attestPrivilege(context.session().sqlSessionAdmission().orElseThrow(),
                runtime.sourceIssuerAuthority(), intent, deadline, workflow);
        current.requireCurrent().run();
        if (!binding.equals(CoordinatorMetaSqlSessionAdmission.requireDdl(context))) throw denied();
        var client = runtime.privilegeAuthority();
        PrivilegeAuthorityClient.Result result;
        try {
            result = client.mutate(intent, deadline, workflow);
        } catch (StatusRuntimeException unconfirmed) {
            throw new PrivilegeMutationOutcomeUnknownException(requestId, unconfirmed);
        }
        if (result instanceof PrivilegeAuthorityClient.Committed committed) {
            return committed.original().map(row -> new PrivilegeMutationReceipt(requestId,
                    row.authorizationRevision(), row.changedGrants(), row.recordedAt(),
                    action instanceof PrivilegeAuthorityClient.Inspect));
        }
        if (result instanceof PrivilegeAuthorityClient.Rejected rejected) {
            if (rejected.reason() == Reason.PERMISSION_DENIED) throw denied();
            throw new QueryRejectedException("Privilege administration refused: " + rejected.reason());
        }
        throw new PrivilegeMutationOutcomeUnknownException(requestId, null);
    }

    private static Instant earlier(Instant a, Instant b) {
        return a.isBefore(b) ? a : b;
    }

    private static AuthorizationDeniedException denied() {
        return new AuthorizationDeniedException("Current privilege authority is required");
    }
}
