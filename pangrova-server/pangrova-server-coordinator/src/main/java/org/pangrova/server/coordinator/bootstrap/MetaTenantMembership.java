package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.ActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.VerifiedTenantMembership;
import org.pangrova.metastore.client.TenantQueryLimits;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;

import java.time.Duration;
import java.util.Objects;
import java.util.OptionalLong;
import java.util.function.Consumer;

/** One Ready Coordinator point read per authenticated query or SQL session request. */
record MetaTenantMembership(SourceCatalogAuthorityClient client, Consumer<MetaCallDeadline> requireReady) {
    MetaTenantMembership {
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(requireReady, "requireReady");
    }

    Selection resolve(UserIdentity user, Duration timeout) {
        if (user == null) {
            throw new AuthorizationDeniedException("Tenant membership requires an authenticated principal");
        }
        return resolve(user.principal(), user.attributes().get("tenant_id"), timeout);
    }

    Selection resolve(String principal, String claim, Duration timeout) {
        if (principal == null || principal.isBlank()) {
            throw new AuthorizationDeniedException("Tenant membership requires an authenticated principal");
        }
        var deadline = MetaCallDeadline.absoluteAfter(timeout);
        return resolve(principal, claim, OptionalLong.empty(), deadline, MetaCallDeadline.start(deadline, timeout));
    }

    Selection resolve(String principal, String claim, OptionalLong revision,
            java.time.Instant deadline, MetaCallDeadline workflow) {
        try {
            requireReady.accept(workflow);
            var result = client.readTenantMembership(principal, revision, deadline, workflow);
            if (!(result instanceof VerifiedTenantMembership observed)) throw unavailable();
            requireCurrent(observed, principal, claim, workflow);
            if (!(observed instanceof ActiveTenantMembership active)) {
                throw new AuthorizationDeniedException("Active tenant membership is required");
            }
            return new Selection(active, workflow, () -> requireCurrent(active, principal, claim, workflow));
        } catch (StatusRuntimeException | IllegalStateException | IllegalArgumentException failure) {
            throw unavailable();
        }
    }

    private void requireCurrent(VerifiedTenantMembership observed, String principal, String claim,
            MetaCallDeadline workflow) {
        try {
            requireReady.accept(workflow);
            observed.requireLive();
        } catch (StatusRuntimeException | IllegalStateException failure) {
            throw unavailable();
        }
        if (!observed.principal().equals(principal)) throw unavailable();
        if (claim != null && observed instanceof ActiveTenantMembership active && !claim.equals(active.tenant())) {
            throw new AuthorizationDeniedException("Authenticated tenant differs from the active membership");
        }
    }

    /** The issuer and admission checks inherit the selected observation's original monotonic budget. */
    record Selection(ActiveTenantMembership active, MetaCallDeadline workflow, Runnable requireCurrent) {
        TenantQueryLimits queryLimits() {
            try {
                return active.queryLimits();
            } catch (StatusRuntimeException expired) {
                throw unavailable();
            }
        }
    }

    private static QueryRejectedException unavailable() {
        return new QueryRejectedException("Meta tenant membership authority is unavailable");
    }
}
