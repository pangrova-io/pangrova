package org.pangrova.server.coordinator.bootstrap;

import io.grpc.StatusRuntimeException;
import jakarta.ws.rs.ServiceUnavailableException;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.ActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.NoActiveTenantMembership;
import org.pangrova.metastore.client.SourceCatalogAuthorityClient.VerifiedTenantMembership;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionResource;

import java.util.Objects;
import java.util.OptionalLong;

/** One principal-only membership read per SQL session request, independent of catalog and FILE privileges. */
record MetaSqlSessionMembership(MetaSqlSessionStore store, SourceCatalogAuthorityClient client, Runnable requireReady)
        implements SqlSessionResource.TenantMembership {

    MetaSqlSessionMembership {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(client, "client");
        Objects.requireNonNull(requireReady, "requireReady");
    }

    @Override
    public SqlSessionResource.ActiveTenant resolve(UserIdentity authenticated) {
        var principal = authenticated.principal();
        try {
            requireReady.run();
            var timeout = store.callTimeout();
            var deadline = MetaCallDeadline.absoluteAfter(timeout);
            var workflow = MetaCallDeadline.start(deadline, timeout);
            var result = client.readTenantMembership(principal, OptionalLong.empty(), deadline, workflow);
            if (result instanceof ActiveTenantMembership active) {
                Runnable check = () -> requireCurrent(active, principal);
                var owner = new SqlSessionState.Owner(active.tenant(), principal);
                var sessions = store.forRequest(owner, active.expiresAt(), workflow, check);
                return new SqlSessionResource.ActiveTenant(owner, sessions, check);
            }
            if (result instanceof NoActiveTenantMembership absent) {
                requireCurrent(absent, principal);
                throw new AuthorizationDeniedException("Active tenant membership is required");
            }
            throw unavailable();
        } catch (StatusRuntimeException | IllegalStateException | IllegalArgumentException failure) {
            throw unavailable();
        }
    }

    private void requireCurrent(VerifiedTenantMembership observed, String principal) {
        try {
            requireReady.run();
            observed.requireLive();
            if (!observed.principal().equals(principal)) throw unavailable();
        } catch (StatusRuntimeException | IllegalStateException failure) {
            throw unavailable();
        }
    }

    private static ServiceUnavailableException unavailable() {
        return new ServiceUnavailableException("SQL session membership authority is unavailable");
    }
}
