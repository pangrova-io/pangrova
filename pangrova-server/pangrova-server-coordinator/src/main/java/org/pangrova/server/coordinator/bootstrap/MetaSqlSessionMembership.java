package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ActiveTenantResolver;
import org.pangrova.server.coordinator.http.endpoint.SqlSessionResource;

import java.util.Objects;

/** Binds the issuer channel to the authenticated membership selected for this SQL session request. */
record MetaSqlSessionMembership(MetaSqlSessionStore store, MetaTenantMembership tenants)
        implements SqlSessionResource.TenantMembership, ActiveTenantResolver {

    MetaSqlSessionMembership {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(tenants, "tenants");
    }

    /** Non-session operations borrow only the membership observation, never an issuer or quota slot. */
    @Override
    public String requireActiveTenant(UserIdentity authenticated) {
        var selected = tenants.resolve(authenticated, store.callTimeout());
        String tenant = selected.active().tenant();
        selected.requireCurrent().run();
        return tenant;
    }

    @Override
    public SqlSessionResource.ActiveTenant resolve(UserIdentity authenticated) {
        var selected = tenants.resolve(authenticated, store.callTimeout());
        var active = selected.active();
        var owner = new SqlSessionState.Owner(active.tenant(), active.principal());
        var sessions = store.forRequest(owner, active.expiresAt(), selected.workflow(), selected.requireCurrent());
        return new SqlSessionResource.ActiveTenant(owner, sessions, selected.requireCurrent());
    }
}
