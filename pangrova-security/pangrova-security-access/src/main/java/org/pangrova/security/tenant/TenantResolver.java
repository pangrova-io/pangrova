package org.pangrova.security.tenant;

import org.pangrova.security.api.exception.AuthorizationDeniedException;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ActiveTenantResolver;
import org.pangrova.security.api.tenant.ResolvedTenantContext;
import org.pangrova.persistence.security.api.tenant.TenantStore;

import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Resolves tenant membership for a user and computes effective namespace permissions
 * as the intersection of RBAC grants and tenant-allowed namespaces.
 */
public class TenantResolver implements ActiveTenantResolver {

    private final TenantStore store;

    public TenantResolver(TenantStore store) {
        this.store = store;
    }

    public Optional<ResolvedTenantContext> resolve(UserIdentity user) {
        return store.getTenantForUser(user.principal());
    }

    @Override
    public String requireActiveTenant(UserIdentity user) {
        if (user == null || user.principal() == null || user.principal().isBlank()) {
            throw new AuthorizationDeniedException("An authenticated principal is required");
        }
        String tenant = resolve(user).filter(ResolvedTenantContext::isActive)
                .map(ResolvedTenantContext::tenantId).filter(id -> !id.isBlank())
                .orElseThrow(() -> new AuthorizationDeniedException("Active tenant membership is required"));
        String claim = user.attributes().get("tenant_id");
        if (claim != null && !claim.equals(tenant)) {
            throw new AuthorizationDeniedException("Authenticated tenant differs from the active membership");
        }
        return tenant;
    }

    public Set<String> effectiveCatalogs(ResolvedTenantContext ctx, Set<String> rbacCatalogs) {
        return intersect(ctx.tenant().allowedCatalogs(), rbacCatalogs);
    }

    public Set<String> effectiveSchemas(ResolvedTenantContext ctx, Set<String> rbacSchemas) {
        return intersect(ctx.tenant().allowedSchemas(), rbacSchemas);
    }

    private Set<String> intersect(List<String> allowed, Set<String> rbacGrants) {
        if (allowed == null || allowed.isEmpty()) {
            return rbacGrants;
        }
        return rbacGrants.stream()
                .filter(allowed::contains)
                .collect(Collectors.toSet());
    }
}
