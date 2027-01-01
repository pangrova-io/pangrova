package org.pangrova.query.lifecycle;

import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.api.tenant.ResolvedTenantContext;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/** Resolve active membership once. Only new executions consume admission capacity. */
@FunctionalInterface
public interface TenantAdmissionPort {
    VerifiedTenant resolveTenant(UserIdentity user, Function<String, LocalUsage> tenantUsage);

    /** A resident lookup never acquires a query slot. Local deployments retain their submitting-user rule. */
    default QueryAccess readAccess(String principal, String tenantClaim) {
        return QueryAccess.byPrincipal(principal);
    }

    /** One immutable selection shared by the entire page. Predicate evaluation never performs I/O. */
    record QueryAccess(String principal, Optional<TenantScope> tenant) {
        public QueryAccess {
            if (principal == null || principal.isBlank()) throw new IllegalArgumentException("Missing query principal");
            Objects.requireNonNull(tenant, "tenant");
        }

        public static QueryAccess byPrincipal(String principal) {
            return new QueryAccess(principal == null ? "anonymous" : principal, Optional.empty());
        }

        public static QueryAccess scoped(String principal, String tenant, Runnable requireCurrent) {
            return new QueryAccess(principal, Optional.of(new TenantScope(tenant, requireCurrent)));
        }

        public boolean permits(QueryStateMachine owner) {
            return owner != null && owner.isOwnedBy(principal) && matchesTenant(owner.getTenantId());
        }

        public boolean permits(String user, String storedTenant) {
            return principal.equals(user) && matchesTenant(storedTenant);
        }

        private boolean matchesTenant(String storedTenant) {
            return tenant.isEmpty() || tenant.orElseThrow().tenantId().equals(storedTenant);
        }

        /** Recheck the selected observation after rendering or immediately before a mutation. */
        public void requireCurrent() {
            tenant.ifPresent(scope -> scope.currentCheck().run());
        }
    }

    record TenantScope(String tenantId, Runnable currentCheck) {
        public TenantScope {
            if (tenantId == null || tenantId.isBlank()) throw new IllegalArgumentException("Missing query tenant");
            Objects.requireNonNull(currentCheck, "currentCheck");
        }
    }

    /** A durable authority may attest just the tenant and concurrency ceiling. */
    record VerifiedTenant(String tenantId, int maxConcurrentQueries, Runnable currentCheck, Runnable quotaCheck,
            Optional<ResolvedTenantContext> clusterContext) {
        public VerifiedTenant {
            Objects.requireNonNull(currentCheck, "tenant observation check");
            Objects.requireNonNull(quotaCheck, "tenant quota check");
            if (tenantId == null || tenantId.isBlank() || maxConcurrentQueries < 0
                    || clusterContext.filter(ctx -> !ctx.isActive() || !tenantId.equals(ctx.tenantId())
                            || maxConcurrentQueries != ctx.tenant().quota().maxConcurrentQueries()).isPresent()) {
                throw new IllegalArgumentException("Tenant admission requires one active tenant and its actual limit");
            }
        }

        public static VerifiedTenant durable(String tenantId, int maxConcurrentQueries,
                Runnable currentCheck, Runnable quotaCheck) {
            return new VerifiedTenant(tenantId, maxConcurrentQueries, currentCheck, quotaCheck, Optional.empty());
        }

        /** Captures an active tenant with its full context for cluster admission. */
        public static VerifiedTenant resolved(ResolvedTenantContext context, Runnable quotaCheck) {
            return new VerifiedTenant(context.tenantId(), context.tenant().quota().maxConcurrentQueries(),
                    () -> {
                        if (!context.isActive()) throw new IllegalStateException("Inactive tenant");
                    }, quotaCheck, Optional.of(context));
        }

        /** A receipt lookup or throttle wait can outlive the signed observation. */
        public void requireCurrent() {
            currentCheck.run();
        }

        public void requireQuota() {
            requireCurrent();
            quotaCheck.run();
        }

        public ResolvedTenantContext requireClusterContext() {
            return clusterContext.orElseThrow(() -> new IllegalStateException(
                    "Cluster admission requires the complete resolved tenant"));
        }
    }

    /** Coordinator-local occupancy for the resolved tenant. */
    record LocalUsage(int concurrentQueries, int queuedQueries) {}
}
