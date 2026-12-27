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
