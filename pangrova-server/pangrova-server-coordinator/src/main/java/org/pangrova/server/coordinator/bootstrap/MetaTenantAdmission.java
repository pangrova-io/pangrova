package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.metastore.client.ExecutionOwnerClient;
import org.pangrova.metastore.client.TenantQueryLimits;
import org.pangrova.query.api.exception.QueryRejectedException;
import org.pangrova.query.lifecycle.TenantAdmissionPort;
import org.pangrova.security.api.identity.UserIdentity;
import org.pangrova.security.exception.TenantQuotaExceededException;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Function;

/** Resolves membership before replay. Only a new execution consumes tenant capacity. */
record MetaTenantAdmission(MetaTenantMembership tenants, Duration timeout) implements TenantAdmissionPort {
    MetaTenantAdmission {
        Objects.requireNonNull(tenants, "tenants");
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isZero() || timeout.isNegative()) throw new IllegalArgumentException("Invalid admission timeout");
    }

    @Override
    public QueryAccess readAccess(String principal, String tenantClaim) {
        var selection = tenants.resolve(principal, tenantClaim, timeout);
        return QueryAccess.scoped(selection.active().principal(), selection.active().tenant(),
                selection.requireCurrent());
    }

    @Override
    public VerifiedTenant resolveTenant(UserIdentity user, Function<String, LocalUsage> usageByTenant) {
        Objects.requireNonNull(usageByTenant, "usageByTenant");
        var selected = tenants.resolve(user, timeout);
        var tenant = selected.active().tenant();
        try {
            ExecutionOwnerClient.requireTenantId(tenant);
        } catch (IllegalArgumentException invalid) {
            throw new QueryRejectedException("Active Meta tenant cannot be used for execution ownership");
        }
        var limits = selected.queryLimits();
        var current = selected.requireCurrent();
        return VerifiedTenant.durable(tenant, limits.maxConcurrentQueries(), current, () -> {
            var usage = usageByTenant.apply(tenant);
            current.run();
            requireLocalCapacity(limits, usage);
        });
    }

    // ExecutionOwner atomically charges concurrent slots. Local counts cannot prove daily usage.
    // A zero daily ceiling forbids a new query regardless of the current day or consumption.
    private static void requireLocalCapacity(TenantQueryLimits limits, LocalUsage usage) {
        if (usage == null || usage.concurrentQueries() < 0 || usage.queuedQueries() < 0
                || usage.queuedQueries() > usage.concurrentQueries()) {
            throw new QueryRejectedException("Local tenant occupancy is unavailable");
        }
        if (usage.concurrentQueries() >= limits.maxConcurrentQueries()
                || usage.queuedQueries() >= limits.maxQueuedQueries()
                || limits.maxDailyQueryCount() == 0 || limits.maxDailyScanBytes() == 0) {
            throw new TenantQuotaExceededException("Tenant query limit reached");
        }
    }
}
