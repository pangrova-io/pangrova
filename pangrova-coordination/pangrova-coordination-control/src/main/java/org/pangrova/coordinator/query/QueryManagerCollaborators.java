package org.pangrova.coordinator.query;

import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.resilience.resilience4j.ResilienceRegistry;
import org.pangrova.governance.runtime.lineage.LineageEventEmitter;
import org.pangrova.planner.throttle.QueryThrottlingService;
import org.pangrova.query.api.audit.QueryAuditSink;
import org.pangrova.query.event.QueryEventDispatcher;
import org.pangrova.query.lifecycle.QueryAdmissionPort;
import org.pangrova.query.lifecycle.QueryAuditPort;
import org.pangrova.query.lifecycle.QueryJournalLifecyclePort;
import org.pangrova.query.lifecycle.TenantAdmissionPort;
import org.pangrova.security.tenant.TenantQueryGuard;
import org.pangrova.security.tenant.TenantUsage;
import org.pangrova.query.profiling.OperatorStatsSource;
import org.pangrova.security.audit.AuditEventEmitter;

/** Process-side adapters for the query lifecycle ports. */
public final class QueryManagerCollaborators {

    private QueryManagerCollaborators() {}

    /** Binds admission and throttling to the coordinator's policy implementations. */
    public static QueryAdmissionPort admission(
            ResilienceRegistry resilience, QueryThrottlingService throttle) {
        return new QueryAdmission(resilience, throttle);
    }

    /** Binds audit, event and lineage effects with no retained Native telemetry on this process. */
    public static QueryAuditPort audit(
            AuditEventEmitter emitter, QueryAuditSink service, LineageEventEmitter lineage,
            QueryDispatcher dispatcher, QueryEventDispatcher events) {
        return new QueryAuditDispatcher(QueryAuditDispatcher.createAuditEmitter(emitter, service),
                lineage, dispatcher, events == null ? QueryEventDispatcher.of() : events, false, null);
    }

    /** Production binding: the retained attempt registry also supplies the terminal ledger's measured totals. */
    public static QueryAuditPort audit(
            AuditEventEmitter emitter, QueryAuditSink service, LineageEventEmitter lineage,
            QueryDispatcher dispatcher, QueryEventDispatcher events, boolean journalCommitsLineage,
            OperatorStatsSource operatorStats) {
        return new QueryAuditDispatcher(QueryAuditDispatcher.createAuditEmitter(emitter, service),
                lineage, dispatcher, events, journalCommitsLineage, operatorStats);
    }

    /** A host without an installed quality scheduler cannot admit scheduled reads. */
    public static QueryJournalLifecyclePort journal(
            org.pangrova.persistence.query.api.state.QueryStateJournal journal,
            QueryAuditPort audit) {
        return new QueryJournalLifecycle(journal, audit, null);
    }

    /** The host that constructs quality reads supplies their sole verifier. */
    public static QueryJournalLifecyclePort scheduledQualityJournal(
            org.pangrova.persistence.query.api.state.QueryStateJournal journal, QueryAuditPort audit,
            QueryJournalLifecyclePort.ScheduledQualityVerifier verifier) {
        return new QueryJournalLifecycle(journal, audit, java.util.Objects.requireNonNull(verifier, "verifier"));
    }

    /** Binds tenant resolution and its live concurrent-query quota. */
    public static TenantAdmissionPort tenant(
            org.pangrova.security.tenant.TenantResolver resolver,
            org.pangrova.security.tenant.QuotaChecker checker) {
        if (resolver == null || checker == null) {
            return null;
        }
        return (user, usageByTenant) -> {
            var guard = new TenantQueryGuard(resolver, checker, tenantId -> {
                var usage = usageByTenant.apply(tenantId);
                return new TenantUsage(usage.concurrentQueries(), usage.queuedQueries(), 0L, 0L);
            });
            var tenant = guard.resolveActiveTenant(user);
            return TenantAdmissionPort.VerifiedTenant.resolved(tenant, () -> guard.requireQuota(tenant));
        };
    }
}
