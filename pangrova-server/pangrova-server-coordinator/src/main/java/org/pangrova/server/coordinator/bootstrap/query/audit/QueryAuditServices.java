package org.pangrova.server.coordinator.bootstrap.query.audit;

import org.pangrova.observability.api.metrics.MetricsProvider;
import org.pangrova.query.profiling.QueryProfileService;

/** Projects the authenticated Meta terminal history alongside Coordinator-local attempt statistics. */
public final class QueryAuditServices {
    private final QueryProfileService profileService;
    private final org.pangrova.coordinator.query.task.QueryOperatorStatsRegistry operatorStats;

    /** Terminal publication already owns persistence. Only a scoped historical read is installed here. */
    public QueryAuditServices(QueryProfileService.History history, MetricsProvider metricsProvider) {
        operatorStats = new org.pangrova.coordinator.query.task.QueryOperatorStatsRegistry(metricsProvider);
        profileService = new QueryProfileService(history, operatorStats);
    }

    public QueryProfileService profileService() { return profileService; }

    /** Registry fed by accepted task reports; the profile service reads it. */
    public org.pangrova.coordinator.query.task.QueryOperatorStatsRegistry operatorStatsRegistry() {
        return operatorStats;
    }
}
