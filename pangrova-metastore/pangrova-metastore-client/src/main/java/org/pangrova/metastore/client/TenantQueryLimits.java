package org.pangrova.metastore.client;

import org.pangrova.common.api.annotation.Internal;

/** The four pre-submit ceilings in the signed tenant record. Zero denies new work for that resource. */
@Internal
public record TenantQueryLimits(int maxConcurrentQueries, int maxQueuedQueries,
        long maxDailyQueryCount, long maxDailyScanBytes) {
    public TenantQueryLimits {
        if (maxConcurrentQueries < 0 || maxQueuedQueries < 0 || maxDailyQueryCount < 0 || maxDailyScanBytes < 0) {
            throw new IllegalArgumentException("Negative tenant query limit");
        }
    }
}
