package org.pangrova.query.runtime.enums;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.observability.api.metrics.MetricAttributes;

/** Reasons reported by the query admission rejection counter. */
@Internal
public enum AdmissionRejection {
    ADMISSION_CLOSED,
    TENANT_LIMIT,
    THROTTLED,
    HEALTH_PROBE,
    EXECUTION_OWNERSHIP_UNAVAILABLE,
    QUEUE_FULL,
    EXECUTOR_STOPPING;

    private final MetricAttributes attributes = MetricAttributes.of("reason", name());

    public MetricAttributes attributes() {
        return attributes;
    }
}
