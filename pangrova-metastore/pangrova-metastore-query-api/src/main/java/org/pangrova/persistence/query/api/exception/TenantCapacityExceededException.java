package org.pangrova.persistence.query.api.exception;

import org.pangrova.common.api.annotation.Stable;

/** The durable tenant capacity gate denied the candidate. */
@Stable(since = "1.0")
public final class TenantCapacityExceededException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public TenantCapacityExceededException(String tenantId, int capacity) {
        super("Tenant quota exceeded: concurrent query limit reached for tenant "
                + tenantId + " (capacity " + capacity + ")");
    }
}
