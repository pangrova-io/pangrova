package org.pangrova.streaming.api.cdc;

import org.pangrova.common.api.annotation.Experimental;

import java.util.UUID;

/** Authenticated consumer leases. Registration does not certify capture or offset progress. */
@Experimental
public interface CdcLifecycleManager {
    record Caller(String principal, String tenantClaim, String requestedTenant, UUID requestId) {}

    CdcRegistrationResult register(Caller caller, String consumerId, int maxConcurrentWrites, long maxPendingBytes);

    void heartbeat(Caller caller, UUID streamId);

    record CdcRegistrationResult(String streamId, int maxConcurrentWrites, long maxPendingBytes,
                                 long heartbeatIntervalMs, long leaseTtlMs) {}
}
