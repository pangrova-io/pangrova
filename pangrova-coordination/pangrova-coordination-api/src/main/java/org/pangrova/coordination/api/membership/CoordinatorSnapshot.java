package org.pangrova.coordination.api.membership;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Objects;

/**
 * Immutable snapshot of a coordinator's registration state.
 *
 * <p>Captures the coordinator's identity, network endpoint, current role
 * for singleton control loops, and timing information. Query scheduling is
 * active-active for both live roles. Expected values are {@code "LEADER"},
 * {@code "STANDBY"}, and {@code "STOPPED"}.</p>
 *
 * @param coordinatorId  unique coordinator identifier (required)
 * @param host           hostname or IP address (required)
 * @param httpPort       HTTP API port
 * @param role           current HA role as string (LEADER / STANDBY / STOPPED)
 * @param epoch          leadership epoch counter
 * @param lastHeartbeatMs epoch millis of last heartbeat
 * @param registeredAtMs  epoch millis of initial registration
 * @param lastProcessedInvalidationId highest invalidation_log ID processed by this coordinator's
 *                                     {@code JdbcInvalidationPoller}; -1 if unknown
 * @param incarnation    the process identity used by execution ownership
 */
@Experimental
public record CoordinatorSnapshot(
        String coordinatorId,
        String host,
        int httpPort,
        String role,
        long epoch,
        long lastHeartbeatMs,
        long registeredAtMs,
        long lastProcessedInvalidationId,
        String incarnation
) {

    public CoordinatorSnapshot {
        Objects.requireNonNull(coordinatorId, "coordinatorId must not be null");
        Objects.requireNonNull(host, "host must not be null");
    }

    /** Re-registration refreshes membership while the poller owns the stored watermark. */
    public CoordinatorSnapshot withInvalidationProgress(long lastProcessedId) {
        return new CoordinatorSnapshot(coordinatorId, host, httpPort, role, epoch,
                lastHeartbeatMs, registeredAtMs, lastProcessedId, incarnation);
    }

    /** Creates a snapshot before invalidation progress has been observed. */
    public CoordinatorSnapshot(String coordinatorId, String host, int httpPort,
                                String role, long epoch,
                                long lastHeartbeatMs, long registeredAtMs) {
        this(coordinatorId, host, httpPort, role, epoch,
                lastHeartbeatMs, registeredAtMs, -1, null);
    }

    /** Creates a topology snapshot without a published process identity. */
    public CoordinatorSnapshot(String coordinatorId, String host, int httpPort,
            String role, long epoch, long lastHeartbeatMs, long registeredAtMs, long lastProcessedInvalidationId) {
        this(coordinatorId, host, httpPort, role, epoch,
                lastHeartbeatMs, registeredAtMs, lastProcessedInvalidationId, null);
    }
}
