package org.pangrova.persistence.coordination.api.membership;

import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;

import org.pangrova.common.api.annotation.Internal;

import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * SPI for pluggable coordinator registration and discovery.
 *
 * <p>Maintains the cluster-wide coordinator topology. Peer coordinators
 * and clients use this registry to discover the current leader endpoint,
 * eliminating the need for hardcoded addresses. Combined with
 * {@link org.pangrova.persistence.coordination.api.lease.DistributedLease} for leader
 * election, this registry makes the election result visible to all
 * participants.</p>
 *
 * <p>Implementations must be thread-safe. Concurrent calls from different
 * threads or nodes must be serialized by the backend (e.g., database
 * row-level locking, CAS on in-memory state).</p>
 *
 * <p>Use cases: coordinator self-registration, leader discovery, role
 * transition tracking, stale coordinator expiration.</p>
 *
 * <p>Every per-process mutation after registration atomically matches both the coordinator
 * ID and the exact incarnation. A missing incarnation never matches a named process.
 * The caller must use its own bound identity, never discover another process's from a read.</p>
 *
 * <p>Backend failures must propagate, never masquerade as absence, contention or success.
 * Mutation acknowledgement loss may leave the outcome unknown; confirm current authority
 * before retrying. Invalid persisted data is a failure, not a missing record.</p>
 */
@Internal
public interface CoordinatorRegistry {

    /** A live redirect target must have a more recent heartbeat than this bound. */
    long LEADER_HEARTBEAT_WINDOW_MS = 30_000L;

    /**
     * Registers a coordinator or updates an existing registration.
     *
     * <p>This operation is idempotent: calling it multiple times with the
     * same {@code coordinatorId} refreshes membership fields. The existing
     * invalidation watermark survives re-registration and is advanced separately by the poller.</p>
     *
     * @param coordinator the coordinator snapshot to register (must not be null)
     */
    void register(CoordinatorSnapshot coordinator);

    /**
     * Refreshes only the heartbeat of the exact registration.
     * @return false when the registration is absent or another process owns it
     */
    boolean heartbeat(String coordinatorId, String incarnation);

    /**
     * Removes only the exact registration.
     * @return false when the registration is absent or another process owns it
     */
    boolean unregister(String coordinatorId, String incarnation);

    /**
     * Publishes the role and the actual election term together for this process.
     * @return false when the registration is absent or another process owns it
     */
    boolean updateRole(String coordinatorId, String incarnation, CoordinatorRole role, long epoch);

    /**
     * Reads only the elected holder's registration. Other fresh LEADER rows can outlive
     * a lost term. The caller must independently confirm the control lease and process.
     */
    default Optional<CoordinatorSnapshot> liveLeaderRegistration(String ownerId, long epoch) {
        return getCoordinator(ownerId)
                .filter(member -> ownerId.equals(member.coordinatorId()) && member.epoch() == epoch
                        && CoordinatorRole.LEADER.name().equals(member.role())
                        && member.lastHeartbeatMs() > System.currentTimeMillis() - LEADER_HEARTBEAT_WINDOW_MS);
    }

    /**
     * Returns all coordinators whose last heartbeat is within the given
     * staleness threshold.
     *
     * <p>A coordinator is considered active if
     * {@code System.currentTimeMillis() - lastHeartbeatMs < staleThreshold}.</p>
     *
     * @param staleThreshold maximum age of the last heartbeat for a
     *                       coordinator to be considered active
     * @return an unmodifiable list of active coordinator snapshots; never null
     */
    List<CoordinatorSnapshot> getAllCoordinators(Duration staleThreshold);

    /**
     * Returns the snapshot for a specific coordinator, if registered.
     *
     * @param coordinatorId identifier of the coordinator to look up
     * @return the coordinator snapshot, or empty if not registered
     */
    Optional<CoordinatorSnapshot> getCoordinator(String coordinatorId);

    /**
     * Removes all coordinators whose last heartbeat is older than the
     * given threshold.
     *
     * <p>Implementations should call this periodically to prevent
     * unbounded growth of stale entries.</p>
     *
     * @param threshold maximum age of the last heartbeat; coordinators
     *                  older than this are expired and removed
     * @return the number of stale entries removed
     */
    int expireStale(Duration threshold);

    /**
     * Updates the last processed invalidation log ID for a coordinator.
     *
     * <p>Called periodically by {@code JdbcInvalidationPoller} after processing
     * invalidation entries. Other coordinators read this value via
     * {@link CoordinatorSnapshot#lastProcessedInvalidationId()} to determine
     * whether DDL changes have propagated cluster-wide.</p>
     *
     * <p>Every implementation must explicitly store this progress or reject the operation;
     * silently acknowledging an unsupported update is forbidden.</p>
     *
     * @param coordinatorId identifier of the coordinator
     * @param incarnation process identity bound to this poller
     * @param lastProcessedId highest invalidation_log ID processed
     * @return false when the registration is absent or another process owns it
     */
    boolean updateLastProcessedInvalidationId(String coordinatorId, String incarnation, long lastProcessedId);
}
