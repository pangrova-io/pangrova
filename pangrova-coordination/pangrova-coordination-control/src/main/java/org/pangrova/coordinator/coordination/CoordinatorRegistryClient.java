package org.pangrova.coordinator.coordination;

import org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry;
import org.pangrova.execution.api.ownership.ExecutionProcess;
import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;
import java.util.Optional;

/** Registers one control-plane endpoint only when HA owns its membership. */
record CoordinatorRegistryClient(CoordinatorRegistry registry, String host, int httpPort) {
    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorRegistryClient.class);

    CoordinatorRegistryClient {
        Objects.requireNonNull(registry, "registry");
        Objects.requireNonNull(host, "host");
    }

    void register(String coordinatorId, String incarnation, long epoch) {
        long now = System.currentTimeMillis();
        registry.register(new CoordinatorSnapshot(coordinatorId, host, httpPort, CoordinatorRole.STANDBY.name(),
                epoch, now, now, -1, Objects.requireNonNull(incarnation, "incarnation")));
        LOG.debug("event=coordinator_registered coordinatorId={} host={} httpPort={} epoch={}",
                coordinatorId, host, httpPort, epoch);
    }

    Optional<CoordinatorSnapshot> currentLeader(LeaseBackedLeaderElection election) {
        var before = election.currentLeaderEntry();
        if (before.isEmpty()) return Optional.empty();
        var lease = before.orElseThrow();
        var process = ExecutionProcess.fromLeaseHolder(lease.holderId());
        var ownerId = process.map(ExecutionProcess::ownerId).orElse(lease.holderId());
        var registered = registry.getLeader()
                .filter(member -> CoordinatorRole.LEADER.name().equals(member.role()))
                .filter(member -> ownerId.equals(member.coordinatorId()) && lease.epoch() == member.epoch())
                .filter(member -> process.isEmpty()
                        || process.orElseThrow().incarnation().equals(member.incarnation()));
        if (registered.isEmpty()) return Optional.empty();
        // The same logical ID can reacquire after a release while the registry read is in flight.
        return election.currentLeaderEntry()
                .filter(current -> current.holderId().equals(lease.holderId()) && current.epoch() == lease.epoch())
                .flatMap(current -> registered);
    }
}
