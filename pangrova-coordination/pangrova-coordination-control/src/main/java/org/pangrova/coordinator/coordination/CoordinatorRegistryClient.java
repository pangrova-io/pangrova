package org.pangrova.coordinator.coordination;

import org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry;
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

    /** Reconfirm the observed process and endpoint after the second control lease read. */
    Optional<HighAvailabilityCoordinationService.LeaderRegistration> observe(String ownerId, long epoch) {
        return registry.liveLeaderRegistration(ownerId, epoch)
                .map(first -> confirmed -> confirmed != epoch ? Optional.empty()
                        : registry.liveLeaderRegistration(ownerId, epoch)
                        .filter(current -> Objects.equals(first.incarnation(), current.incarnation())
                                && first.registeredAtMs() == current.registeredAtMs()
                                && first.host().equals(current.host()) && first.httpPort() == current.httpPort()));
    }

    void register(String coordinatorId, String incarnation, long epoch) {
        long now = System.currentTimeMillis();
        registry.register(new CoordinatorSnapshot(coordinatorId, host, httpPort, CoordinatorRole.STANDBY.name(),
                epoch, now, now, -1, Objects.requireNonNull(incarnation, "incarnation")));
        LOG.debug("event=coordinator_registered coordinatorId={} host={} httpPort={} epoch={}",
                coordinatorId, host, httpPort, epoch);
    }
}
