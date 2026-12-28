package org.pangrova.coordinator.coordination;

import org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry;
import org.pangrova.coordination.api.enums.CoordinatorRole;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Objects;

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
}
