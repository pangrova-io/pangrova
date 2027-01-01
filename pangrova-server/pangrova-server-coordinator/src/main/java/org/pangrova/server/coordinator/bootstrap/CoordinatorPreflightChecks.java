package org.pangrova.server.coordinator.bootstrap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Checks the advertised transport address before accepting traffic. */
final class CoordinatorPreflightChecks {

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorPreflightChecks.class);

    private CoordinatorPreflightChecks() {
    }

    /**
     * Warns when the coordinator advertises a loopback address, which makes it
     * unreachable from any worker on another host.
     */
    static void validateAdvertisedHost(CoordinatorBootstrapConfig config) {
        if (config.transport().isLoopbackAdvertisedHost()) {
            LOG.warn("event=loopback_advertised_host host={}",
                    config.coordinatorTransportAdvertisedHost());
        }
    }
}
