package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Map;

/**
 * Trusted, explicitly configured role-classpath SPI. A provider owns the exact Worker resource
 * qualification and independently authenticated stage channel. A factory prepares a fresh
 * deployment without opening resources; the Coordinator owns actual startup and shutdown.
 */
@Experimental
public interface CoordinatorCompactionDeploymentFactory {
    int API_VERSION = 2;

    String providerId();

    int apiVersion();

    CoordinatorCompactionDeployment prepare(Map<String, String> properties,
            IndependentPeerCredentialPolicy credentials);

    /** Checks independence without exposing the Coordinator's own ordinary credentials. */
    @FunctionalInterface
    interface IndependentPeerCredentialPolicy {
        void requireIndependent(String peerCredential);
    }
}
