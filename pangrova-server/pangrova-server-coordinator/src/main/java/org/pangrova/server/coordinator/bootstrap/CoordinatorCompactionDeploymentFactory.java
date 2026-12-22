package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Experimental;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;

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

    /** Named providers may stage verified Lance startup on the same qualified deployment owner. */
    default Launch prepareLaunch(Map<String, String> properties, IndependentPeerCredentialPolicy credentials) {
        return new Launch(prepare(properties, credentials), Optional.empty());
    }

    /** A prepared base plus optional verified, late-composed Lance maintenance. */
    record Launch(CoordinatorCompactionDeployment base, Optional<LanceRecordedCompactionDeployment.Startup> lance) {
        public Launch {
            Objects.requireNonNull(base);
            Objects.requireNonNull(lance);
            if (lance.isPresent() && base.lancePlanning().isPresent()) {
                throw new IllegalArgumentException("Named deployment must not install the same Lance role twice");
            }
        }
    }

    /** Checks independence without exposing the Coordinator's own ordinary credentials. */
    @FunctionalInterface
    interface IndependentPeerCredentialPolicy {
        void requireIndependent(String peerCredential);
    }
}
