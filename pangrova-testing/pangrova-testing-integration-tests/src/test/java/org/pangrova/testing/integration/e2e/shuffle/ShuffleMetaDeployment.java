package org.pangrova.testing.integration.e2e.shuffle;

import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.testing.testkit.MetaShuffleAuthority.Deployment;

import java.time.Duration;

/** Both routes are selected by the same signed Root deployment. */
public final class ShuffleMetaDeployment {
    private ShuffleMetaDeployment() {}

    public static ShuffleServiceConfig.Meta config(Deployment session) {
        var custody = session.custody();
        var execution = session.execution();
        return new ShuffleServiceConfig.Meta("localhost", session.port(), "localhost",
                session.cluster(), session.group(), custody.epoch(), custody.revision(), custody.authorityEpoch(),
                execution.epoch(), execution.revision(), execution.authorityEpoch(),
                "shuffle", "shuffle-1", session.enrollment(), Duration.ofSeconds(10));
    }
}
