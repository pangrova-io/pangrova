package org.pangrova.server.bootstrap;

import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.YamlConfigLoader;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.metastore.client.RootRecoveryAuthorityClient;

import java.io.IOException;
import java.nio.file.Path;
import java.time.Instant;

/** Administrator commands never inherit a server process's defaults or credentials. */
final class MetaAdministrator {
    private MetaAdministrator() {}

    static MetaClientDeployment open(Path file) throws IOException {
        return new MetaClientDeployment(MetaDeploymentSettings.from(
                PangrovaConfiguration.fromYaml(YamlConfigLoader.load(file))));
    }

    static void requireCurrent(RootRecoveryAuthorityClient client, long revision, Instant end,
            MetaCallDeadline workflow) {
        if (!(client.readAdministrator(end, workflow) instanceof RootRecoveryAuthorityClient.Administrator current)
                || current.enrollmentRevision() != revision) {
            throw new IllegalStateException("Current Root administrator unavailable");
        }
    }
}
