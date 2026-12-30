package org.pangrova.testing.integration.e2e.coordination;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.MetaFixtureProcess;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/** Two signed Coordinators follow real Worker registrations, telemetry, drain and expiry. */
@E2ETest
class WorkerRegistryE2ETest {
    @Test
    void independentRegistriesConvergeAndOnlyLiveWorkersCanBePlaced(@TempDir Path work) throws Exception {
        var child = MetaFixtureProcess.start(work, "org.pangrova.metastore.client.LiveWorkerRegistryAuthority");
        try {
            assertThat(child.waitFor(4, TimeUnit.MINUTES)).as("Worker placement log %s", work).isTrue();
            assertThat(child.exitValue()).as("Worker placement log %s", work).isZero();
            try (var output = child.inputReader(StandardCharsets.UTF_8)) {
                assertThat(output.lines()).contains("PASS signed Worker placement");
            }
        } finally {
            if (child.isAlive()) child.destroyForcibly();
        }
    }
}
