package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.metadata.ManagedBlobRetainedQualification;
import org.pangrova.server.coordinator.bootstrap.ManagedBlobQualificationMain;
import org.pangrova.server.coordinator.bootstrap.MaterializedDatasetQualificationMain;
import org.pangrova.server.worker.bootstrap.OssMaterializedQualificationWorkerMain;

import java.io.File;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class ProcessFixtureClasspathTest {
    @Test
    void launchesEveryActualFixtureAfterProductionRoleAndDeduplicatesSameArtifact() throws Exception {
        var coordinator = List.<Class<?>>of(ManagedBlobQualificationMain.class,
                ManagedBlobRetainedQualification.class, MaterializedDatasetQualificationMain.class);
        var worker = List.<Class<?>>of(OssMaterializedQualificationWorkerMain.class);
        for (var fixtures : List.of(coordinator, worker)) {
            var expected = new java.util.ArrayList<String>();
            expected.add("packaged-role.jar");
            for (Class<?> fixture : fixtures) {
                var path = Path.of(fixture.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
                if (!expected.contains(path)) expected.add(path);
            }
            var repeated = Stream.concat(fixtures.stream(), fixtures.stream()).toList();
            assertThat(ProcessFixtureClasspath.append("packaged-role.jar", repeated))
                    .isEqualTo(String.join(File.pathSeparator, expected));
        }
    }
}
