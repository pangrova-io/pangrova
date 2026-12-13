package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordinator.query.statement.LanceCompactionWorkerBinding;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class LanceCompactionEnrollmentManifestTest {
    @Test
    void readsOnlyBoundedVersionedLocalEnrollment(@TempDir Path directory) throws Exception {
        var peer = new LanceRecordedCompactionDeployment.EnrolledPeer(TrustedReleaseRole.LANCE_COMPACT_RECORDED_PLANNER,
                new LanceCompactionWorkerBinding("planner",
                        new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString()),
                        "planner.example", 8080, 8443, "a".repeat(64)), "b".repeat(64));
        var mapper = JsonMapperFactory.create();
        var file = directory.resolve("peers.json");
        Files.write(file, mapper.writeValueAsBytes(Map.of("version", 1, "peers", List.of(peer))));
        assertThat(LanceCompactionEnrollmentManifest.read(file)).containsExactly(peer);

        for (var rejected : List.of(Map.of("version", 2, "peers", List.of(peer)),
                Map.of("version", 1, "peers", Collections.nCopies(65, peer)),
                Map.of("version", 1, "peers", List.of(peer), "acceptance", true))) {
            Files.write(file, mapper.writeValueAsBytes(rejected));
            assertThatThrownBy(() -> LanceCompactionEnrollmentManifest.read(file))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }
}
