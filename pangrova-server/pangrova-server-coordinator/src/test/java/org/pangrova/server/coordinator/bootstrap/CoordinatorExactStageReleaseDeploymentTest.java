package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorExactStageReleaseDeploymentTest {
    private static final String GENERATION = "4fe9040a-8c6c-4ebe-9579-538dd0ec4678";
    private static final String DOMAIN = "c8e3d85d-a6ec-460d-adc7-42e8dbb8f054";
    private static final String INCARNATION = "bc13ce7b-8fe5-497e-aa7e-bed727e08192";

    @TempDir
    Path root;

    @Test
    void ordinaryCoordinatorDoesNotRequestExactFileRoles() throws Exception {
        assertThat(CoordinatorExactStageReleaseDeployment.load(new String[] {"--config", "coordinator.yml"}, null))
                .isEmpty();
    }

    @Test
    void settingsWithoutIndependentEvidenceCannotEnrollWorker() {
        String[] args = {"--exact-stage-coordinator-settings", root.resolve("enrollment.json").toString()};
        assertThatIllegalArgumentException()
                .isThrownBy(() -> CoordinatorExactStageReleaseDeployment.load(args, null))
                .withMessageContaining("all three explicit deployment paths");
    }

    @Test
    void settingsPinOriginalAdmissionDomainAndProcessIncarnation() throws Exception {
        var local = Files.writeString(root.resolve("enrollment.json"), settings(1024));
        var parsed = CoordinatorExactStageReleaseDeployment.readSettings(local);
        assertThat(parsed.workerId()).isEqualTo("file-worker");
        assertThat(parsed.execution().admissionDomainId()).isEqualTo(DOMAIN);
        assertThat(parsed.execution().incarnationId()).isEqualTo(INCARNATION);
        assertThat(parsed.maxReadBytes()).isEqualTo(1024);
        assertThat(parsed.keys().activeGeneration().toString()).isEqualTo(GENERATION);
    }

    @Test
    void settingsRefuseAnUnboundedCatalogRead() throws Exception {
        var local = Files.writeString(root.resolve("enrollment.json"), settings(Long.MAX_VALUE));
        assertThatThrownBy(() -> CoordinatorExactStageReleaseDeployment.readSettings(local))
                .rootCause().isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("bounded Coordinator concurrency and read bytes");
    }

    private static String settings(long maxReadBytes) {
        return """
                {"workerId":"file-worker",
                 "execution":{"admission_domain_id":"%s","incarnation_id":"%s"},
                 "storage":{"file.storage-backend":"s3"},
                 "keys":{"activeGeneration":"%s",
                         "generations":{"%s":{"prefix":"ENV","key":"STAGE_KEY","tenantId":null}}},
                 "maxConcurrent":1,"maxReadBytes":%d}
                """.formatted(DOMAIN, INCARNATION, GENERATION, GENERATION, maxReadBytes);
    }
}
