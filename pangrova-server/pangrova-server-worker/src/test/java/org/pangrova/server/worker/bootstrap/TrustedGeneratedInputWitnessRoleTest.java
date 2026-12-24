package org.pangrova.server.worker.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.server.bootstrap.GeneratedInputWitnessDeployment;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TrustedGeneratedInputWitnessRoleTest {
    @Test
    void signedRoleCannotBeReusedForDifferentGeometryOrOtherRole(@TempDir Path root) throws Exception {
        var settings = new GeneratedInputWitnessDeployment.Settings("worker", "tenant", root.toString());
        var verified = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.GENERATED_INPUT_WITNESS_LOCAL_READ,
                Set.of("GENERATED_INPUT_WITNESS:LOCAL_READ_V1:" + settings.sha256()));
        var role = GeneratedInputWitnessDeployment.role(verified, settings);
        assertThat(role.workerId()).isEqualTo("worker");
        assertThat(role.tenant()).isEqualTo("tenant");
        assertThat(role.root()).isEqualTo(root);
        assertThat(role.supports("worker", null)).isFalse();
        assertThatThrownBy(() -> GeneratedInputWitnessDeployment.role(verified,
                new GeneratedInputWitnessDeployment.Settings("foreign", "tenant", root.toString())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GeneratedInputWitnessDeployment.role(verified,
                new GeneratedInputWitnessDeployment.Settings("worker", "foreign", root.toString())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> GeneratedInputWitnessDeployment.role(verified,
                new GeneratedInputWitnessDeployment.Settings("worker", "tenant", root.resolve("other").toString())))
                .isInstanceOf(IllegalArgumentException.class);
        var other = TrustedOfficialIndexWorkerReleaseTest.signed(root,
                TrustedReleaseRole.OFFICIAL_SCALAR_INDEX_SELECTED_READ, Set.of("LANCE15:S3:STABLE_ID:BTREE:reader"));
        assertThatThrownBy(() -> GeneratedInputWitnessDeployment.role(other, settings))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void deploymentMustBeExplicitAndExact(@TempDir Path root) throws Exception {
        assertThat(WorkerGeneratedInputWitnessDeployment.load(new String[0], "worker")).isEmpty();
        assertThatThrownBy(() -> WorkerGeneratedInputWitnessDeployment.load(
                new String[] {"--generated-input-witness-release", "/unused"}, "worker"))
                .isInstanceOf(IllegalArgumentException.class);
        Path file = root.resolve("settings.json");
        String body = "{\"workerId\":\"worker\",\"tenant\":\"tenant\",\"root\":\"" + root + "\"}";
        Files.writeString(file, body);
        assertThat(GeneratedInputWitnessDeployment.settings(file).sha256()).isEqualTo(
                new GeneratedInputWitnessDeployment.Settings("worker", "tenant", root.toString()).sha256());
        Files.writeString(file, body + "{}");
        assertThatThrownBy(() -> GeneratedInputWitnessDeployment.settings(file)).isInstanceOf(Exception.class);
        Files.writeString(file, body.replace("\"tenant\":\"tenant\"", "\"tenant\":\"tenant\",\"tenant\":\"other\""));
        assertThatThrownBy(() -> GeneratedInputWitnessDeployment.settings(file)).isInstanceOf(Exception.class);
        Files.writeString(file, body.replace("\"tenant\":\"tenant\"", "\"tenant\":\"tenant\",\"extra\":1"));
        assertThatThrownBy(() -> GeneratedInputWitnessDeployment.settings(file)).isInstanceOf(IllegalArgumentException.class);
    }
}
