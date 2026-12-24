package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs the actual official SDK local HTTPS probe, independently of Docker or a Native library. */
class GeneratedValuesOssObjectsTest {
    @Test
    void independentOrdinaryAndPrivateSdkReadersReopenOriginalVersion(@TempDir Path scratch) throws Exception {
        try (var fixture = new GeneratedValuesOssObjects(scratch)) {
            assertThat(fixture.probeOriginal()).isNotBlank().isNotEqualTo("null");
            assertThat(fixture.ordinaryCredential()).isNotEqualTo(fixture.privateCredential());
        }
    }
}
