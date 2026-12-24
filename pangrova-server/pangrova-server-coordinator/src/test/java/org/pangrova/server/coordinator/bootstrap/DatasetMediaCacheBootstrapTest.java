package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.config.PangrovaConfiguration;

import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DatasetMediaCacheBootstrapTest {
    @Test
    void datasetMediaCacheDefaultsAndMalformedDeploymentAreExplicit() {
        var defaults = PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(Map.of()));
        assertThat(defaults.datasetMediaCache()).isEqualTo(org.pangrova.config.DatasetMediaCacheSettings.defaults());
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.training-dataset.media-cache.mode", "LOCAL_REFERENCE"))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("LOCAL_REFERENCE");
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.training-dataset.media-cache.private-root", "/replica"))))
                .hasMessageContaining("MEMORY");
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.training-dataset.media-cache.mode", "JUICEFS"))))
                .hasMessageContaining("private replica root");
        assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(Map.of(
                "coordinator.training-dataset.media-cache.mode", "ALLUXIO",
                "coordinator.training-dataset.media-cache.private-root", "relative"))))
                .hasMessageContaining("absolute and normalized");
    }

    @Test
    @org.junit.jupiter.api.parallel.ResourceLock(org.junit.jupiter.api.parallel.Resources.SYSTEM_PROPERTIES)
    void datasetMediaReplicaRequiresOriginalQualifiedAuthenticatedQueryOwner() {
        String property = "pangrova.dataset.external-stage-media-qualification";
        String previous = System.getProperty(property);
        try {
            var options = new java.util.HashMap<String, String>(Map.of(
                    "coordinator.training-dataset.media-cache.mode", "JUICEFS",
                    "coordinator.training-dataset.media-cache.private-root", "/private/replica",
                    "security.enabled", "true", "tenant.enabled", "true", "security.auth.type", "OAUTH2",
                    "security.auth.properties.issuer-uri", "http://127.0.0.1:9",
                    "coordinator.internal-auth-secret", "a".repeat(32),
                    "indexing.enabled", "true", "indexing.base-path", "/private/index"));
            System.clearProperty(property);
            assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(
                    PangrovaConfiguration.fromYaml(options))).hasMessageContaining("qualified authenticated query owner");
            System.setProperty(property, "true");
            var config = PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(options));
            assertThat(config.datasetMediaCache().mode()).isEqualTo(
                    org.pangrova.config.enums.DatasetMediaCacheMode.JUICEFS);
            assertThat(config.datasetMediaCache().privateRoot()).contains(Path.of("/private/replica"));
            options.put("coordinator.training-dataset.media-cache.mode", "ALLUXIO");
            assertThat(PangrovaCoordinatorMain.buildBootstrapConfig(PangrovaConfiguration.fromYaml(options))
                    .datasetMediaCache().mode()).isEqualTo(org.pangrova.config.enums.DatasetMediaCacheMode.ALLUXIO);
            options.put("coordinator.role", "MAINTENANCE");
            assertThatThrownBy(() -> PangrovaCoordinatorMain.buildBootstrapConfig(
                    PangrovaConfiguration.fromYaml(options))).hasMessageContaining("qualified authenticated query owner");
        } finally {
            if (previous == null) System.clearProperty(property);
            else System.setProperty(property, previous);
        }
    }

}
