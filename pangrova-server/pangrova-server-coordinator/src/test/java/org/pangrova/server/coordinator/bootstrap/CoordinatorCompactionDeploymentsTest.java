package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.CoordinatorOptions;

import java.time.Duration;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CoordinatorCompactionDeploymentsTest {
    private static final String OPTION = CoordinatorOptions.COMPACTION_DEPLOYMENT_PROVIDER.key();
    private static final String PROPERTY = "coordinator.compaction.deployment.properties.deployment-file";
    private static final CoordinatorBootstrapConfig CONFIG = CoordinatorBootstrapConfig.withDefaults("coordinator", 0);

    @Test
    void defaultDoesNotDiscoverOrPrepareUnconfiguredDeployments() {
        assertThat(CoordinatorCompactionDeployments.prepare(PangrovaConfiguration.fromYaml(Map.of()), CONFIG,
                () -> { throw new AssertionError("Disabled deployment must not discover providers"); })).isEmpty();
        assertThatThrownBy(() -> CoordinatorCompactionDeployments.prepare(
                PangrovaConfiguration.fromYaml(Map.of(PROPERTY, "/deployment/settings")), CONFIG, List.of()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("require an enabled provider");
    }

    @Test
    void packagedLanceProviderIsOptInAndRequiresAnExplicitManifest() {
        var configuration = PangrovaConfiguration.fromYaml(Map.of(OPTION, "lance-static"));
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(configuration, CONFIG))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("requires only manifest-file");
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(
                PangrovaConfiguration.fromYaml(Map.of()), CONFIG).isStarted()).isFalse();
    }

    @Test
    void configuredProviderReceivesOnlyItsScopedPropertiesBeforeStartup() {
        var prepares = new AtomicInteger();
        var expected = deployment();
        var provider = new Provider("fleet", CoordinatorCompactionDeploymentFactory.API_VERSION, properties -> {
            assertThat(properties).isEqualTo(Map.of("deployment-file", "/deployment/settings"));
            prepares.incrementAndGet();
            return expected;
        });
        var configuration = PangrovaConfiguration.fromYaml(Map.of(OPTION, "fleet",
                PROPERTY, "/deployment/settings", "coordinator.id", "other"));
        assertThat(CoordinatorCompactionDeployments.prepare(configuration, CONFIG, List.of(
                new Provider("other", CoordinatorCompactionDeploymentFactory.API_VERSION, unused -> { throw new AssertionError("Not selected"); }), provider)))
                .containsSame(expected);
        assertThat(prepares).hasValue(1);
    }

    @Test
    void namedProviderSelectsTheTypedLaunchPathWithoutOpeningResources() {
        var base = deployment();
        var prepares = new AtomicInteger();
        var provider = new CoordinatorCompactionDeploymentFactory() {
            @Override public String providerId() { return "lance-fleet"; }
            @Override public int apiVersion() { return API_VERSION; }
            @Override public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
                    IndependentPeerCredentialPolicy credentials) {
                throw new AssertionError("Cannot discard verified startup by using the old preparation path");
            }
            @Override public Launch prepareLaunch(Map<String, String> properties,
                    IndependentPeerCredentialPolicy credentials) {
                prepares.incrementAndGet();
                return new Launch(base, Optional.empty());
            }
        };
        var configuration = PangrovaConfiguration.fromYaml(Map.of(OPTION, "lance-fleet"));
        var result = CoordinatorCompactionDeployments.prepareLaunch(configuration, CONFIG, List.of(provider))
                .orElseThrow();
        assertThat(result.base()).isSameAs(base);
        assertThat(result.lance()).isEmpty();
        assertThat(prepares).hasValue(1);
    }

    @Test
    void mainAndEmbeddedConfigurationCannotFallBackWhenNamedProviderIsMissing() {
        var configuration = PangrovaConfiguration.fromYaml(Map.of(OPTION, "not-installed"));
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(configuration, CONFIG))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Missing configured");
        assertThatThrownBy(() -> PangrovaCoordinatorMain.qualifiedBootstrap(configuration, CONFIG, deployment()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("cannot also configure");
    }

    @Test
    void acceptsIndependentTrustedOriginalRolesOnlyOnTheExistingQueryOwner(@TempDir Path directory) {
        var calls = new AtomicInteger();
        var paimon = new PaimonOriginalSdkWriteDeployment((binding, tenant) -> {
            calls.incrementAndGet();
            return false;
        }, directory.resolve("paimon"));
        var iceberg = new IcebergOriginalSdkWriteDeployment((binding, tenant) -> {
            calls.incrementAndGet();
            return false;
        }, directory.resolve("iceberg"), 1024);
        var ordinary = PangrovaConfiguration.fromYaml(Map.of());
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(ordinary, CONFIG,
                Optional.of(paimon), Optional.of(iceberg)).isStarted()).isFalse();
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(ordinary, CONFIG,
                Optional.empty(), Optional.of(iceberg)).isStarted()).isFalse();
        assertThat(PangrovaCoordinatorMain.configuredBootstrap(ordinary, CONFIG).isStarted()).isFalse();
        assertThat(calls).hasValue(0);
        var maintenance = PangrovaConfiguration.fromYaml(Map.of(CoordinatorOptions.COORDINATOR_ROLE.key(),
                "maintenance"));
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(maintenance);
        assertThatThrownBy(() -> PangrovaCoordinatorMain.configuredBootstrap(maintenance, config,
                Optional.empty(), Optional.of(iceberg)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("query owner");
        assertThat(calls).hasValue(0);
    }

    @Test
    void duplicateOrIncompatibleProviderFailsBeforePreparation() {
        var configured = PangrovaConfiguration.fromYaml(Map.of(OPTION, "fleet"));
        var provider = new Provider("fleet", CoordinatorCompactionDeploymentFactory.API_VERSION, unused -> { throw new AssertionError("Cannot prepare"); });
        assertThatThrownBy(() -> CoordinatorCompactionDeployments.prepare(
                configured, CONFIG, List.of(provider, provider)))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Duplicate");
        assertThatThrownBy(() -> CoordinatorCompactionDeployments.prepare(configured, CONFIG, List.of(
                provider, new Provider("incompatible", 1, unused -> deployment()))))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("Invalid compaction");
    }

    private static CoordinatorCompactionDeployment deployment() {
        return new CoordinatorCompactionDeployment(target -> Optional.empty(),
                (worker, security, work) -> Optional.empty(), 1, Duration.ofSeconds(30),
                operations -> { throw new AssertionError("Preparation cannot start the transport"); });
    }

    private record Provider(String providerId, int apiVersion,
            Function<Map<String, String>, CoordinatorCompactionDeployment> prepared)
            implements CoordinatorCompactionDeploymentFactory {
        @Override
        public CoordinatorCompactionDeployment prepare(Map<String, String> properties,
                IndependentPeerCredentialPolicy credentials) {
            return prepared.apply(properties);
        }
    }
}
