package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.coordinator.ai.embedding.SynchronousGeneratedWritePolicy;

import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Exercises the original startup composition; fixture evidence does not qualify a release. */
class SynchronousGeneratedWriteBootstrapTest {
    @Test
    void ordinaryStartupRetainsUnavailableGeneratedOwnerWithoutInventingEvidence() {
        var config = CoordinatorBootstrapConfig.withDefaults("ordinary-generated", 0);
        var ordinary = new QueryMaterializationFactory(dependencies(config, Optional.empty()));
        assertThat(ordinary.createGeneratedValue(null, () -> {
            throw new AssertionError("No generated journal without a durable owner");
        })).isNull();
    }

    @Test
    void explicitlyInstalledReleaseRequiresItsActualDurableOwner() {
        var config = CoordinatorBootstrapConfig.withDefaults("qualified-generated", 0);
        var fixture = SynchronousGeneratedWritePolicy.forQualifiedRelease("a".repeat(64), "a".repeat(64),
                "b".repeat(64), "c".repeat(64), Set.of(ConnectorFormat.ICEBERG));
        var installed = Optional.of(fixture);
        // The same immutable typed policy is supplied at the original host and generated-owner seam.
        assertThat(new CoordinatorBootstrap(config, null, null, null, null, installed)).isNotNull();
        var dependencies = dependencies(config, installed);
        assertThat(dependencies.synchronousGeneratedWrites()).containsSame(fixture);
        var factory = new QueryMaterializationFactory(dependencies);
        assertThatThrownBy(() -> factory.createGeneratedValue(null, () -> {
            throw new AssertionError("No generated journal without a durable owner");
        }))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("require the durable owner");
    }

    private static QueryMaterializationFactory.Dependencies dependencies(CoordinatorBootstrapConfig config,
            Optional<SynchronousGeneratedWritePolicy> policy) {
        return new QueryMaterializationFactory.Dependencies(config, null, null, null, null, null, null,
                null, null, null, null, null, Optional.empty(),
                new CoordinatorQueryReleasePolicies(policy, Optional.empty()), null);
    }
}
