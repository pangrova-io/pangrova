package org.pangrova.shuffle.server;

import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.testing.testkit.MetaShuffleAuthority;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Only the enrolled service can bind custody and only a live execution can create a scope. */
class ShuffleControlPlaneTopologyIntegrationTest {
    @Test
    void failsClosedOutsideTheSignedControlPlaneAndRetainsTheAcceptedBinding(@TempDir Path directory)
            throws Exception {
        try (var ca = new TestTlsAuthority(directory)) {
            var service = ca.issue("service", "localhost", false);
            var foreign = ca.issue("unregistered", "localhost", false);
            try (var meta = MetaShuffleAuthority.start(directory, service.certificateChain(), ca.root())) {
                var config = config(meta, service);
                try (var other = MetaShuffleStore.create(config(meta, foreign))) {
                    assertThatThrownBy(() -> other.requireObjectNamespace(config.objectStorage()))
                            .isInstanceOf(SecurityException.class);
                }
                String query = "shuffle-topology";
                String shuffle = "shuffle-test";
                var selected = meta.acquire(query, Duration.ofSeconds(60));
                var owner = ExecutionOwnerIdentity.newBuilder().setOwnerId(selected.ownerId())
                        .setOwnerIncarnation(selected.ownerIncarnation()).setFencingToken(selected.fencingToken()).build();
                var shape = new ShuffleServiceModel.AllocationShape(1, 1,
                        org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum
                                .forContiguousPartitions(query, 1, 2, 1));
                var expiry = System.currentTimeMillis() + 60_000;
                try (var store = MetaShuffleStore.create(config)) {
                    store.requireObjectNamespace(config.objectStorage());
                    assertThatThrownBy(() -> store.register(new ShuffleServiceModel.RegisterCommand(
                            shuffle, "missing-execution", 1, 2, owner, new ShuffleServiceModel.AllocationShape(1, 1,
                                    org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum
                                            .forContiguousPartitions("missing-execution", 1, 2, 1)), expiry)))
                            .isInstanceOf(SecurityException.class);
                    assertThat(store.findAllocation(shuffle)).isEmpty();
                    var allocation = store.register(new ShuffleServiceModel.RegisterCommand(
                            shuffle, query, 1, 2, owner, shape, expiry));
                    assertThat(allocation.owner()).isEqualTo(owner);
                }
                try (var restarted = MetaShuffleStore.create(config)) {
                    restarted.requireObjectNamespace(config.objectStorage());
                    assertThat(restarted.findAllocation(shuffle).orElseThrow().identity().queryId()).isEqualTo(query);
                    assertThat(meta.seal(query, owner.getFencingToken())).isTrue();
                    assertThatThrownBy(() -> restarted.read(shuffle)).isInstanceOf(SecurityException.class);
                }
            }
        }
    }

    private static ShuffleServiceConfig config(MetaShuffleAuthority meta, TestTlsAuthority.Identity service) {
        return new ShuffleServiceConfig(new ShuffleServiceConfig.Server(7443, "localhost", "localhost",
                List.of(new ShuffleServiceConfig.Endpoint("localhost", 7443, "localhost", 0, -1))),
                ShuffleMetaDeployment.config(meta.deployment()),
                new ShuffleServiceConfig.ObjectStorage("test", "shuffle", "us-east-1",
                        URI.create("http://127.0.0.1:1"), true, false),
                new ShuffleServiceConfig.Security(service.certificateChain(), service.privateKey(), meta.trust(),
                        Path.of("secret"), List.of("coordinator"), Duration.ofHours(1)),
                new ShuffleServiceConfig.Limits(1024, 1024 * 1024, 3 * 1024 * 1024, 4, 4, 16));
    }
}
