package org.pangrova.shuffle.server;

import org.pangrova.protocol.shuffle.codec.ShuffleProducerSetChecksum;
import org.pangrova.protocol.v2.ExecutionOwnerIdentity;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.pangrova.shuffle.server.ShuffleServiceModel.AllocationShape;
import org.pangrova.shuffle.server.ShuffleServiceModel.RegisterCommand;
import org.pangrova.testing.testkit.MetaShuffleAuthority;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;

final class ShuffleOwnerFixture implements AutoCloseable {
    private final TestTlsAuthority tls;
    final MetaShuffleAuthority authority;
    final ShuffleServiceConfig config;

    ShuffleOwnerFixture(Path work) throws Exception {
        tls = new TestTlsAuthority(work);
        var leaf = tls.issue("service", "localhost", false);
        authority = MetaShuffleAuthority.start(work, leaf.certificateChain(), tls.root());
        config = new ShuffleServiceConfig(new ShuffleServiceConfig.Server(7443, "shuffle", "shuffle",
                List.of(new ShuffleServiceConfig.Endpoint("shuffle", 7443, "shuffle", 0, -1))),
                ShuffleMetaDeployment.config(authority.deployment()),
                new ShuffleServiceConfig.ObjectStorage("unused", "renewal", "us-east-1",
                        URI.create("http://127.0.0.1:1"), true, false),
                new ShuffleServiceConfig.Security(leaf.certificateChain(), leaf.privateKey(), authority.trust(),
                        work.resolve("secret"), List.of("coordinator"), Duration.ofMinutes(1)),
                new ShuffleServiceConfig.Limits(1024, 1024 * 1024, 3 * 1024 * 1024, 4, 4, 16));
    }

    MetaShuffleStore connect() throws IOException {
        var store = MetaShuffleStore.create(config);
        try {
            store.requireObjectNamespace(config.objectStorage());
            return store;
        } catch (RuntimeException e) {
            store.close();
            throw e;
        }
    }

    static ExecutionOwnerIdentity identity(MetaShuffleAuthority.Owner owner) {
        return ExecutionOwnerIdentity.newBuilder().setOwnerId(owner.ownerId())
                .setOwnerIncarnation(owner.ownerIncarnation()).setFencingToken(owner.fencingToken()).build();
    }

    ExecutionOwnerIdentity acquire(String query) {
        return identity(authority.acquire(query, Duration.ofSeconds(60)));
    }

    static RegisterCommand registration(String query, String id, ExecutionOwnerIdentity owner, long epoch) {
        var shape = new AllocationShape(2, 2, ShuffleProducerSetChecksum.forContiguousPartitions(query, 2, epoch, 2));
        return new RegisterCommand(id, query, 2, epoch, owner, shape, System.currentTimeMillis() + 60_000);
    }

    @Override
    public void close() throws Exception {
        try {
            authority.close();
        } finally {
            tls.close();
        }
    }
}
