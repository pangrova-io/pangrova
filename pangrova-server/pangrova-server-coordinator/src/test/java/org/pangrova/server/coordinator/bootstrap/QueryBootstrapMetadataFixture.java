package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.metadata.MetadataBootstrap;

import java.nio.file.Path;
import java.util.Objects;

/** Owns the normal running Meta-backed query Coordinator, not a separate catalog repository. */
final class QueryBootstrapMetadataFixture implements AutoCloseable {
    private final MetaOrdinaryFixture live;
    private boolean closed;

    static QueryBootstrapMetadataFixture open(Path directory) throws Exception {
        return new QueryBootstrapMetadataFixture(MetaOrdinaryFixture.open(directory));
    }

    QueryBootstrapMetadataFixture(MetaOrdinaryFixture live) {
        this.live = Objects.requireNonNull(live, "live Meta Coordinator");
        live.host().runningQuery();
    }

    MetaOrdinaryFixture live() {
        if (closed) throw new IllegalStateException("Query metadata fixture is closed");
        live.host().runningQuery();
        return live;
    }

    MetadataBootstrap bootstrap() {
        return Objects.requireNonNull(live().host().getMetadataBootstrap(), "running Metadata service");
    }

    @Override
    public void close() throws Exception {
        if (!closed) {
            closed = true;
            live.close();
        }
    }
}
