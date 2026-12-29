package org.pangrova.server.coordinator.bootstrap;

/** Requires one membership and lease authority before starting any process resources. */
final class CoordinatorLeaseBootstrap {
    private CoordinatorLeaseBootstrap() {}

    static void requireMeta(CoordinatorBootstrapConfig config, boolean selected) {
        if (System.getProperty("pangrova.coordination.lease.backend") != null) {
            throw new IllegalStateException("A Meta Coordinator cannot select a control lease backend");
        }
        if (config.metadataEnabled() || config.metadataJdbcConfig() != null) {
            throw new IllegalStateException("A Meta query host cannot select JDBC metadata");
        }
        if (!selected) {
            throw new IllegalStateException("Coordinator membership requires MetaServer");
        }
        if (!config.role().isQuery()) {
            throw new IllegalStateException("Standalone maintenance requires a Meta query host");
        }
    }
}
