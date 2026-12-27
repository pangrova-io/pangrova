package org.pangrova.persistence.coordination.postgresql.provider;

import org.pangrova.persistence.coordination.api.lease.DistributedLease;
import org.pangrova.persistence.coordination.api.membership.CoordinatorRegistry;
import org.pangrova.persistence.coordination.api.provider.CoordinationProvider;
import org.pangrova.persistence.coordination.api.provider.CoordinationProviderFactory;
import org.pangrova.persistence.coordination.postgresql.lease.JdbcDistributedLease;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcCoordinatorRegistry;

import javax.sql.DataSource;
import java.util.function.Function;

public final class JdbcCoordinationProviderFactory implements CoordinationProviderFactory {
    private static final org.slf4j.Logger LOG = org.slf4j.LoggerFactory.getLogger(
            JdbcCoordinationProviderFactory.class);

    @Override
    public int apiVersion() {
        return API_VERSION;
    }

    @Override
    public String id() {
        return "jdbc";
    }

    @Override
    public CoordinationProvider open(DataSource metadata, Function<String, String> setting) {
        LOG.warn("event=coordination_spof_posture backend=jdbc "
                + "message=\"multi-coordinator lease requires a highly available database\"");
        return new Provider(metadata);
    }

    private static final class Provider implements CoordinationProvider {
        private final DataSource metadata;
        private final DistributedLease lease;
        private CoordinatorRegistry registry;

        Provider(DataSource metadata) {
            this.metadata = metadata;
            this.lease = new JdbcDistributedLease(metadata);
        }

        @Override
        public DistributedLease lease() {
            return lease;
        }

        // A control lease may be selected independently of the membership authority.
        @Override
        public synchronized CoordinatorRegistry registry() {
            if (registry == null) registry = new JdbcCoordinatorRegistry(metadata);
            return registry;
        }

        @Override
        public void close() {
            // Both repositories borrow the pool owned by the server.
        }
    }
}
