package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.persistence.security.postgresql.mask.JdbcColumnMaskStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcGrantStore;
import org.pangrova.persistence.security.postgresql.policy.JdbcRoleStore;
import org.pangrova.persistence.security.postgresql.rowfilter.JdbcRowPolicyStore;
import org.pangrova.security.api.authorization.TableReadPolicySource;
import org.pangrova.security.mask.ColumnMaskingProcessor;
import org.pangrova.security.policy.authorization.DynamicRbacAccessControl;
import org.pangrova.security.rowfilter.RowLevelSecurityFilter;

import javax.sql.DataSource;

/** Isolated grant and storage-profile contract tests. Never installed by the Coordinator. */
final class PostgresGrantFixture {
    private PostgresGrantFixture() {}

    static SecurityBootstrap bootstrap(CoordinatorBootstrapConfig config, DataSource source) {
        return new SecurityBootstrap(config, () -> {
            if (source == null) {
                throw new IllegalStateException("Security requires the authoritative PostgreSQL datasource");
            }
            var roles = new JdbcRoleStore(source);
            roles.verifyReadAuthority();
            var policies = TableReadPolicySource.separate(new RowLevelSecurityFilter(new JdbcRowPolicyStore(source)),
                    new ColumnMaskingProcessor(new JdbcColumnMaskStore(source)));
            return new DynamicRbacAccessControl(new JdbcGrantStore(source), roles, policies, roles);
        });
    }
}
