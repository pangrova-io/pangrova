package org.pangrova.testing.integration.e2e.speculation;

import org.junit.jupiter.api.Test;
import org.pangrova.testing.integration.e2e.SharedTestContainers;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.postgresql.ds.PGSimpleDataSource;

import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MetadataStatementCounterIntegrationTest extends ContainerTestBase {

    @Test
    void isolatedServerCountsActualStatementsAndRejectsReset() throws Exception {
        try (var postgres = SharedTestContainers.startIsolatedPostgres(SharedTestContainers.NETWORK)) {
            assertThat(postgres.getMappedPort(5432))
                    .isNotEqualTo(SharedTestContainers.POSTGRES.getMappedPort(5432));
            var dataSource = new PGSimpleDataSource();
            dataSource.setURL(postgres.getJdbcUrl());
            dataSource.setUser(postgres.getUsername());
            dataSource.setPassword(postgres.getPassword());
            var counter = MetadataStatementCounter.open(dataSource, true);
            String pattern = "INSERT INTO statement_counter_probe%";
            assertThat(counter.calls(pattern)).isZero();
            try (var connection = dataSource.getConnection();
                    var statement = connection.createStatement()) {
                statement.execute("CREATE TABLE statement_counter_probe (id bigint)");
                statement.executeUpdate("INSERT INTO statement_counter_probe VALUES (1)");
                assertThat(counter.calls(pattern)).isOne();
                statement.executeUpdate("INSERT INTO statement_counter_probe VALUES (2)");
                assertThat(counter.calls(pattern)).isEqualTo(2L);
                statement.execute("SELECT public.pg_stat_statements_reset()");
            }
            assertThatThrownBy(() -> counter.calls(pattern))
                    .isInstanceOf(SQLException.class)
                    .hasMessageContaining("Invalidated PostgreSQL statement counters");
        }
    }
}
