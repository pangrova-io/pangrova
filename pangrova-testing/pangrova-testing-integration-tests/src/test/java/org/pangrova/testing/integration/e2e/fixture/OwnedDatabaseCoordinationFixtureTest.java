package org.pangrova.testing.integration.e2e.fixture;

import org.junit.jupiter.api.Test;
import org.pangrova.coordinator.indexing.lifecycle.MaintenanceLeaderElection;
import org.pangrova.testing.testkit.E2ETest;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.sql.DataSource;
import java.sql.SQLException;

import static org.assertj.core.api.Assertions.assertThat;

/** Qualifies the owned database endpoint used by metadata and multi-coordinator fixtures. */
@E2ETest
@Testcontainers
class OwnedDatabaseCoordinationFixtureTest {
    @Container
    static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

    @Test
    void repeatedCanonicalMigrationsDoNotShareLeaseAndInvalidationAuthority() throws Exception {
        var first = MigratedPostgres.createOwnedDatabase(POSTGRES, "coordination_fixture");
        var second = MigratedPostgres.createOwnedDatabase(POSTGRES, "coordination_fixture");
        verify(first, second);
    }

    static void verify(DataSource first, DataSource second) throws Exception {
        assertThat(scalar(first, "SELECT current_database()"))
                .isNotEqualTo(scalar(second, "SELECT current_database()"));
        assertThat(scalar(first, "SELECT current_schema()"))
                .isNotEqualTo(scalar(second, "SELECT current_schema()"));
        assertThat(scalar(first, "SELECT to_regclass('materialization.attempt_plan_admissions')")).isNotNull();
        assertThat(scalar(second, "SELECT to_regclass('materialization.attempt_plan_admissions')")).isNotNull();

        // The same physical lease name is exclusive within one fixture and
        // independent across fixture databases.
        var namespace = new TestLeaseNamespace();
        var firstOwner = new MaintenanceLeaderElection(namespace.jdbc(first), "first");
        var contender = new MaintenanceLeaderElection(namespace.jdbc(first), "contender");
        var secondOwner = new MaintenanceLeaderElection(namespace.jdbc(second), "second");
        try {
            assertThat(firstOwner.tryAcquireOrRenew()).isTrue();
            assertThat(contender.tryAcquireOrRenew()).isFalse();
            assertThat(secondOwner.tryAcquireOrRenew()).isTrue();
            assertThat(firstOwner.release()).isTrue();
            assertThat(contender.tryAcquireOrRenew()).isTrue();
            assertThat(secondOwner.verifiedHeldEpoch()).isPresent();
        } finally {
            firstOwner.release();
            contender.release();
            secondOwner.release();
        }

        String before = scalar(second, "SELECT count(*) FROM invalidation_log");
        TableInvalidationProbe.verify(first, "test_catalog", "test_schema", "test_table");
        assertThat(scalar(second, "SELECT count(*) FROM invalidation_log")).isEqualTo(before);
        TableInvalidationProbe.verify(second, "test_catalog", "test_schema", "test_table");
    }

    private static String scalar(DataSource source, String sql) throws SQLException {
        try (var connection = source.getConnection(); var statement = connection.createStatement();
                var rows = statement.executeQuery(sql)) {
            assertThat(rows.next()).isTrue();
            return rows.getString(1);
        }
    }
}
