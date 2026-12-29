package org.pangrova.persistence.coordination.postgresql.membership;

import org.junit.jupiter.api.Test;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.coordination.api.membership.CoordinatorSnapshot;
import org.pangrova.persistence.coordination.api.exception.CoordinationStorageException;
import java.time.Duration;
import java.sql.SQLException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcCoordinatorRegistryFailureTest extends ContainerTestBase {
    @Test void missingRequiredProgressColumnIsNotLegacyUnknownProgress() throws Exception {
        var source = MigratedPostgres.create();
        var registry = new JdbcCoordinatorRegistry(source);
        long now = System.currentTimeMillis();
        registry.register(new CoordinatorSnapshot("node", "host", 8080, "LEADER", 1, now, now, 0));
        try (var connection = source.getConnection(); var statement = connection.createStatement()) {
            statement.execute("ALTER TABLE coordinator_registry DROP COLUMN last_processed_invalidation_id");
        }
        for (Runnable operation : java.util.List.<Runnable>of(() -> registry.getCoordinator("node"),
                () -> registry.liveLeaderRegistration("node", 1), () -> registry.getAllCoordinators(Duration.ofSeconds(30)),
                () -> registry.updateLastProcessedInvalidationId("node", null, 1))) {
            assertThatThrownBy(operation::run).isInstanceOf(CoordinationStorageException.class)
                    .hasCauseInstanceOf(SQLException.class);
        }
    }
}
