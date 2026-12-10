package org.pangrova.shuffle.server;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.pangrova.shuffle.config.ShuffleServiceConfig;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Startup contract between the independently owned shuffle chain and the metadata control plane:
 * the shuffle migrations and lifecycle statements address {@code public.execution_anchor} and
 * {@code public.execution_read_window} under those fixed production names.
 */
class ShuffleControlPlaneTopologyIntegrationTest {
    private static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>(
            DockerImageName.parse("postgres:16-alpine"));
    private static Path passwordFile;

    @BeforeAll
    static void startBackend() throws Exception {
        POSTGRES.start();
        passwordFile = Files.createTempFile("shuffle-topology", ".password");
        Files.writeString(passwordFile, POSTGRES.getPassword());
    }

    @AfterAll
    static void stopBackend() throws Exception {
        POSTGRES.stop();
        Files.deleteIfExists(passwordFile);
    }

    @Test
    void refusesToStartWhileTheControlPlaneIsAbsentFromPublic() throws Exception {
        String jdbcUrl = isolatedDatabase("absent");

        assertThatThrownBy(() -> PostgresShuffleStore.create(database(jdbcUrl)))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("public schema")
                .hasMessageContaining("execution_anchor")
                .hasMessageContaining("execution_read_window");

        // The diagnosis must precede the chain, so a rejected deployment leaves no partial schema.
        assertThat(qualifiedRelation(jdbcUrl, "shuffle.shuffle_query_scope")).isNull();
    }

    @Test
    void startsOnceTheMetadataChainHasLandedInPublic() throws Exception {
        String jdbcUrl = isolatedDatabase("present");
        Flyway.configure().dataSource(jdbcUrl, POSTGRES.getUsername(), POSTGRES.getPassword())
                .locations("classpath:db/migration").load().migrate();

        try (PostgresShuffleStore ignored = PostgresShuffleStore.create(database(jdbcUrl))) {
            assertThat(qualifiedRelation(jdbcUrl, "shuffle.shuffle_query_scope")).isNotNull();
        }
    }

    private static ShuffleServiceConfig.Database database(String jdbcUrl) {
        return new ShuffleServiceConfig.Database(jdbcUrl, POSTGRES.getUsername(), passwordFile, 2);
    }

    /** Each case needs its own {@code public} schema because that exact name is the contract. */
    private static String isolatedDatabase(String label) throws Exception {
        String name = "topology_" + label + "_" + System.nanoTime();
        try (var connection = DriverManager.getConnection(POSTGRES.getJdbcUrl(),
                POSTGRES.getUsername(), POSTGRES.getPassword());
                var statement = connection.createStatement()) {
            statement.execute("CREATE DATABASE " + name + " TEMPLATE template0");
        }
        String base = POSTGRES.getJdbcUrl();
        return base.substring(0, base.lastIndexOf('/')) + "/" + name;
    }

    private static Object qualifiedRelation(String jdbcUrl, String relation) throws Exception {
        try (var connection = DriverManager.getConnection(jdbcUrl, POSTGRES.getUsername(), POSTGRES.getPassword());
                var statement = connection.prepareStatement("SELECT to_regclass(?)")) {
            statement.setString(1, relation);
            try (var results = statement.executeQuery()) {
                assertThat(results.next()).isTrue();
                return results.getObject(1);
            }
        }
    }
}
