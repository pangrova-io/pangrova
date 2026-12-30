package org.pangrova.testing.testkit.lineage;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.pangrova.common.json.JsonMapperFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

import java.net.URI;
import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

/** Owned real OpenLineage reference server and its PostgreSQL journal; no replacement HTTP handlers. */
public final class ReferenceLineageBackend implements AutoCloseable {
    private static final long STARTUP_MINUTES = 2;
    private final Network network = Network.newNetwork();
    private final String password = UUID.randomUUID().toString();
    private final GenericContainer<?> database = new GenericContainer<>("postgres:16-alpine")
            .withNetwork(network).withNetworkAliases("lineage-postgres").withExposedPorts(5432)
            .withEnv("POSTGRES_DB", "lineage").withEnv("POSTGRES_USER", "lineage")
            .withEnv("POSTGRES_PASSWORD", password)
            .waitingFor(Wait.forLogMessage(".*database system is ready to accept connections.*\\n", 2));
    private GenericContainer<?> server;
    private final ObjectMapper json = JsonMapperFactory.shared();
    private final String namespace = "pangrova-lineage-" + UUID.randomUUID();

    /** Starts actual server health checks; the caller additionally exercises the SDK ingestion it needs. */
    public ReferenceLineageBackend() {
        try {
            database.start();
            String configuration = """
                    server:
                      applicationConnectors:
                        - type: http
                          port: 8080
                      adminConnectors:
                        - type: http
                          port: 8081
                    db:
                      driverClass: org.postgresql.Driver
                      url: jdbc:postgresql://lineage-postgres:5432/lineage
                      user: lineage
                      password: %s
                    migrateOnStartup: true
                    search:
                      enabled: false
                    graphql:
                      enabled: false
                    logging:
                      level: WARN
                    """.formatted(password);
            String image = System.getProperty("pangrova.test.marquez.image", "marquezproject/marquez:0.50.0");
            server = new GenericContainer<>(DockerImageName.parse(image))
                    .withNetwork(network).withExposedPorts(8080, 8081)
                    .withEnv("MARQUEZ_CONFIG", "/opt/marquez/pangrova-test.yml")
                    .withEnv("JAVA_OPTS", "-Xmx384m")
                    .withCopyToContainer(Transferable.of(configuration), "/opt/marquez/pangrova-test.yml")
                    .waitingFor(Wait.forHttp("/healthcheck").forPort(8081).forStatusCode(200))
                    .withStartupTimeout(Duration.ofMinutes(STARTUP_MINUTES));
            server.start();
        } catch (RuntimeException | Error failure) {
            try {
                close();
            } catch (RuntimeException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** Returns the actual mapped HTTP API root. */
    public URI endpoint() {
        return URI.create("http://" + server.getHost() + ":" + server.getMappedPort(8080));
    }

    /** Returns the isolated job namespace for this reference server owner. */
    public String namespace() { return namespace; }

    /** Read the external reference server's persisted events without installing its driver in the test kit. */
    public List<JsonNode> events(UUID runId) throws IOException, InterruptedException {
        String query = """
                SELECT encode(convert_to(event::text, 'UTF8'), 'hex') FROM lineage_events
                WHERE run_uuid = '%s'::uuid AND _event_type = 'RUN_EVENT'
                ORDER BY event_time, CASE WHEN event_type = 'START' THEN 0 ELSE 1 END
                """.formatted(java.util.Objects.requireNonNull(runId));
        var result = database.execInContainer("psql", "-X", "-qAt", "-v", "ON_ERROR_STOP=1",
                "-U", "lineage", "-d", "lineage", "-c", query);
        if (result.getExitCode() != 0) {
            throw new IOException("Cannot inspect OpenLineage reference events: " + result.getStderr());
        }
        List<JsonNode> events = new ArrayList<>();
        for (String row : result.getStdout().lines().toList()) {
            events.add(json.readTree(HexFormat.of().parseHex(row)));
        }
        return List.copyOf(events);
    }

    @Override
    public void close() {
        RuntimeException failure = null;
        for (AutoCloseable resource : new AutoCloseable[]{server, database, network}) {
            if (resource == null) continue;
            try {
                resource.close();
            } catch (Exception cleanup) {
                if (failure == null) {
                    failure = new IllegalStateException("Reference lineage resource cleanup failed", cleanup);
                } else {
                    failure.addSuppressed(cleanup);
                }
            }
        }
        if (failure != null) throw failure;
    }
}
