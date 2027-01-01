package org.pangrova.testing.integration.e2e;

import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;

/** Shared network. The independent JDBC catalog and TPC-H oracle opt in to their external server. */
public final class SharedTestContainers {
    public static final Network NETWORK = Network.newNetwork();
    private static PostgreSQLContainer<?> external;

    public static synchronized PostgreSQLContainer<?> externalCatalog() {
        if (external == null) {
            var database = new PostgreSQLContainer<>("postgres:16-alpine")
                    .withNetwork(NETWORK)
                    .withDatabaseName("external_reference")
                    .withUsername("pangrova")
                    .withPassword("pangrova_test");
            try {
                database.start();
                external = database;
            } catch (RuntimeException | Error failure) {
                try (database) {
                    throw failure;
                }
            }
        }
        return external;
    }

    static synchronized void stopExternalCatalog() {
        if (external != null) {
            external.close();
            external = null;
        }
    }

    private SharedTestContainers() {}
}
