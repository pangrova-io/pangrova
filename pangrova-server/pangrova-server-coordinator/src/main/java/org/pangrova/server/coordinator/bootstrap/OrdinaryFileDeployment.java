package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordinator.query.task.write.OrdinaryFileCustodyExchange;
import org.pangrova.coordinator.transport.ShuffleTlsConfig;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.server.coordinator.http.CoordinatorHttpServer;
import org.pangrova.server.coordinator.http.endpoint.CoordinatorTaskResource;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;

/** Operator-provisioned pins, never Worker-submitted registration fields or request credentials. */
final class OrdinaryFileDeployment {
    private static final int MAX_BYTES = 1024 * 1024;

    private OrdinaryFileDeployment() {}

    static CoordinatorHttpServer.FileControl load(Path file, ShuffleTlsConfig tls, WorkerRegistry workers,
            CoordinatorBootstrapConfig.WorkerHealthConfig health, OrdinaryFileCustodyExchange exchange) {
        return load(file, tls, workers, health, exchange, java.util.Optional.empty());
    }

    static CoordinatorHttpServer.FileControl load(Path file, ShuffleTlsConfig tls, WorkerRegistry workers,
            CoordinatorBootstrapConfig.WorkerHealthConfig health, OrdinaryFileCustodyExchange exchange,
            java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads) {
        return load(file, tls, workers, health, exchange, paimonReads, java.util.Optional.empty());
    }

    static CoordinatorHttpServer.FileControl load(Path file, ShuffleTlsConfig tls, WorkerRegistry workers,
            CoordinatorBootstrapConfig.WorkerHealthConfig health, OrdinaryFileCustodyExchange exchange,
            java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
            java.util.Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads) {
        try (var in = Files.newInputStream(file)) {
            byte[] bytes = in.readNBytes(MAX_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_BYTES) {
                throw new IllegalArgumentException("Invalid task certificate enrollment size");
            }
            var roster = JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(bytes, Roster.class);
            if (roster.version() != 1) throw new IllegalArgumentException("Unknown task certificate enrollment");
            return new CoordinatorHttpServer.FileControl(roster.port(),
                    PemMutualTls.context(tls.certificateChain(), tls.privateKey(), tls.rootCa()),
                    CoordinatorTaskResource.FileCustody.registered(roster.peers(), workers,
                            Duration.ofMillis(health.suspectThresholdMs()), exchange, paimonReads, icebergReads));
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot load configured task certificate enrollment", failure);
        }
    }

    private record Roster(int version, int port, Map<String, WorkerRegistrationIdentity> peers) {}
}
