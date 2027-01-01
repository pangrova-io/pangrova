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
        return control(readRoster(file), tls, workers, health, exchange, paimonReads, java.util.Optional.empty(),
                java.util.Optional.empty(), java.util.Optional.empty());
    }

    static CoordinatorHttpServer.FileControl control(Roster roster, ShuffleTlsConfig tls, WorkerRegistry workers,
            CoordinatorBootstrapConfig.WorkerHealthConfig health, OrdinaryFileCustodyExchange exchange,
            java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
            java.util.Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads,
            java.util.Optional<org.pangrova.coordinator.generation.GenerationMultipartEndpoint> multipart,
            java.util.Optional<org.pangrova.server.coordinator.http.endpoint.ExternalIcebergIssuedReadProofResource
                    .OriginalRead> externalProof) {
        return services(roster, tls, workers, health, java.util.Optional.of(exchange), java.util.Optional.empty(),
                paimonReads, icebergReads, multipart, externalProof);
    }

    static CoordinatorHttpServer.FileControl services(Roster roster, ShuffleTlsConfig tls, WorkerRegistry workers,
            CoordinatorBootstrapConfig.WorkerHealthConfig health,
            java.util.Optional<OrdinaryFileCustodyExchange> exchange,
            java.util.Optional<CoordinatorTaskResource.HistoryProof> history,
            java.util.Optional<org.pangrova.coordinator.query.task.write.PaimonOriginalReadExchange> paimonReads,
            java.util.Optional<org.pangrova.coordinator.query.task.write.IcebergOriginalReadExchange> icebergReads,
            java.util.Optional<org.pangrova.coordinator.generation.GenerationMultipartEndpoint> multipart,
            java.util.Optional<org.pangrova.server.coordinator.http.endpoint.ExternalIcebergIssuedReadProofResource
                    .OriginalRead> externalProof) {
        if (exchange.isEmpty() && history.isEmpty() && paimonReads.isEmpty() && icebergReads.isEmpty()
                && multipart.isEmpty() && externalProof.isEmpty() && !roster.indexReferenceObserver()) {
            throw new IllegalStateException("Worker enrollment has no selected private task service");
        }
        return new CoordinatorHttpServer.FileControl(roster.port(),
                PemMutualTls.context(tls.certificateChain(), tls.privateKey(), tls.rootCa()),
                CoordinatorTaskResource.FileCustody.services(roster.peers(), workers,
                        Duration.ofMillis(health.suspectThresholdMs()), exchange, history, paimonReads,
                        icebergReads, multipart), externalProof,
                workers instanceof MetaWorkerRegistry meta ? java.util.Optional.of(meta::observeTelemetry)
                        : java.util.Optional.empty());
    }

    static Roster readRoster(Path file) {
        try (var in = Files.newInputStream(file)) {
            byte[] bytes = in.readNBytes(MAX_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_BYTES) {
                throw new IllegalArgumentException("Invalid task certificate enrollment size");
            }
            var roster = JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(bytes, Roster.class);
            if (roster.version() != 1) throw new IllegalArgumentException("Unknown task certificate enrollment");
            return roster;
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot load configured task certificate enrollment", failure);
        }
    }

    record Roster(int version, int port, Map<String, WorkerRegistrationIdentity> peers,
            boolean indexReferenceObserver, java.net.URI indexReferencePeer) {
        Roster(int version,int port,Map<String,WorkerRegistrationIdentity> peers){this(version,port,peers,false,null);}
        Roster {
            peers = Map.copyOf(peers);
            if(indexReferenceObserver && indexReferencePeer!=null)
                throw new IllegalArgumentException("A reference writer cannot enroll as its own private observer");
        }

        WorkerRegistrationIdentity requirePeer(String workerId) {
            var matches = peers.values().stream().filter(peer -> peer.workerId().equals(workerId)).toList();
            if (matches.size() != 1) {
                throw new IllegalArgumentException("Expected one custody enrollment for the qualified Worker");
            }
            return matches.get(0);
        }
    }
}
