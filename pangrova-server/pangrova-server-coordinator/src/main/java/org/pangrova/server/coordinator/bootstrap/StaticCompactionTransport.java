package org.pangrova.server.coordinator.bootstrap;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.coordinator.query.statement.IssuedCompactionStages;
import org.pangrova.coordinator.query.statement.WorkerCompactionRunHost;
import org.pangrova.transport.http.tls.PemMutualTls;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Bounded manifest and authenticated listener; each deployment supplies its own peers and routes. */
final class StaticCompactionTransport {
    private static final int MAX_MANIFEST_BYTES = 1024 * 1024;
    static final int MAX_PEERS = 4096;
    private static final int MAX_TCP_PORT = 65535;
    private static final int MAX_CREDENTIAL_BYTES = 4096;
    private static final int MIN_CREDENTIAL_BYTES = 32;

    private StaticCompactionTransport() {}

    static CompactionStageControlTransport start(Listener listener,
            List<StaticCompactionAdmission.PeerResources> workers,
            CoordinatorCompactionDeploymentFactory.IndependentPeerCredentialPolicy credentials,
            List<CompactionStageControlTransport.Endpoint<?>> routes) {
        var peers = qualifiedPeers(workers, credentials);
        return CompactionStageControlTransport.start(settings(listener),
                (tls, token) -> authenticatedPeer(peers, token), routes);
    }

    static CompactionStageControlTransport.Settings settings(Listener listener) {
        var address = new InetSocketAddress(listener.host(), listener.port());
        return new CompactionStageControlTransport.Settings(address,
                PemMutualTls.context(path(listener.certificateChain()), path(listener.privateKey()),
                        path(listener.rootCa())),
                listener.backlog(), listener.threads(), listener.queue(), millis(listener.drainTimeoutMs()));
    }

    static <T> T readManifest(Map<String, String> properties, Class<T> type) {
        if (!properties.keySet().equals(java.util.Set.of("manifest-file"))) {
            throw new IllegalArgumentException("Compaction deployment requires only manifest-file");
        }
        var file = path(properties.get("manifest-file"));
        try (var input = Files.newInputStream(file)) {
            byte[] bytes = input.readNBytes(MAX_MANIFEST_BYTES + 1);
            if (bytes.length == 0 || bytes.length > MAX_MANIFEST_BYTES) {
                throw new IllegalArgumentException("Invalid qualified compaction manifest size");
            }
            return JsonMapperFactory.create().enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readValue(bytes, type);
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot read the configured compaction deployment manifest", failure);
        }
    }

    static Map<String, IssuedCompactionStages.Peer> qualifiedPeers(
            List<StaticCompactionAdmission.PeerResources> workers,
            CoordinatorCompactionDeploymentFactory.IndependentPeerCredentialPolicy credentials) {
        var result = new HashMap<String, IssuedCompactionStages.Peer>();
        for (var worker : workers) {
            var value = credential(worker.credentialFile(), credentials);
            var peer = new IssuedCompactionStages.Peer(worker.workerId(), worker.key().identity().toProto());
            if (result.putIfAbsent(Sha256Digests.sha256Hex(value), peer) != null) {
                throw new IllegalArgumentException("Peer credentials must be independent per exact Worker");
            }
        }
        return Map.copyOf(result);
    }

    static String credential(String file,
            CoordinatorCompactionDeploymentFactory.IndependentPeerCredentialPolicy credentials) {
        try (var input = Files.newInputStream(path(file))) {
            byte[] bytes = input.readNBytes(MAX_CREDENTIAL_BYTES + 1);
            try {
                if (bytes.length < MIN_CREDENTIAL_BYTES || bytes.length > MAX_CREDENTIAL_BYTES) {
                    throw new IllegalArgumentException("Invalid independently provisioned peer credential size");
                }
                String credential = new String(bytes, StandardCharsets.UTF_8).strip();
                if (credential.length() < MIN_CREDENTIAL_BYTES || credential.chars().anyMatch(
                        c -> Character.isWhitespace(c) || Character.isISOControl(c))) {
                    throw new IllegalArgumentException("Invalid independently provisioned peer credential");
                }
                credentials.requireIndependent(credential);
                return credential;
            } finally {
                java.util.Arrays.fill(bytes, (byte) 0);
            }
        } catch (IOException failure) {
            throw new IllegalArgumentException("Cannot read independently provisioned peer credential", failure);
        }
    }

    static Optional<IssuedCompactionStages.Peer> authenticatedPeer(
            Map<String, IssuedCompactionStages.Peer> peers, String authorization) {
        if (authorization == null || !authorization.startsWith("Bearer ")
                || authorization.length() > MAX_CREDENTIAL_BYTES + 7) return Optional.empty();
        return Optional.ofNullable(peers.get(Sha256Digests.sha256Hex(authorization.substring(7))));
    }

    private static Path path(String file) {
        var value = Path.of(file);
        if (!value.isAbsolute() || !Files.isRegularFile(value)) {
            throw new IllegalArgumentException("Qualified compaction files require existing absolute paths");
        }
        return value;
    }

    static Duration millis(long value) {
        if (value <= 0) throw new IllegalArgumentException("Qualified compaction durations must be positive");
        return Duration.ofMillis(value);
    }

    record Listener(String host, int port, String certificateChain, String privateKey, String rootCa,
            int backlog, int threads, int queue, long drainTimeoutMs) {
        Listener {
            if (host == null || host.isBlank() || port <= 0 || port > MAX_TCP_PORT
                    || backlog <= 0 || threads <= 0 || queue <= 0) {
                throw new IllegalArgumentException("Qualified compaction requires an explicit bounded HTTPS listener");
            }
            path(certificateChain);
            path(privateKey);
            path(rootCa);
            millis(drainTimeoutMs);
        }
    }

    record Run(int maxActiveRuns, long leaseTtlMs, CompactionPlan.Budget budget, long runTimeoutMs,
            int pagesPerVisit, int workerActionsPerVisit, long visitTimeoutMs, long pollIntervalMs) {
        Run {
            millis(leaseTtlMs);
            if (maxActiveRuns <= 0 || pagesPerVisit > 64) {
                throw new IllegalArgumentException("Invalid bounded compaction run configuration");
            }
        }

        WorkerCompactionRunHost.Limits limits() {
            return new WorkerCompactionRunHost.Limits(budget, millis(runTimeoutMs), pagesPerVisit,
                    workerActionsPerVisit, millis(visitTimeoutMs), millis(pollIntervalMs));
        }
    }
}
