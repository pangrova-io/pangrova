package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/** Provision packaged static providers with the exact live Worker processes. */
public enum SdkCompactionFixtureManifest {
    ICEBERG("iceberg", "iceberg-ordinary"),
    PAIMON("paimon", "paimon");

    private static final long MIB = 1024L * 1024L;

    // The SDK charges the larger of physical bytes and two 256 MiB target files for this bucket.
    private static final long WORKING_SET = 512 * MIB;

    private final String format;
    private final String role;

    SdkCompactionFixtureManifest(String format, String role) {
        this.format = format;
        this.role = role;
    }

    public String format() { return format; }
    public String workerRole() { return role; }

    public record Peer(String workerId, WorkerExecutionIdentity identity, Path token) {
        private StaticCompactionAdmission.PeerResources resources(String tenant) {
            return new StaticCompactionAdmission.PeerResources(workerId, identity.admissionDomainId(),
                    identity.incarnationId(), token.toString(), Set.of(tenant), 1,
                    WORKING_SET, 64 * MIB, 64 * MIB, 64 * MIB);
        }
    }

    public Path write(Path root, int port, TestTlsAuthority.Identity coordinator, Path ca,
            String tenant, CatalogExecutionBinding binding, List<Peer> workers) throws IOException {
        var scope = new StaticCompactionAdmission.CatalogScope(binding.getCatalogName(),
                binding.getCatalogIncarnationId(), binding.getCatalogRevision(),
                HexFormat.of().formatHex(binding.getConfigurationFingerprint().getDigest().toByteArray()), tenant);
        var listener = new StaticCompactionTransport.Listener("127.0.0.1", port,
                coordinator.certificateChain().toString(), coordinator.privateKey().toString(), ca.toString(),
                16, 4, 16, 2000);
        var budget = new CompactionPlan.Budget(8, 65536, this == ICEBERG ? 8 : 2, 16 * MIB, WORKING_SET, 8, 16 * MIB);
        var run = new StaticCompactionTransport.Run(1, 120_000, budget, 90_000, 4, 8, 10_000, 50);
        var peers = workers.stream().map(peer -> peer.resources(tenant)).toList();
        Object manifest = switch (this) {
            case PAIMON -> new PaimonCompactionDeploymentFactory.Manifest(1, listener, run,
                    List.of(scope), peers, List.of(), List.of(), List.of(), List.of(), List.of());
            case ICEBERG -> new IcebergCompactionDeploymentFactory.Manifest(1, listener, run,
                    new IcebergCompactionDeploymentFactory.Metadata(
                            Files.createDirectory(root.resolve("metadata")).toString(),
                            8 * MIB, 32 * MIB, 65536, 4),
                    List.of(scope), peers, List.of());
        };
        var path = root.resolve(format + "-compaction-deployment.json");
        JsonMapperFactory.shared().writeValue(path.toFile(), manifest);
        return path;
    }
}
