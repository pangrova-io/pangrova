package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.PangrovaConfiguration;
import org.pangrova.config.constants.CoordinatorOptions;
import org.pangrova.coordinator.query.statement.IcebergWorkerStageOperations;
import org.pangrova.protocol.catalog.CompactionPlanningRequest;
import org.pangrova.protocol.v2.WorkerExecutionIdentity;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Actual configured production SPI; test values belong to the original registered Worker only. */
public final class IcebergStageDeploymentTestSupport {
    private static final long MIB = 1024 * 1024;

    private IcebergStageDeploymentTestSupport() {}

    /** Provision and start the existing listener with the real fixture's exact Worker and catalog deployment. */
    public static CoordinatorCompactionDeployment.StageControlLifetime start(Path directory, int port, Path ca,
            TestTlsAuthority.Identity server, Path credential, String worker, WorkerExecutionIdentity identity,
            CompactionPlanningRequest original, IcebergWorkerStageOperations operations,
            java.util.Optional<org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget> nativeSort) {
        return start(directory, port, ca, server, credential, worker, identity, original, operations, nativeSort, false);
    }

    public static CoordinatorCompactionDeployment.StageControlLifetime start(Path directory, int port, Path ca,
            TestTlsAuthority.Identity server, Path credential, String worker, WorkerExecutionIdentity identity,
            CompactionPlanningRequest original, IcebergWorkerStageOperations operations,
            java.util.Optional<org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortBudget> nativeSort,
            boolean deleteAware) {
        var binding = original.catalog();
        var scope = new StaticCompactionAdmission.CatalogScope(binding.getCatalogName(), binding.getCatalogIncarnationId(),
                binding.getCatalogRevision(), HexFormat.of().formatHex(binding.getConfigurationFingerprint()
                        .getDigest().toByteArray()), original.tenant());
        var peer = new StaticCompactionAdmission.PeerResources(worker, identity.getAdmissionDomainId(),
                identity.getIncarnationId(), credential.toString(), Set.of(original.tenant()), 1,
                8 * MIB, nativeSort.map(b -> Math.addExact(b.sdkSpoolBytes(), b.veloxSpillBytes())).orElse(4 * MIB),
                16 * MIB, 4 * MIB);
        var listener = new StaticCompactionTransport.Listener("localhost", port,
                server.certificateChain().toString(), server.privateKey().toString(), ca.toString(), 4, 2, 4, 8000);
        var run = new StaticCompactionTransport.Run(1, 30000, original.budget(), 60000, 2, 2, 200, 100);
        var metadata = new IcebergCompactionDeploymentFactory.Metadata(directory.toString(), 2 * MIB, 4 * MIB, 4096, 4);
        var manifest = new IcebergCompactionDeploymentFactory.Manifest(1, listener, run, metadata,
                List.of(scope), List.of(peer), nativeSort.stream().map(b -> new IcebergCompactionDeploymentFactory.SortPeer(
                        worker, identity.getAdmissionDomainId(), identity.getIncarnationId(), b)).toList(),
                deleteAware ? List.of(new IcebergCompactionDeploymentFactory.DeleteAwarePeer(
                        worker, identity.getAdmissionDomainId(), identity.getIncarnationId(), scope)) : List.of());
        var path = directory.resolve("iceberg-compaction.json");
        try {
            JsonMapperFactory.writer().writeValue(path.toFile(), manifest);
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
        var configured = PangrovaConfiguration.fromYaml(Map.of(
                CoordinatorOptions.COMPACTION_DEPLOYMENT_PROVIDER.key(), "iceberg-static",
                "coordinator.compaction.deployment.properties.manifest-file", path.toString()));
        var deployment = CoordinatorCompactionDeployments.prepare(configured,
                CoordinatorBootstrapConfig.withDefaults("test-coordinator", 0)).orElseThrow();
        var expected = new IcebergCompactionQualification(binding, original.tenant(), metadata.resources(),
                manifest.provisionedSort(), manifest.provisionedDeleteAware().getOrDefault(scope, Set.of()));
        if (!deployment.ordinaryIceberg().equals(List.of(expected)) || deployment.preparedRecovery().isPresent()) {
            throw new IllegalStateException("Configured Iceberg deployment differs from the original single format");
        }
        return deployment.stageControl().start(new CoordinatorStageServices(
                Map.of(IcebergWorkerStageOperations.class, () -> operations)));
    }
}
