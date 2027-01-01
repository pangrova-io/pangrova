package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.config.constants.CoordinatorOptions;
import org.pangrova.coordinator.metadata.WorkerRealtimeEventInitializer;
import org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.server.bootstrap.ServerConfigurationLoader;
import org.pangrova.server.bootstrap.VerifiedDatasetDeployment;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;

/** Isolated S3 candidate only. No signed release acceptance or public startup option is created. */
public final class RealtimeEventQualificationMain {
    public static final String DIRECTORY_PROPERTY = "pangrova.test.realtime-events";

    private RealtimeEventQualificationMain() {}

    public record Preflight(String coordinator, String worker, String nativeLibrary, String roles,
            String inventory, String conditionalEndpoint) {}

    public static void main(String[] args) throws Exception {
        var properties = ServerConfigurationLoader.load(args, "coordinator.yml");
        PangrovaCoordinatorMain.coordinatorValidator().validate(properties);
        var config = PangrovaCoordinatorMain.buildBootstrapConfig(properties);
        PangrovaCoordinatorMain.validateProductionInternalAuth(config);
        Path root = Path.of(System.getProperty(DIRECTORY_PROPERTY)).toRealPath();
        byte[] observed = Files.readAllBytes(root.resolve("registered-worker.pb"));
        byte[] report = Files.readAllBytes(root.resolve("preflight.json"));
        var probe = JsonMapperFactory.shared().readValue(report, Preflight.class);
        var coordinator = Sha256Digests.sha256Hex(Files.readAllBytes(
                VerifiedDatasetDeployment.runningArtifact(PangrovaCoordinatorMain.class)));
        String inventory = Sha256Digests.sha256Hex(observed);
        if (!coordinator.equals(probe.coordinator()) || !inventory.equals(probe.inventory())
                || !Sha256Digests.isSha256Hex(probe.worker()) || !Sha256Digests.isSha256Hex(probe.roles())
                || !Sha256Digests.isSha256Hex(probe.nativeLibrary())
                || CapabilityInventory.parseFrom(observed).equals(CapabilityInventory.getDefaultInstance())
                || !config.realtimeEventIoBudget().enabled()) {
            throw new IllegalStateException("Realtime preflight differs from the observed deployment");
        }
        String evidence = Sha256Digests.sha256Hex(report);
        var roles = new TrustedRealtimeEventRelease.Roles(Optional.of(coordinator),
                Optional.of(new WorkerRealtimeEventInitializer.Qualification(
                        coordinator, Map.of(StorageType.S3, evidence), inventory)),
                Optional.of(new WorkerRealtimeEventPublisher.Qualification(coordinator, evidence, inventory)),
                Optional.of(() -> new org.pangrova.filesystem.s3.object.S3ObjectStoreAccessorProvider(
                        software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider.create(),
                        java.util.Set.of(), java.util.Set.of(probe.conditionalEndpoint()))));
        var bootstrap = new CoordinatorBootstrap(config,
                Path.of(properties.getString(CoordinatorOptions.ADMISSION_STATE_DIRECTORY)), null, null, null,
                new CoordinatorQueryReleasePolicies(Optional.empty(), Optional.empty(), Optional.empty(), roles));
        Runtime.getRuntime().addShutdownHook(new Thread(bootstrap::shutdown, "coordinator-shutdown"));
        try {
            bootstrap.start();
            bootstrap.awaitShutdown();
        } finally {
            bootstrap.shutdown();
        }
    }
}
