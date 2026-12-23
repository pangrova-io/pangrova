package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.server.bootstrap.GeneratedAnnModelMeasurement;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/** Reads a short-lived independent observation on each admission, not an application model hint. */
record CoordinatorGeneratedAnnModelDeployment(Path key, Path release, Path epoch, Path coordinator) {
    private static final int MAX_EPOCH_FILE_BYTES = 22;

    static Optional<CoordinatorGeneratedAnnModelDeployment> load(String[] args, Path coordinator) {
        var key = VerifiedRoleDeployment.argument(args, "--generated-ann-measurement-trust-key");
        var release = VerifiedRoleDeployment.argument(args, "--generated-ann-measurement-release");
        var epoch = VerifiedRoleDeployment.argument(args, "--generated-ann-measurement-current-epoch");
        if (key.isEmpty() && release.isEmpty() && epoch.isEmpty()) return Optional.empty();
        if (key.isEmpty() || release.isEmpty() || epoch.isEmpty()) {
            throw new IllegalArgumentException("Generated ANN requires independent measurement, key and current epoch");
        }
        return Optional.of(new CoordinatorGeneratedAnnModelDeployment(
                key.orElseThrow(), release.orElseThrow(), epoch.orElseThrow(), coordinator));
    }

    GeneratedAnnModelMeasurement.Report require(GeneratedAnnModelMeasurement.Scope requested,
            CapabilityRef annBuild, List<WorkerInfo> live) {
        try {
            long current = currentEpoch();
            var proof = VerifiedRoleDeployment.verifiedGeneratedAnnModel(key, release, coordinator);
            String inventory = proof.observedArtifacts().inventorySha256();
            var eligible = live.stream().filter(worker -> worker.copyTaskTlsPort() > 0
                    && Sha256Digests.matchesSha256(worker.capabilityInventory().toByteArray(), inventory)
                    && worker.capabilityInventory().getImmutableArtifactCacheCapacityBytes() > 0
                    && has(worker, annBuild)
                    && has(worker, BuiltInCapabilityCatalog.generatedValuesBackgroundOverlayPlanRef())).findFirst()
                    .orElseThrow(() -> new IllegalStateException("No live published generated ANN Native inventory"));
            var verified = GeneratedAnnModelMeasurement.require(proof, requested, current,
                    Sha256Digests.sha256Hex(eligible.capabilityInventory().toByteArray()), Instant.now());
            if (currentEpoch() != current) {
                throw new IllegalStateException("Generated ANN measurement epoch changed during verification");
            }
            return verified;
        } catch (IOException | GeneralSecurityException | IllegalArgumentException invalid) {
            throw new IllegalStateException("No current independently measured generated ANN model", invalid);
        }
    }

    private static boolean has(WorkerInfo worker, CapabilityRef expected) {
        return worker.capabilityInventory().getCapabilitiesList().stream()
                .anyMatch(descriptor -> CapabilityIdentities.matches(descriptor.getRef(), expected));
    }

    private long currentEpoch() throws IOException {
        try (var input = Files.newInputStream(epoch, LinkOption.NOFOLLOW_LINKS)) {
            String text = new String(input.readNBytes(MAX_EPOCH_FILE_BYTES), StandardCharsets.US_ASCII);
            if (!text.matches("[1-9][0-9]{0,18}\\n?")) {
                throw new IllegalArgumentException("Generated ANN needs an authoritative current epoch");
            }
            return Long.parseLong(text.strip());
        }
    }
}
