package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.capability.CapabilityIdentities;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.server.bootstrap.GeneratedAnnModelMeasurement;
import org.pangrova.server.bootstrap.VerifiedRoleDeployment;

import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SecureDirectoryStream;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/** Reads a short-lived independent observation on each admission, not an application model hint. */
record CoordinatorGeneratedAnnModelDeployment(Path key, Path release, Path epoch, Path coordinator,
        Optional<ScopeDirectory> scopeDirectory) {
    private static final int MAX_EPOCH_FILE_BYTES = 22;

    CoordinatorGeneratedAnnModelDeployment(Path key, Path release, Path epoch, Path coordinator) {
        this(key, release, epoch, coordinator, ScopeDirectory.open(release));
    }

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
            var proof = scopeDirectory.isPresent()
                    ? scopeDirectory.orElseThrow().verify(key, coordinator, requested)
                    : VerifiedRoleDeployment.verifiedGeneratedAnnModel(key, release, coordinator);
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

    /** Operator-owned directory identity is frozen at startup; every read is relative to its open descriptor. */
    private record ScopeDirectory(Path root, Object identity) {
        static Optional<ScopeDirectory> open(Path configured) {
            if (!Files.isDirectory(configured, LinkOption.NOFOLLOW_LINKS)) return Optional.empty();
            try {
                Path canonical = configured.toRealPath();
                if (!canonical.equals(configured.toAbsolutePath().normalize())) {
                    throw new IOException("Generated ANN scope directory has a symbolic-link ancestor");
                }
                var attributes = Files.readAttributes(canonical, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (!attributes.isDirectory() || attributes.fileKey() == null) {
                    throw new IOException("Generated ANN scope directory needs a stable filesystem identity");
                }
                return Optional.of(new ScopeDirectory(canonical, attributes.fileKey()));
            } catch (IOException invalid) {
                throw new IllegalArgumentException("Invalid generated ANN measurement scope directory", invalid);
            }
        }

        org.pangrova.server.bootstrap.TrustedReleaseEvidence.VerifiedRole verify(Path key, Path coordinator,
                GeneratedAnnModelMeasurement.Scope requested) throws IOException, GeneralSecurityException {
            try (var opened = Files.newDirectoryStream(root)) {
                if (!(opened instanceof SecureDirectoryStream<Path> directory)
                        || !root.equals(root.toRealPath())
                        || !identity.equals(directory.getFileAttributeView(BasicFileAttributeView.class)
                                .readAttributes().fileKey())) {
                    throw new IOException("Generated ANN scope directory identity changed or is unsupported");
                }
                Path selected = Path.of(requested.evidenceFileName());
                var attributes = directory.getFileAttributeView(selected, BasicFileAttributeView.class,
                        LinkOption.NOFOLLOW_LINKS).readAttributes();
                if (!attributes.isRegularFile() || attributes.fileKey() == null) {
                    throw new IOException("Missing exact generated ANN scope manifest");
                }
                try (var channel = directory.newByteChannel(selected, Set.of(StandardOpenOption.READ,
                        LinkOption.NOFOLLOW_LINKS)); var input = Channels.newInputStream(channel)) {
                    var verified = VerifiedRoleDeployment.verifiedGeneratedAnnModel(key, input, coordinator);
                    if (!root.equals(root.toRealPath()) || !identity.equals(Files.readAttributes(root,
                            BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS).fileKey())
                            || !attributes.fileKey().equals(directory.getFileAttributeView(selected,
                            BasicFileAttributeView.class, LinkOption.NOFOLLOW_LINKS).readAttributes().fileKey())) {
                        throw new IOException("Generated ANN scope manifest changed during verification");
                    }
                    return verified;
                }
            }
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
