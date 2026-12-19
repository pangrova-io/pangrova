package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.coordinator.file.importing.FrozenStageReadIssuer;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.persistence.file.api.importing.StageImportJobStore;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.ExactStagePreparationQualification;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;

import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/** The deployment owner supplies references and independent preparation evidence, never a public FILE grant. */
@Internal
public record TrustedExactStageRelease(TrustedReleaseEvidence.VerifiedRole verified, FileStorageConfig file,
        FileCapabilityKeys keys, Optional<FrozenRead> frozenRead, Optional<FrozenNativeChild> frozenNativeChild,
        Optional<TrustedReleaseEvidence.VerifiedRole> displacedRetirement) {
    public TrustedExactStageRelease(TrustedReleaseEvidence.VerifiedRole verified, FileStorageConfig file,
            FileCapabilityKeys keys) {
        this(verified, file, keys, Optional.empty(), Optional.empty(), Optional.empty());
    }

    public TrustedExactStageRelease(TrustedReleaseEvidence.VerifiedRole verified, FileStorageConfig file,
            FileCapabilityKeys keys, Optional<FrozenRead> frozenRead) {
        this(verified, file, keys, frozenRead, Optional.empty(), Optional.empty());
    }

    public TrustedExactStageRelease(TrustedReleaseEvidence.VerifiedRole verified, FileStorageConfig file,
            FileCapabilityKeys keys, Optional<FrozenRead> frozenRead, Optional<FrozenNativeChild> frozenNativeChild) {
        this(verified, file, keys, frozenRead, frozenNativeChild, Optional.empty());
    }

    public TrustedExactStageRelease {
        Objects.requireNonNull(verified).exactStageBackendSha256();
        Objects.requireNonNull(file);
        Objects.requireNonNull(keys);
        Objects.requireNonNull(frozenRead).ifPresent(
                installed -> requireSameFrozenRead(verified, installed.verified()));
        Objects.requireNonNull(displacedRetirement).ifPresent(retirement -> {
            if (!verified.acceptance().release().equals(retirement.acceptance().release())
                    || !verified.observedArtifacts().equals(retirement.observedArtifacts())
                    || !Sha256Digests.equalSha256(verified.exactStageBackendSha256(),
                            retirement.displacedStageRetirementBackendSha256())
                    || Sha256Digests.equalSha256(verified.acceptance().acceptanceSha256(),
                            retirement.acceptance().acceptanceSha256())) {
                throw new IllegalArgumentException(
                        "Displaced FILE retirement requires independent exact scope evidence");
            }
        });
        Objects.requireNonNull(frozenNativeChild).ifPresent(child -> {
            var reader = frozenRead.orElseThrow(() -> new IllegalArgumentException(
                    "Native FILE child requires an installed original frozen read"));
            TrustedFrozenStageNativeChildRelease.requireIndependent(verified, reader.verified(), child.verified());
        });
    }

    /** The operator independently enrolls the physical Native write owner; there is no default enrollment. */
    public record FrozenNativeChild(TrustedReleaseEvidence.VerifiedRole verified, String workerId,
                                    WorkerExecutionIdentity execution) {
        public FrozenNativeChild {
            Objects.requireNonNull(verified).frozenNativeChildScopeSha256();
            if (workerId == null || workerId.isBlank()) throw new IllegalArgumentException("Missing FILE write Worker");
            Objects.requireNonNull(execution);
        }
    }

    /** Separate, independently evidenced read role, with explicit physical Worker and a bounded runtime. */
    public record FrozenRead(TrustedReleaseEvidence.VerifiedRole verified, FrozenStageReadIssuer.AcceptedWorker worker,
            int maxConcurrent, long maxReadBytes) {
        private static final int MAX_CONCURRENT_READS = 8;

        public FrozenRead {
            Objects.requireNonNull(verified).frozenStageReadBackendSha256();
            Objects.requireNonNull(worker);
            if (maxConcurrent <= 0 || maxConcurrent > MAX_CONCURRENT_READS || maxReadBytes <= 0) {
                throw new IllegalArgumentException("Frozen FILE deployment requires explicit bounded resources");
            }
        }
    }

    /** Canonical deployment cohort from the authorized exact destination, not from request text or row data. */
    public static String nativeChildTargetScope(String sourceScope, StageImportJobStore.Destination destination) {
        Sha256Digests.requireSha256(sourceScope, "frozen FILE input storage scope");
        var target = destination.target();
        var digest = Sha256Digests.sha256();
        for (var field : List.of("pangrova.stage-frozen.native-child-target.v1", sourceScope, destination.tableId(),
                target.catalog(), target.schema(), target.table(), target.fileColumn(), destination.physicalTableId(),
                destination.catalogIncarnation(), Long.toString(destination.catalogRevision()))) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    void requireSameCoordinator(Stream<TrustedReleaseEvidence.VerifiedRole> others) {
        others.forEach(other -> {
            if (!verified.acceptance().release().equals(other.acceptance().release())
                    || !Sha256Digests.equalSha256(verified.observedArtifacts().coordinatorSha256(),
                            other.observedArtifacts().coordinatorSha256())) {
                throw new IllegalArgumentException("Exact FILE preparation requires the same Coordinator release");
            }
        });
    }

    /** Requires a separate successful read report for the exact same release, artifacts, inventory and root. */
    String requireSameFrozenRead(TrustedReleaseEvidence.VerifiedRole read) {
        return requireSameFrozenRead(verified, read);
    }

    private static String requireSameFrozenRead(TrustedReleaseEvidence.VerifiedRole verified,
            TrustedReleaseEvidence.VerifiedRole read) {
        String backend = read.frozenStageReadBackendSha256();
        if (!verified.acceptance().release().equals(read.acceptance().release())
                || !verified.observedArtifacts().equals(read.observedArtifacts())
                || !Sha256Digests.equalSha256(verified.exactStageBackendSha256(), backend)
                || Sha256Digests.equalSha256(verified.acceptance().acceptanceSha256(),
                        read.acceptance().acceptanceSha256())) {
            throw new IllegalArgumentException("Frozen FILE read requires independent original deployment evidence");
        }
        return backend;
    }

    void requireDeployment(CoordinatorBootstrapConfig config) {
        if (!config.role().isQuery() || !config.metadataEnabled() || !config.securityEnabled()
                || !config.tenantEnabled() || config.shuffleTlsConfig() == null
                || config.securityConfig() == null || !config.securityConfig().authenticatesClients()
                || config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
            throw new IllegalStateException("Exact FILE preparation requires an authenticated durable query owner");
        }
    }

    ExactStagePreparationQualification qualification() {
        return new ExactStagePreparationQualification(verified.exactStageBackendSha256(),
                verified.acceptance().acceptanceSha256(), verified.observedArtifacts().inventorySha256());
    }
}
