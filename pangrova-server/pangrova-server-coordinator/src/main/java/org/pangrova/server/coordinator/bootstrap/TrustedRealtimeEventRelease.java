package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.coordinator.metadata.WorkerRealtimeEventInitializer;
import org.pangrova.coordinator.metadata.WorkerRealtimeEventPublisher;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.server.bootstrap.TrustedReleaseEvidence;
import org.pangrova.server.bootstrap.enums.TrustedReleaseRole;

import java.util.EnumMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/** Separate authenticated release statements for the existing private initializer and publisher owners. */
@Internal
public record TrustedRealtimeEventRelease(Optional<TrustedReleaseEvidence.VerifiedRole> initializeS3,
        Optional<TrustedReleaseEvidence.VerifiedRole> initializeOss,
        Optional<TrustedReleaseEvidence.VerifiedRole> publishS3,
        Optional<Supplier<ObjectStoreAccessorProvider>> conditionalCreator) {

    public TrustedRealtimeEventRelease(Optional<TrustedReleaseEvidence.VerifiedRole> initializeS3,
            Optional<TrustedReleaseEvidence.VerifiedRole> initializeOss,
            Optional<TrustedReleaseEvidence.VerifiedRole> publishS3) {
        this(initializeS3, initializeOss, publishS3, Optional.empty());
    }

    public TrustedRealtimeEventRelease {
        Objects.requireNonNull(initializeS3);
        Objects.requireNonNull(initializeOss);
        Objects.requireNonNull(publishS3);
        if (conditionalCreator.isPresent() && initializeS3.isEmpty()) {
            throw new IllegalArgumentException("Conditional creation requires the S3 initializer release");
        }
    }

    /** Ordinary startup supplies no evidence or role. */
    public static TrustedRealtimeEventRelease unavailable() {
        return new TrustedRealtimeEventRelease(Optional.empty(), Optional.empty(), Optional.empty());
    }

    /** Validate the separate provider evidence before acquiring any actual startup resources. */
    Roles resolve(Optional<TrustedReleaseEvidence.VerifiedRole> synchronous,
            TrustedDatasetRelease datasets, Optional<TrustedReleaseEvidence.VerifiedRole> retainedHistory) {
        Objects.requireNonNull(synchronous);
        var proofs = List.of(initializeS3, initializeOss, publishS3).stream()
                .flatMap(Optional::stream).toList();
        if (proofs.isEmpty()) return Roles.unavailable();
        var first = proofs.get(0);
        for (var role : proofs) {
            requireSameCoordinator(first, role);
        }
        synchronous.ifPresent(role -> requireSameCoordinator(first, role));
        retainedHistory.ifPresent(role -> requireSameCoordinator(first, role));
        for (var slot : List.of(datasets.physicalVector(), datasets.terminalExport(),
                datasets.computeExport(), datasets.publicMaterialized(), datasets.typedMaterialized())) {
            slot.ifPresent(role -> requireSameCoordinator(first, role));
        }
        initializeS3.ifPresent(role -> requireRole(role, TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION,
                StorageType.S3));
        initializeOss.ifPresent(role -> requireRole(role, TrustedReleaseRole.REALTIME_EVENT_INITIALIZATION,
                StorageType.OSS));
        publishS3.ifPresent(role -> requireRole(role, TrustedReleaseRole.REALTIME_EVENT_PUBLICATION,
                StorageType.S3));

        var initializer = initializeS3.or(() -> initializeOss).map(role -> {
            var providerProofs = new EnumMap<StorageType, String>(StorageType.class);
            String inventory = role.observedArtifacts().inventorySha256();
            initializeS3.ifPresent(proof -> addInitializer(providerProofs, StorageType.S3, inventory, proof));
            initializeOss.ifPresent(proof -> addInitializer(providerProofs, StorageType.OSS, inventory, proof));
            return new WorkerRealtimeEventInitializer.Qualification(
                    role.acceptance().artifacts().coordinatorSha256(), providerProofs, inventory);
        });
        var publisher = publishS3.map(role -> new WorkerRealtimeEventPublisher.Qualification(
                role.acceptance().artifacts().coordinatorSha256(), role.acceptance().acceptanceSha256(),
                role.observedArtifacts().inventorySha256()));
        return new Roles(Optional.of(first.observedArtifacts().coordinatorSha256()), initializer, publisher,
                conditionalCreator);
    }

    private static void requireRole(TrustedReleaseEvidence.VerifiedRole role,
            TrustedReleaseRole expected, StorageType provider) {
        if (role.acceptance().role() != expected
                || !role.acceptance().cohorts().equals(Set.of(provider.name()))) {
            throw new IllegalArgumentException("Expected independent realtime event provider acceptance");
        }
    }

    private static void requireSameCoordinator(TrustedReleaseEvidence.VerifiedRole first,
            TrustedReleaseEvidence.VerifiedRole next) {
        if (!first.acceptance().release().equals(next.acceptance().release())
                || !Sha256Digests.equalSha256(first.observedArtifacts().coordinatorSha256(),
                        next.observedArtifacts().coordinatorSha256())) {
            throw new IllegalArgumentException("Realtime event roles require the same observed Coordinator release");
        }
    }

    private static void addInitializer(EnumMap<StorageType, String> proofs, StorageType provider, String inventory,
            TrustedReleaseEvidence.VerifiedRole proof) {
        if (!Sha256Digests.equalSha256(inventory, proof.observedArtifacts().inventorySha256())) {
            throw new IllegalArgumentException("Original realtime initializer requires one exact Worker inventory");
        }
        proofs.put(provider, proof.acceptance().acceptanceSha256());
    }

    /** Immutable original typed policies, installed by the existing Coordinator metadata owner. */
    record Roles(Optional<String> observedCoordinatorSha256,
            Optional<WorkerRealtimeEventInitializer.Qualification> initializer,
            Optional<WorkerRealtimeEventPublisher.Qualification> publisher,
            Optional<Supplier<ObjectStoreAccessorProvider>> conditionalCreator) {
        Roles {
            Objects.requireNonNull(observedCoordinatorSha256);
            Objects.requireNonNull(initializer);
            Objects.requireNonNull(publisher);
            if (conditionalCreator.isPresent() && initializer.filter(role ->
                    role.providerAcceptanceSha256().containsKey(StorageType.S3)).isEmpty()) {
                throw new IllegalArgumentException("S3 creation requires the original initializer");
            }
            if (observedCoordinatorSha256.isPresent() != (initializer.isPresent() || publisher.isPresent())) {
                throw new IllegalArgumentException("Incomplete original realtime release role identity");
            }
        }

        static Roles unavailable() {
            return new Roles(Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        }

        boolean present() {
            return initializer.isPresent() || publisher.isPresent();
        }

        void install(NativeDatasetControlBootstrap controls) {
            initializer.ifPresent(role -> controls.installRealtimeEventInitialization(
                    observedCoordinatorSha256.orElseThrow(), role, conditionalCreator));
            publisher.ifPresent(role -> controls.installRealtimeEventPublication(
                    observedCoordinatorSha256.orElseThrow(), role));
        }
    }
}
