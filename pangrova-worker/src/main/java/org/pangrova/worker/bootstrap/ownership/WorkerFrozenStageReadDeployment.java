package org.pangrova.worker.bootstrap.ownership;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.file.api.FileCapabilityKeys;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.FrozenStageReadQualification;
import org.pangrova.security.api.secret.SecretReference;
import org.pangrova.security.api.secret.SecretResolver;
import org.pangrova.worker.transport.CompactionStageChannel;
import org.pangrova.worker.copy.WorkerFrozenStageReadOwner;
import org.pangrova.worker.copy.WorkerFrozenStageReadSource;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.http.endpoint.FrozenStageReadResource;

import java.security.cert.X509Certificate;
import java.time.Clock;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.UUID;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Distinct frozen FILE read deployment; the normal or exact-preparation Worker never installs it implicitly. */
@Internal
public record WorkerFrozenStageReadDeployment(FrozenStageReadQualification qualification, Factory factory,
        int maxConcurrent) {
    private static final int MAX_CONCURRENT_READS = 8;
    private static final int READ_WINDOW_BYTES = 1024 * 1024;

    public WorkerFrozenStageReadDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(factory);
        if (maxConcurrent <= 0 || maxConcurrent > MAX_CONCURRENT_READS) {
            throw new IllegalArgumentException("Frozen FILE read requires bounded Worker concurrency");
        }
    }

    /** Worker-owned configuration; carries only external key references. */
    public record KeyReferences(UUID activeGeneration, Map<UUID, SecretReference> generations) {
        public KeyReferences {
            Objects.requireNonNull(activeGeneration);
            generations = Map.copyOf(generations);
        }

        private FileCapabilityKeys fileKeys() {
            return new FileCapabilityKeys(activeGeneration, generations);
        }

        @Override
        public String toString() {
            return "KeyReferences[generationCount=" + generations.size() + ", references=REDACTED]";
        }
    }

    /** Discovers the Worker-owned resolver for explicitly qualified process startup. */
    public static Factory configuredFactory(FileStorageConfig file, KeyReferences keyReferences,
            Supplier<CompactionStageChannel> control, Predicate<X509Certificate> trustedCoordinator) {
        var loader = WorkerFrozenStageReadDeployment.class.getClassLoader();
        return configuredFactory(file, keyReferences.fileKeys(),
                org.pangrova.security.secret.resolution.SecretResolverRegistry.discover(loader),
                control, trustedCoordinator);
    }

    /** Real provider and authenticated transport composition stays inside Worker ownership. */
    public static Factory configuredFactory(FileStorageConfig file, FileCapabilityKeys keyReferences,
            SecretResolver secrets, Supplier<CompactionStageChannel> control,
            Predicate<X509Certificate> trustedCoordinator) {
        Objects.requireNonNull(control);
        Objects.requireNonNull(trustedCoordinator);
        var loader = WorkerFrozenStageReadDeployment.class.getClassLoader();
        var target = BlobStorageFactory.requireExactManagedLocation(file.providerProperties(),
                ServiceLoader.load(BlobStorageFactory.class, loader));
        return (worker, accepted) -> {
            if (!Sha256Digests.equalSha256(target.revisionScopeSha256(), accepted)) {
                throw new IllegalArgumentException("Frozen FILE Worker storage differs from signed release evidence");
            }
            var keys = keyReferences.open(secrets);
            try {
                var stageControl = Objects.requireNonNull(control.get());
                try {
                    var source = new WorkerFrozenStageReadSource(stageControl, trustedCoordinator);
                    var owner = new WorkerFrozenStageReadOwner(worker, Clock.systemUTC(), target, keys,
                            () -> ObjectStoreProviders.open(target.profile().type(), loader),
                            source, READ_WINDOW_BYTES);
                    return new Bound(owner, () -> ResourceCloser.closeAll(null, stageControl::close, keys::close));
                } catch (RuntimeException | Error failure) {
                    ResourceCloser.closeAll(failure, stageControl::close);
                    throw failure;
                }
            } catch (RuntimeException | Error failure) {
                ResourceCloser.closeAll(failure, keys::close);
                throw failure;
            }
        };
    }

    @FunctionalInterface
    public interface Factory {
        /** Opens only the accepted local storage and the independently scoped private Coordinator resolver. */
        Bound open(WorkerExecutionIdentity worker, String acceptedBackend);
    }

    /** Dedicated Worker resources transfer to the HTTP listener, which joins requests before closing them. */
    public record Bound(WorkerFrozenStageReadOwner owner, AutoCloseable resources) {
        public Bound {
            Objects.requireNonNull(owner);
            Objects.requireNonNull(resources);
        }
    }

    /** Rejects before opening resources if the actual Worker inventory is not the independently accepted one. */
    public void install(WorkerHttpServer http, WorkerComponentRefs refs) {
        if (!refs.nativeAvailable()) {
            throw new IllegalStateException("Frozen FILE read requires the accepted Native Worker distribution");
        }
        var inventory = CapabilityInventoryCodec.decode(refs.nativeCapabilityInventory());
        qualification.requireMatches(qualification.backendSha256(), inventory);
        var worker = refs.taskManager().workerExecutionIdentity();
        var bound = Objects.requireNonNull(factory.open(worker, qualification.backendSha256()));
        try {
            bound.owner().requireInstallation(worker, qualification.backendSha256());
            http.installFrozenStageRead(new FrozenStageReadResource(bound.owner(), maxConcurrent), bound.resources());
        } catch (RuntimeException | Error failure) {
            try {
                bound.resources().close();
            } catch (Exception | Error cleanup) {
                if (cleanup != failure) failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }
}
