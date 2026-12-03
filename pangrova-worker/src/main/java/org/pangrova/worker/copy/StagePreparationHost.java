package org.pangrova.worker.copy;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.StorageType;
import org.pangrova.config.file.FileStorageConfig;
import org.pangrova.filesystem.api.blob.BlobStorageFactory;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.function.Function;

/** Private exact FILE host composition; no native relational COPY capability is implied. */
@Internal
public final class StagePreparationHost {
    private static final Duration MAX_STAGE_WALL_TIME = Duration.ofMinutes(10);

    private StagePreparationHost() {}

    /** Opens the configured exact-only preparation owner using the actual installed filesystem providers. */
    public static CopyStageLeases openExact(FileStorageConfig file, CopySourceReadClient coordinator) {
        var loader = StagePreparationHost.class.getClassLoader();
        Function<StorageType, ObjectStoreAccessorProvider> providers = type -> ObjectStoreProviders.open(type, loader);
        return openExact(file, coordinator, ServiceLoader.load(BlobStorageFactory.class, loader),
                new SourceObjectAccess(providers), providers);
    }

    /**
     * Assembles the same host with explicit installed provider dependencies. Transport and source endpoint policy
     * remain owned by the caller; the actual provider owners are opened and drained per admitted task.
     */
    public static CopyStageLeases openExact(FileStorageConfig file, CopySourceReadClient coordinator,
            Iterable<BlobStorageFactory> factories, SourceObjectAccess sources,
            Function<StorageType, ObjectStoreAccessorProvider> providers) {
        Objects.requireNonNull(providers);
        var destination = BlobStorageFactory.requireExactManagedLocation(file.providerProperties(), factories);
        var stagingRoot = file.stagingRoot().orElseThrow(() ->
                new IllegalArgumentException("Exact FILE preparation requires a staging root"));
        var command = new StageExactImportSourceCommand(coordinator, sources, destination,
                () -> providers.apply(destination.profile().type()), Path.of(stagingRoot).resolve("stage-import"),
                file.stageImportMaxBytes(), MAX_STAGE_WALL_TIME, file.stageImportMimeTypes());
        return new CopyStageLeases(command, null);
    }
}
