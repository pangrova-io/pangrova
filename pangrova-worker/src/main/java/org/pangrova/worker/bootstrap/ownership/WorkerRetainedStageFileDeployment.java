package org.pangrova.worker.bootstrap.ownership;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.stage.RetainedStageFileQualification;
import org.pangrova.worker.copy.WorkerRetainedStageFileReader;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.http.endpoint.RetainedStageFileReadResource;

import java.util.Objects;

/** Installs the independent retained FILE query owner only for a qualified Native Worker distribution. */
@Internal
public record WorkerRetainedStageFileDeployment(RetainedStageFileQualification qualification, Factory factory,
        int maxConcurrent) {
    private static final int MAX_CONCURRENT = 8;

    public WorkerRetainedStageFileDeployment {
        Objects.requireNonNull(qualification);
        Objects.requireNonNull(factory);
        if (maxConcurrent <= 0 || maxConcurrent > MAX_CONCURRENT) {
            throw new IllegalArgumentException("Retained FILE Worker requires bounded concurrency");
        }
    }

    @FunctionalInterface
    public interface Factory {
        Bound open(WorkerExecutionIdentity worker, WorkerRetainedStageFileReader.LocalTasks localTasks);
    }

    public record Bound(WorkerRetainedStageFileReader reader, AutoCloseable resources) {
        public Bound {
            Objects.requireNonNull(reader);
            Objects.requireNonNull(resources);
        }
    }

    /** Checks the running inventory before exposing the independently authenticated listener. */
    public void install(WorkerHttpServer server, WorkerComponentRefs refs) {
        if (!refs.nativeAvailable()) throw new IllegalStateException("Retained FILE needs a qualified Native Worker");
        qualification.requireMatches(qualification.backendSha256(),
                CapabilityInventoryCodec.decode(refs.nativeCapabilityInventory()));
        var tasks = refs.taskManager();
        var bound = factory.open(tasks.workerExecutionIdentity(), tasks::admitRetainedStageFileRead);
        try {
            var slots = new java.util.concurrent.Semaphore(maxConcurrent);
            var inputs = bound.reader().originalFileInput(slots, tasks::requireCurrentRetainedFileCopy);
            tasks.getSharedNativeExecutor().flatMap(org.pangrova.worker.execution.NativeTaskExecutor::ownerOf)
                    .orElseThrow(() -> new IllegalStateException("No original retained FILE execution owner"))
                    .installRetainedFiles(inputs);
            server.installRetainedStageFileRead(new RetainedStageFileReadResource(bound.reader(), slots),
                    bound.resources());
        } catch (RuntimeException | Error failure) {
            org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, bound.resources());
            throw failure;
        }
    }
}
