package org.pangrova.worker.bootstrap.lifecycle;

import org.pangrova.worker.bootstrap.registration.WorkerRegistrationClient;

import org.pangrova.observability.metrics.MetricsScope;
import org.pangrova.observability.sdk.config.TelemetryInitializer;
import org.pangrova.observability.sdk.metrics.runtime.NativeMetricsPublisher;
import org.pangrova.worker.resource.ResourceManager;
import org.pangrova.worker.resource.memory.MemoryArbitrator;
import org.pangrova.worker.resource.thread.ThreadBudgetTracker;
import org.pangrova.worker.PangrovaWorker;
import org.pangrova.worker.heartbeat.HeartbeatSender;
import org.pangrova.worker.http.WorkerHttpServer;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.task.TaskManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Drains Worker execution and releases shared owners in dependency order.
 */
public final class WorkerShutdownSequence {

    private static final Logger LOG = LoggerFactory.getLogger(WorkerShutdownSequence.class);

    private WorkerShutdownSequence() {}

    /** Sends worker deregistration to the coordinator. */
    public static void deregister(WorkerRegistrationClient client, String workerId) {
        if (client != null) {
            client.deregister(workerId);
            LOG.info("event=deregister_sent workerId={}", workerId);
        }
    }

    /** Stops the bounded Meta soft telemetry sender and its scheduler. */
    public static void stopSoftTelemetry(AutoCloseable sender, ScheduledExecutorService executor) {
        if (sender != null) {
            try {
                sender.close();
            } catch (Exception closeFailure) {
                throw new IllegalStateException("Failed to stop Worker soft telemetry sender", closeFailure);
            }
        }
        stopExecutor(executor, false);
    }

    /** Stops the heartbeat sender and its scheduler. */
    public static void stopHeartbeat(HeartbeatSender sender, ScheduledExecutorService executor) {
        // An interrupted HTTP send can leave the Coordinator writing an ACK
        // to a closed socket. Keep the HTTP client live until the callback exits.
        if (sender != null) sender.stopScheduling();
        stopExecutor(executor, false);
        if (sender != null) sender.stop();
    }

    /** Drains running tasks before shutdown. */
    public static void drainTasks(PangrovaWorker worker, TaskManager taskManager) {
        if (worker != null) {
            worker.stop();
        } else if (taskManager != null) {
            taskManager.drainAndWait();
        }
    }

    /** Stops the worker HTTP server. */
    public static void stopHttp(WorkerHttpServer httpServer) {
        if (httpServer == null) return;
        try {
            httpServer.stop();
        } catch (Exception e) {
            throw new IllegalStateException("Failed to stop Worker HTTP server", e);
        }
    }

    /** Releases shared resources held by the shutdown context. */
    public static void releaseResources(WorkerResourceShutdown resources, Runnable nativeReleased) {
        var dependents = new WorkerCleanupSteps();
        dependents.attempt(() -> closeShuffleBufferManager(resources.shuffleBufferManager()));
        dependents.attempt(
                () ->
                        stopMetrics(
                                resources.metricsExecutor(),
                                resources.nativeMetricsPublisher()));
        dependents.requireSuccess();
        shutdownNative(resources.nativeAvailable(), nativeReleased);
        var resourceCleanup = new WorkerCleanupSteps();
        resourceCleanup.attempt(
                () -> {
                    if (resources.shuffleServiceMemoryLease() != null) {
                        resources.shuffleServiceMemoryLease().close();
                    }
                });
        resourceCleanup.attempt(() -> closeObservability(resources.metricsScope(), resources.otelInitializer()));
        resourceCleanup.requireSuccess();
        closeResourceManager(resources.resourceManager());
        LOG.info("event=resources_released");
    }

    private static void closeShuffleBufferManager(
            org.pangrova.worker.buffer.ShuffleBufferManager manager) {
        if (manager != null) {
            manager.close();
            LOG.info("event=shuffle_buffer_manager_shutdown");
        }
    }

    /** Closes the resource manager and its thread pools. */
    public static void closeResourceManager(ResourceManager resourceManager) {
        if (resourceManager == null) return;
        ThreadBudgetTracker threadPool = resourceManager.getThreadPoolManager();
        if (threadPool != null) {
            threadPool.shutdown();
        }
        MemoryArbitrator arbitrator = resourceManager.getMemoryArbitrator();
        if (arbitrator != null) {
            arbitrator.clearAllocations();
        }
        LOG.info("event=resource_manager_closed");
    }

    private static void stopMetrics(
            ScheduledExecutorService executor, NativeMetricsPublisher publisher) {
        stopExecutor(executor, true);
        if (publisher != null) {
            publisher.stop();
        }
    }

    private static void stopExecutor(ScheduledExecutorService executor, boolean interrupt) {
        if (executor == null) return;
        if (Thread.currentThread().isInterrupted()) {
            throw new IllegalStateException("Worker scheduler drain interrupted");
        }
        if (interrupt) {
            executor.shutdownNow();
        } else {
            executor.shutdown();
        }
        try {
            if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Worker scheduler has not exited");
            }
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Worker scheduler drain interrupted", failure);
        }
    }

    private static void shutdownNative(boolean nativeAvailable, Runnable nativeReleased) {
        if (!nativeAvailable) {
            nativeReleased.run();
            return;
        }
        try {
            NativeRuntime.shutdownNativeRuntime();
            nativeReleased.run();
            LOG.info("event=native_runtime_shutdown");
        } catch (RuntimeException | Error e) {
            LOG.error(
                    "event=native_runtime_shutdown_error lease_retained=true error={}",
                    e.getMessage(),
                    e);
            throw e;
        }
    }

    private static void closeObservability(MetricsScope metrics, TelemetryInitializer initializer) {
        if (metrics != null) metrics.close();
        if (initializer != null) {
            initializer.close();
        }
    }
}
