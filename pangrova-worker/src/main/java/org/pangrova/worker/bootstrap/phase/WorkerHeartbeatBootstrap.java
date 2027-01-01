package org.pangrova.worker.bootstrap.phase;

import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;

import java.util.List;
import java.util.concurrent.ScheduledExecutorService;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.bootstrap.lifecycle.WorkerShutdownSequence;
import org.pangrova.protocol.rest.worker.HeartbeatRequest;
import org.pangrova.protocol.rest.worker.TenantUsageSnapshot;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Owns Worker registration, hard renewal and advisory telemetry through MetaServer. */
public final class WorkerHeartbeatBootstrap {

    private static final Logger LOG = LoggerFactory.getLogger(WorkerHeartbeatBootstrap.class);

    private WorkerHeartbeatBootstrap() {}

    /** Renew hard membership independently of advisory resource samples. */
    public static void startHeartbeat(WorkerBootstrapConfig config, WorkerComponentRefs refs) {
        var meta = refs.requireMetaMembership();
        meta.startRenewal(() -> {
            if (refs.taskManager() != null) {
                refs.taskManager().fenceAdmission();
            }
        });
        ScheduledExecutorService telemetryExecutor =
                ManagedExecutorFactory.newSingleThreadScheduledExecutor("worker-soft-telemetry");
        try {
            var sender = new WorkerSoftTelemetrySender(config, refs, meta, telemetryExecutor);
            sender.start();
            refs.setSoftTelemetryExecutor(telemetryExecutor);
            refs.setSoftTelemetrySender(sender);
        } catch (RuntimeException | Error failure) {
            telemetryExecutor.shutdownNow();
            throw failure;
        }
        LOG.info("event=phase_started phase=heartbeat authority=MetaServer softTelemetry=true workerId={}",
                config.workerId());
    }

    /** Meta resolves the exact retired predecessor when required by the local incarnation ledger. */
    public static void register(WorkerBootstrapConfig config, WorkerComponentRefs refs) {
        refs.requireMetaMembership().register(registrationRequest(config, refs), java.util.Optional.empty());
        LOG.info("event=registration_sent authority=MetaServer workerId={}", config.workerId());
    }

    static org.pangrova.protocol.rest.worker.WorkerRegistrationRequest registrationRequest(
            WorkerBootstrapConfig config, WorkerComponentRefs refs) {
        String httpHost = WorkerHttpBootstrap.resolveAdvertisedHost(config);
        int httpPort = refs.httpServer() != null ? refs.httpServer().getPort() : 0;
        int resultPort = Math.max(0, refs.resultServerPort());
        return new org.pangrova.protocol.rest.worker.WorkerRegistrationRequest(
                config.workerId(), httpHost,
                httpPort, resultPort, resultPort,
                CanonicalProtocolIdentity.PROTOCOL_MAJOR,
                null, null, config.shuffleMode().name(),
                refs.nativeCapabilityInventory(),
                refs.httpServer() != null ? refs.httpServer().getCopyTaskTlsPort() : 0,
                refs.taskManager().workerExecutionIdentity(),
                config.shuffleMode() == org.pangrova.config.enums.ShuffleMode.REMOTE
                        ? config.resourceConfig().shuffleProvider().id() : null,
                refs.taskManager().cdcIngestSupported(),
                refs.httpServer() == null ? null : refs.httpServer().stagePreparationCapability().orElse(null));
    }

    /** Stops new Meta work before the physical task drain while keeping the hard lease alive. */
    public static void beginDrain(WorkerComponentRefs refs,
            org.pangrova.worker.bootstrap.lifecycle.WorkerCleanupSteps retirement) {
        var meta = refs.metaMembership();
        if (meta != null) {
            if (refs.taskManager() != null) {
                refs.taskManager().fenceAdmission();
            }
            retirement.attempt(() -> {
                meta.beginDrain();
                LOG.info("event=meta_membership_drain_begun");
            });
        }
    }

    /** A failed startup may not have installed membership yet. */
    public static void deregister(WorkerComponentRefs refs, String workerId) {
        var meta = refs.metaMembership();
        if (meta != null) {
            meta.unregisterAfterDrain();
            LOG.info("event=meta_membership_unregistered workerId={}", workerId);
        }
    }

    /** Stop advisory telemetry after the local task drain. */
    public static void stopHeartbeat(WorkerComponentRefs refs) {
        WorkerShutdownSequence.stopSoftTelemetry(refs.softTelemetrySender(), refs.softTelemetryExecutor());
        refs.setSoftTelemetrySender(null);
        refs.setSoftTelemetryExecutor(null);
    }

    static HeartbeatRequest collectHeartbeatRequest(WorkerBootstrapConfig config,
                                                     WorkerComponentRefs refs) {
        return collectHeartbeatRequest(config, refs,
                org.pangrova.worker.heartbeat.CpuUsageReader::getProcessCpuLoad);
    }

    static HeartbeatRequest collectHeartbeatRequest(WorkerBootstrapConfig config,
                                                     WorkerComponentRefs refs,
                                                     java.util.function.DoubleSupplier cpuUsage) {
        int inFlightTasks = refs.taskManager().getInFlightTaskCount();
        long availableMemory = refs.resourceManager() != null
                ? refs.resourceManager().getMemoryArbitrator().getAvailableMemory() : 0;
        if (refs.nodeMemoryPool() != null) {
            // Native allocations and serialized buffers are charged to both
            // ledgers. Advertise the tighter budget, especially when the
            // configured node cap is below the global arbitrator budget.
            availableMemory = Math.min(availableMemory, refs.nodeMemoryPool().getFreeBytes());
        }
        String pressure = refs.resourceManager() != null
                ? refs.resourceManager().getOverallPressure().name() : "NONE";
        double cpuUtilization = cpuUsage.getAsDouble();
        if (!Double.isFinite(cpuUtilization) || cpuUtilization < 0.0 || cpuUtilization > 1.0) {
            throw new IllegalArgumentException("cpuUtilization must be a finite ratio in [0, 1]");
        }

        List<String> cachedFilePaths = refs.recentFileAccessTracker() == null
                ? List.of() : refs.recentFileAccessTracker().heartbeatSample();
        List<TenantUsageSnapshot> usage = refs.tenantResourceTracker() == null
                ? List.of() : List.copyOf(refs.tenantResourceTracker().snapshotUsage().values());
        return new HeartbeatRequest(config.workerId(), pressure, cpuUtilization, inFlightTasks, availableMemory,
                cachedFilePaths, usage, refs.taskManager().workerExecutionIdentity());
    }
}
