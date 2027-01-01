package org.pangrova.worker.bootstrap.phase;

import org.pangrova.protocol.catalog.enums.LanceIndexQualificationRole;
import org.pangrova.config.enums.ShuffleMode;
import org.pangrova.shuffle.nativewire.NativeShuffleWorkerFactory;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;
import org.pangrova.worker.bootstrap.ownership.WorkerComponentRefs;
import org.pangrova.worker.bootstrap.ownership.WorkerTaskOwnership;
import org.pangrova.worker.exchange.NativeExchangeTransport;
import org.pangrova.worker.execution.NativeTaskExecutor;
import org.pangrova.worker.execution.TaskExecutor;
import org.pangrova.worker.result.NativeResultTransport;
import org.pangrova.worker.shuffle.NativeShuffleProducerRegistrar;
import org.pangrova.worker.task.QueryCancellationPropagator;
import org.pangrova.worker.task.TaskManager;
import org.pangrova.worker.task.TaskManagerContext;
import org.pangrova.worker.task.TenantExecutionQuotaEnforcer;
import org.pangrova.worker.task.TransportRefs;
import org.pangrova.worker.task.memory.MemoryRefs;
import org.pangrova.worker.task.report.RemoteTaskStatusReporter;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Initializes the TaskManager subsystem: executor, transport SPIs, status reporter, and result
 * expiration.
 *
 * <p>All data-plane transport uses native implementations (data exchange for
 * shuffle/exchange/results). No Java fallback.</p>
 */
public final class WorkerTaskBootstrap {
    private static final int MAX_CLEANUP_INTERVAL_SECONDS = 60;

    private static final Logger LOG = LoggerFactory.getLogger(WorkerTaskBootstrap.class);
    private static final java.security.SecureRandom SHUFFLE_KEY_RANDOM = new java.security.SecureRandom();

    /** Idle keep-alive for surplus orchestration-monitor threads. */
    private static final long MONITOR_KEEP_ALIVE_SECONDS = 60L;

    private WorkerTaskBootstrap() {}

    /**
     * Creates and initializes TaskManager with native transport SPIs. Throws {@link
     * org.pangrova.common.exception.BootstrapFailedException} when native engine is unavailable
     * — worker cannot operate without it.
     */
    public static void startTaskManager(
            WorkerBootstrapConfig config,
            WorkerComponentRefs refs,
            WorkerTelemetryInitializer observability) {
        var ownership = new WorkerTaskOwnership(openShuffle(config));
        refs.installTaskOwnership(ownership);
        TaskExecutor executor = createTaskExecutor(refs.nativeAvailable(), config, ownership);
        NativeTaskExecutor catalogOwner = null;
        if (executor instanceof NativeTaskExecutor nativeExecutor
                && refs.catalogResourceResolver()
                        instanceof
                        org.pangrova.worker.catalog.WorkerCatalogRuntime catalogs) {
            nativeExecutor.setCatalogRuntime(catalogs);
            catalogOwner = nativeExecutor;
        }
        // Keep the concrete native owner before optional execution backends wrap it.
        var ordinaryFileOwner = config.transportSecurityConfig().fileCustodyTlsPort() != 0
                && executor instanceof NativeTaskExecutor nativeExecutor
                && refs.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime
                ? nativeExecutor : null;
        var workerBackends = refs.workerExecutedTaskBackends();
        if (!workerBackends.isEmpty()) {
            var composite = new org.pangrova.worker.execution.CompositeTaskExecutor(executor, workerBackends);
            ownership.retain(composite);
            workerBackends.forEach(refs::removeWorkerExecutedTaskBackend);
            executor = composite;
        }
        injectShuffleHmacKey(refs);
        RemoteTaskStatusReporter reporter = createStatusReporter(config, observability);
        refs.retainStatusReporter(reporter);
        if (refs.catalogResourceResolver() instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime catalogs) {
            catalogs.installOriginalPaimonRead(reporter.paimonOriginalReadAccess());
            catalogs.installOriginalIcebergRead(reporter.icebergOriginalReadAccess());
        }
        if (config.transportSecurityConfig().fileCustodyTlsPort() != 0) {
            if (ordinaryFileOwner == null) throw new IllegalStateException("No Native original-file catalog owner");
            ordinaryFileOwner.setOrdinaryFileTransport(reporter.ordinaryFileTransport());
            ordinaryFileOwner.installMultipartControls(reporter::multipartControl);
            if (workerBackends.stream().anyMatch(backend -> backend.supports(
                    org.pangrova.protocol.v2.TaskKind.TASK_KIND_CDC_INGEST))
                    && refs.catalogResourceResolver()
                        instanceof org.pangrova.worker.catalog.WorkerCatalogRuntime catalogs) {
                var stores = org.pangrova.worker.file.ObjectStoreAccessorFactory.discover();
                try {
                    catalogs.installRealtimeEventStage(
                            reporter::exchangeEvent, stores, refs.nodeMemoryPool(), refs.memoryArbitrator());
                } catch (RuntimeException | Error failure) {
                    org.pangrova.common.lifecycle.ResourceCloser.closeAll(failure, stores::close);
                    throw failure;
                }
            }
        }
        MemoryRefs memoryDeps =
                new MemoryRefs(
                        refs.resourceManager(),
                        refs.nodeMemoryPool(),
                        observability.tracingProvider());
        TransportRefs transportDeps = createTransportRefs(executor, config, ownership);
        refs.setResultServerPort(extractResultServerPort(transportDeps));
        refs.setExchangeTransport(transportDeps.exchangeTransport());
        TaskManagerContext deps =
                new TaskManagerContext(
                        reporter,
                        executor,
                        memoryDeps,
                        transportDeps,
                        retainedOrchestrationExecutor(config, ownership));
        TaskManager tm = new TaskManager(deps, config.workerId(), refs.admissionIncarnation(),
                new org.pangrova.worker.task.TaskLifecycleMetrics(refs.workerMetrics()));
        if (catalogOwner != null) catalogOwner.installManagedReadOwner(tm.currentAdmissionOwner());
        if (catalogOwner != null) catalogOwner.installOrdinaryLanceRead(tm::requireOriginalOrdinaryLance);
        if (catalogOwner != null) catalogOwner.installLanceQualityRead(tm::requireOriginalLanceQuality);
        if (catalogOwner != null) catalogOwner.installProtectedLanceRead(tm::requireOriginalProtectedLance);
        var materializationEmptyVerifier=refs.materializationEmptyVerifier();
        if(materializationEmptyVerifier.isPresent()){
            if(catalogOwner==null)throw new IllegalStateException("Original empty verifier has no actual Native catalog owner");
            tm.installMaterializationEmptyVerifier(materializationEmptyVerifier.orElseThrow());
            catalogOwner.installMaterializationEmptyAdmission(tm::requireOriginalMaterializationEmpty);
        }
        var materializationReader = refs.materializationReadRole();
        if (materializationReader.isPresent()) {
            if (catalogOwner == null) {
                throw new IllegalStateException("Original materialization reader has no actual Native catalog owner");
            }
            tm.installMaterializationReadVerifier(materializationReader.orElseThrow().verifier());
            catalogOwner.installMaterializationReadAdmission(tm::requireOriginalMaterializationRead);
        }
        if (refs.realtimeHistoryQualification().isPresent()) {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No registered Native retained event read owner");
            }
            var historyOwner = reporter.realtimeHistoryReadOwner().orElseThrow(() ->
                    new IllegalStateException("No enrolled original Dataset read owner"));
            ordinaryFileOwner.installHistoryReadQualification(
                    new org.pangrova.worker.catalog.NativeRealtimeHistoryReadTaskQualification(
                            tm.currentAdmissionOwner(), historyOwner));
        }
        var blobEnrollment = refs.retainedBlobEnrollment();
        if (blobEnrollment.isPresent()) {
            if (ordinaryFileOwner == null) throw new IllegalStateException("No original Native Blob result owner");
            var owner = reporter.retainedBlobResultOwner().orElseThrow(() ->
                    new IllegalStateException("No enrolled private retained Blob proof client"));
            ordinaryFileOwner.installRetainedBlobResultQualification(
                    new org.pangrova.worker.catalog.NativeRetainedBlobResultQualification(
                            tm.currentAdmissionOwner(), owner, blobEnrollment.orElseThrow()));
        }
        ownership.publish(tm);
        refs.setTaskManager(tm);
        refs.scalarReadQualification().ifPresent(role -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native scalar read owner");
            }
            var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                    refs.nativeCapabilityInventory());
            ordinaryFileOwner.setScalarReadQualification(
                    new org.pangrova.worker.catalog.NativeScalarReadTaskQualification(
                            tm.currentAdmissionOwner(), role, actual));
        });
        installOfficialIndexReadQualification(refs, ordinaryFileOwner, tm);
        installPaimonOssLogicalReadQualification(refs, ordinaryFileOwner, tm);
        refs.generatedValuesWrite().ifPresent(enrollment -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native generated values owner");
            }
            enrollment.requireRegistered(config.workerId(), refs.nativeCapabilityInventory());
            ordinaryFileOwner.installGeneratedValueWrite(
                    new org.pangrova.worker.catalog.NativeGeneratedValueWriteQualification(
                            tm.currentAdmissionOwner(), enrollment.originalOutput()));
        });
        refs.nativeIndexWrite().ifPresent(enrollment -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native index task owner");
            }
            enrollment.requireRegistered(config.workerId(), refs.nativeCapabilityInventory());
            ordinaryFileOwner.installNativeIndexWrite(new org.pangrova.worker.catalog.NativeIndexWriteQualification(
                    tm.currentAdmissionOwner(), enrollment.originalOutput()));
        });
        refs.generatedValuesRead().ifPresent(enrollment -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered generated values reader");
            }
            enrollment.requireRegistered(config.workerId(), refs.nativeCapabilityInventory());
            ordinaryFileOwner.installGeneratedValuesRead(
                    new org.pangrova.worker.catalog.NativeGeneratedValuesReadQualification(
                            tm.currentAdmissionOwner(), enrollment.originalRead()));
        });
        refs.nativeIndexRead().ifPresent(enrollment -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native index read owner");
            }
            enrollment.requireRegistered(config.workerId(), refs.nativeCapabilityInventory());
            ordinaryFileOwner.installNativeIndexRead(new org.pangrova.worker.catalog.NativeIndexReadQualification(
                    tm.currentAdmissionOwner(), enrollment.originalRead()));
        });
        refs.generatedInputWitnessVersioned().ifPresent(enrollment -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native generated witness owner");
            }
            enrollment.role().requireRegistered(config.workerId(), refs.nativeCapabilityInventory());
            var held = reporter.generatedInputWitnessOwner().orElseThrow(
                    () -> new IllegalStateException("Generated witness owner requires registered private mTLS"));
            ordinaryFileOwner.installGeneratedInputWitness(
                    new org.pangrova.worker.catalog.NativeGeneratedInputWitnessQualification(
                            tm.currentAdmissionOwner(), held, enrollment.role(), enrollment.storage()));
        });
        refs.generatedInputWitness().ifPresent(role -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native generated witness owner");
            }
            role.requireRegistered(config.workerId(), refs.nativeCapabilityInventory());
            var held = reporter.generatedInputWitnessOwner().orElseThrow(
                    () -> new IllegalStateException("Generated witness owner requires registered private mTLS"));
            ordinaryFileOwner.installGeneratedInputWitness(
                    new org.pangrova.worker.catalog.NativeGeneratedInputWitnessQualification(
                            tm.currentAdmissionOwner(), held, role.tenant(), role.root()));
        });
        installIcebergEqualityReadQualification(refs, ordinaryFileOwner, tm);
        refs.externalLanceRead().ifPresent(role -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native external Lance READ owner");
            }
            var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                    refs.nativeCapabilityInventory());
            if (!(refs.requireMetaMembership()
                    instanceof org.pangrova.worker.task.admission.TaskAdmissionAuthority.ExternalLance reads)) {
                throw new IllegalStateException("External Lance requires its current Meta membership");
            }
            ordinaryFileOwner.installExternalLanceRead(
                    new org.pangrova.worker.catalog.NativeExternalLanceRead(
                            tm.currentAdmissionOwner(), role, actual, reads));
        });
        refs.externalPaimonRead().ifPresent(role -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native external Paimon READ owner");
            }
            var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                    refs.nativeCapabilityInventory());
            ordinaryFileOwner.installExternalPaimonRead(
                    new org.pangrova.worker.catalog.NativeExternalPaimonRead(
                            tm.currentAdmissionOwner(), role, actual, reporter::requireExternalIcebergProof));
        });
        refs.icebergMixedRead().ifPresent(role -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native Iceberg mixed READ owner");
            }
            var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                    refs.nativeCapabilityInventory());
            ordinaryFileOwner.installIcebergMixedRead(
                    new org.pangrova.worker.catalog.NativeIcebergEqualityReadQualification(
                            tm.currentAdmissionOwner(), role, actual, reporter::requireExternalIcebergProof));
        });
        installPaimonSnapshotHistoryQualification(config.workerId(), refs, ordinaryFileOwner, tm);
        refs.retainedBlobExtentEnrollment().ifPresent(role -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native extent READ owner");
            }
            role.requireInventory(refs.nativeCapabilityInventory());
            ordinaryFileOwner.installQualifiedExtentRead(role);
        });
        refs.originalOssSelectedQualification().ifPresent(role -> {
            if (ordinaryFileOwner == null) {
                throw new IllegalStateException("No original registered Native OSS Dataset read owner");
            }
            var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                    refs.nativeCapabilityInventory());
            ordinaryFileOwner.installLanceOssSelectedRead(
                    new org.pangrova.worker.catalog.NativeLanceOssSelectedReadTask(
                            tm.currentAdmissionOwner(), role, actual, config.workerId(),
                            refs.originalOssMutationQualification(), refs.originalOssTensorQualification()));
        });
        configureTaskManager(config, refs, tm, ownership);
        registerNativeWriter(refs, new org.pangrova.worker.write.WriteMetrics(
                observability.metricsProvider(), observability.tracingProvider()));
        LOG.info("event=task_manager_initialized transport=native");
    }

    private static void installPaimonSnapshotHistoryQualification(String workerId, WorkerComponentRefs refs,
            NativeTaskExecutor original, TaskManager tasks) {
        refs.paimonSnapshotHistory().ifPresent(role -> {
            if (original == null) {
                throw new IllegalStateException("No original registered Native Paimon history owner");
            }
            var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                    refs.nativeCapabilityInventory());
            original.installPaimonSnapshotHistory(
                    new org.pangrova.worker.catalog.NativePaimonSnapshotHistoryQualification(
                            workerId, tasks.currentAdmissionOwner(), role, actual));
        });
    }

    private static void installPaimonOssLogicalReadQualification(WorkerComponentRefs refs,
            NativeTaskExecutor original, TaskManager tasks) {
        refs.paimonOssLogicalRead().ifPresent(role -> {
            if (original == null) {
                throw new IllegalStateException("No original registered Native Paimon logical read owner");
            }
            var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                    refs.nativeCapabilityInventory());
            original.installPaimonOssLogicalRead(
                    new org.pangrova.worker.catalog.NativePaimonOssLogicalReadQualification(
                            tasks.currentAdmissionOwner(), role, actual));
        });
    }

    private static void installIcebergEqualityReadQualification(WorkerComponentRefs refs,
            NativeTaskExecutor original, TaskManager tasks) {
        refs.icebergEqualityRead().ifPresent(role -> {
            if (original == null) {
                throw new IllegalStateException("No original registered Native Iceberg equality READ owner");
            }
            var actual = org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                    refs.nativeCapabilityInventory());
            original.installIcebergEqualityRead(new org.pangrova.worker.catalog.NativeIcebergEqualityReadQualification(
                    tasks.currentAdmissionOwner(), role, actual));
        });
    }

    private static void installOfficialIndexReadQualification(WorkerComponentRefs refs,
            NativeTaskExecutor original, TaskManager tasks) {
        refs.officialIndexQualification(
                LanceIndexQualificationRole.SELECTED_READ)
                .ifPresent(role -> {
                    if (original == null) {
                        throw new IllegalStateException("No original registered Native ranked read owner");
                    }
                    original.installOfficialReadQualification(
                            new org.pangrova.worker.catalog.NativeOfficialReadTaskQualification(
                                    tasks.currentAdmissionOwner(), role,
                                    org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec.decode(
                                            refs.nativeCapabilityInventory())));
                });
    }

    private static void configureTaskManager(
            WorkerBootstrapConfig config,
            WorkerComponentRefs refs,
            TaskManager tm,
            WorkerTaskOwnership ownership) {
        configureAdmissionFence(refs, tm);
        // F-CHAIN-CACHE-02: wire the recent-file-access tracker so every task
        // submission feeds split paths into the heartbeat-reported sample.
        // Reuse via refs so the heartbeat phase reads the same tracker.
        org.pangrova.worker.cache.RecentFileAccessTracker tracker = refs.recentFileAccessTracker();
        if (tracker == null) {
            tracker = new org.pangrova.worker.cache.RecentFileAccessTracker();
            refs.setRecentFileAccessTracker(tracker);
        }
        tm.setRecentFileAccessTracker(tracker);
        tm.initialize();
        TenantExecutionQuotaEnforcer quotaEnforcer =
                new TenantExecutionQuotaEnforcer(refs.tenantResourceTracker());
        tm.setQuotaEnforcer(quotaEnforcer);
        QueryCancellationPropagator cancellationPropagator = new QueryCancellationPropagator(tm);
        tm.setCancellationPropagator(cancellationPropagator);
        LOG.info(
                "event=task_manager_components_wired cancellationPropagator=true");
        startTaskCleanup(config, tm, ownership);
    }

    /** Keep the epoch fence armed until Meta authenticates the exact task. */
    static void configureAdmissionFence(WorkerComponentRefs refs, TaskManager tm) {
        tm.configureMetaTaskAdmission(refs.requireMetaMembership());
    }

    /** The task registry owns retention; the bootstrap owner closes its single timer. */
    static void startTaskCleanup(WorkerBootstrapConfig config, TaskManager tm, WorkerTaskOwnership ownership) {
        java.util.concurrent.ScheduledExecutorService cleanupExecutor =
                org.pangrova.common.concurrency.ManagedExecutorFactory
                        .newSingleThreadScheduledExecutor("worker-task-cleanup");
        retainExecutor(cleanupExecutor, ownership);
        ((java.util.concurrent.ScheduledThreadPoolExecutor) cleanupExecutor)
                .setRemoveOnCancelPolicy(true);
        // Terminal age bounds registry retention, not running-task execution. Earlier
        // authority expiry or actual drain evidence still takes precedence in the owner.
        tm.startPeriodicCleanup(
                cleanupExecutor,
                java.time.Duration.ofSeconds(config.resultRetentionSeconds()),
                java.time.Duration.ofSeconds(Math.min(MAX_CLEANUP_INTERVAL_SECONDS, config.resultRetentionSeconds())));
    }

    /**
     * Creates a bounded orchestration executor that is separate from the native driver pool. Task
     * 188 fix: the completion monitor must not share threads with the native folly executor, as
     * blocking orchestration (poll-until-finished) on driver pool threads breaks morsel-driven
     * scheduling and causes deadlock under fan-out.
     *
     * <p>The pool size is set to 2x the number of concurrent native task slots to allow headroom
     * for pipeline overlap without risking unbounded thread creation (which was the previous
     * CachedThreadPool behavior).</p>
     */
    static java.util.concurrent.ExecutorService createOrchestrationExecutor(
            WorkerBootstrapConfig config) {
        // Default to 2 * available processors as max concurrent tasks
        int maxConcurrentTasks = Runtime.getRuntime().availableProcessors() * 2;
        java.util.concurrent.ExecutorService orchestrationExecutor =
                new java.util.concurrent.ThreadPoolExecutor(
                        2, // core threads
                        maxConcurrentTasks,
                        MONITOR_KEEP_ALIVE_SECONDS,
                        java.util.concurrent.TimeUnit.SECONDS,
                        new java.util.concurrent.LinkedBlockingQueue<>(maxConcurrentTasks * 2),
                        r -> {
                            Thread t = new Thread(r, "orchestration-monitor");
                            t.setDaemon(true);
                            return t;
                        },
                        new java.util.concurrent.ThreadPoolExecutor.CallerRunsPolicy());
        LOG.info(
                "event=orchestration_executor_created maxThreads={} "
                        + "detail=separate_from_native_driver_pool",
                maxConcurrentTasks);
        return orchestrationExecutor;
    }

    /**
     * Creates native transport SPI implementations. Native transport is mandatory -- failure to
     * start is fatal.
     */
    static TransportRefs createTransportRefs(
            TaskExecutor executor, WorkerBootstrapConfig config, WorkerTaskOwnership ownership) {
        String workerHost = WorkerHttpBootstrap.resolveAdvertisedHost(config);
        String tlsIdentity =
                config.transportSecurityConfig().enabled()
                        ? config.transportSecurityConfig().tlsIdentity()
                        : "";
        String shuffleHost = resolveShuffleAdvertisedHost(config, workerHost);
        var shuffleProducers = new NativeShuffleProducerRegistrar(executor::executeCommand, shuffleHost, tlsIdentity,
                config.shuffleMode() == ShuffleMode.LOCAL);
        String resultBindHost = config.httpHost() == null || config.httpHost().isBlank()
                ? "0.0.0.0" : config.httpHost().trim();
        var resultTransport = new NativeResultTransport(executor, workerHost, resultBindHost);
        ownership.retain(resultTransport);
        resultTransport.startServer(config.transportPort());
        NativeExchangeTransport exchangeTransport;
        if (config.shuffleMode() == ShuffleMode.REMOTE) {
            exchangeTransport = ownership.retain(ownership.shuffle().readers(),
                    readers -> new NativeExchangeTransport(executor, readers));
        } else {
            exchangeTransport = new NativeExchangeTransport(executor);
            ownership.retain(exchangeTransport);
        }
        LOG.info(
                "event=transport_spi_selected shuffle=native result=native exchange=native resultPort={}",
                resultTransport.boundPort());
        return new TransportRefs(shuffleProducers, resultTransport, exchangeTransport);
    }

    static String resolveShuffleAdvertisedHost(WorkerBootstrapConfig config, String workerHost) {
        String configured = config.shuffleAdvertisedHost();
        if (configured == null || configured.isBlank()) {
            return workerHost;
        }
        if (WorkerHttpBootstrap.isWildcardAddress(configured)) {
            throw new IllegalArgumentException("worker.shuffle.advertised-host must be a concrete address");
        }
        return configured;
    }

    /**
     * Extracts the native result server bound port from the result transport. Returns -1 if the
     * transport is not a NativeResultTransport.
     */
    private static int extractResultServerPort(TransportRefs transportDeps) {
        if (transportDeps.resultTransport() instanceof NativeResultTransport nfrt) {
            return nfrt.boundPort();
        }
        return -1;
    }

    static TaskExecutor createTaskExecutor(
            boolean nativeAvailable, WorkerBootstrapConfig config, WorkerTaskOwnership ownership) {
        if (nativeAvailable) {
            if (config.shuffleMode() == ShuffleMode.REMOTE) {
                return ownership.retain(ownership.shuffle().producers(), egress -> {
                    var executor = new NativeTaskExecutor(egress);
                    org.pangrova.worker.jni.NativeRuntime.nativeRegisterEgress(egress);
                    return executor;
                });
            }
            var executor = new NativeTaskExecutor();
            ownership.retain(executor);
            return executor;
        }
        throw new org.pangrova.common.exception.BootstrapFailedException(
                "TaskExecutor",
                new IllegalStateException(
                        "Native library unavailable — worker cannot execute queries without native engine"));
    }

    static NativeShuffleWorkerFactory.Session openShuffle(WorkerBootstrapConfig config) {
        if (config.shuffleMode() != ShuffleMode.REMOTE) return null;
        var required = java.util.Set.of(org.pangrova.shuffle.api.enums.ShuffleCapability.BLOCKING_READ,
                org.pangrova.shuffle.api.enums.ShuffleCapability.PARTITION_READ);
        var factories = new java.util.HashMap<String, NativeShuffleWorkerFactory>();
        for (var factory : java.util.ServiceLoader.load(NativeShuffleWorkerFactory.class,
                WorkerTaskBootstrap.class.getClassLoader())) {
            var id = factory.providerId();
            if (id == null || !id.matches("[a-z][a-z0-9-]*")
                    || factory.apiVersion() != NativeShuffleWorkerFactory.API_VERSION
                    || factories.putIfAbsent(id, factory) != null) {
                throw new IllegalArgumentException("Invalid or duplicate Worker shuffle factory: " + id);
            }
        }
        var selected = config.resourceConfig().shuffleProvider();
        var id = selected.id();
        var factory = factories.get(id);
        if (factory == null || !factory.capabilities().capabilities().containsAll(required)) {
            throw new IllegalArgumentException("Missing or incapable Worker shuffle provider: " + id);
        }
        var security = config.transportSecurityConfig();
        var tls = security.enabled() ? new NativeShuffleWorkerFactory.Tls(
                java.nio.file.Path.of(security.certificateChainPath()), java.nio.file.Path.of(
                        security.privateKeyPath()),
                java.nio.file.Path.of(security.rootCaPath())) : null;
        var session = java.util.Objects.requireNonNull(factory.open(new NativeShuffleWorkerFactory.Configuration(
                config.resourceConfig().shuffleChannelLimits(), tls, selected.properties())), "Worker shuffle session");
        try {
            var actual = session.capabilities().capabilities();
            if (!actual.containsAll(required) || !factory.capabilities().capabilities().containsAll(actual)) {
                throw new IllegalStateException("Shuffle provider session lacks the configured Worker capabilities");
            }
            return session;
        } catch (RuntimeException | Error failure) {
            try {
                session.seal();
                session.requireDrained();
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static java.util.concurrent.ExecutorService retainedOrchestrationExecutor(
            WorkerBootstrapConfig config, WorkerTaskOwnership ownership) {
        var executor = createOrchestrationExecutor(config);
        retainExecutor(executor, ownership);
        return executor;
    }

    private static void retainExecutor(
            java.util.concurrent.ExecutorService executor, WorkerTaskOwnership ownership) {
        ownership.retain(
                () -> {
                    executor.shutdownNow();
                    try {
                        if (!executor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
                            throw new IllegalStateException(
                                    "Task bootstrap executor has not exited");
                        }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw failure;
                    }
                });
    }

    /**
     * Registers the native write executor with the C++ runtime via JNI. Enables native write tasks
     * to call back into Java for connector page sink operations. Native-capable startup fails
     * closed if no catalog resolver was injected.
     */
    static void registerNativeWriter(WorkerComponentRefs refs, org.pangrova.worker.write.WriteMetrics metrics) {
        if (!refs.nativeAvailable()) {
            LOG.info("event=phase_skipped phase=native_writer reason=native_unavailable");
            return;
        }
        var catalogResolver = refs.catalogResourceResolver();
        if (catalogResolver == null) {
            throw new org.pangrova.common.exception.BootstrapFailedException(
                    "NativeWriter",
                    new IllegalStateException("Worker catalog runtime is not configured"));
        }
        var writer = new org.pangrova.worker.write.NativeWriteExecutor(catalogResolver, metrics);
        org.pangrova.worker.jni.NativeRuntime.nativeRegisterWriter(writer);
        refs.setNativeWriteExecutor(writer);
        if (refs.taskManager() != null) {
            refs.taskManager().setWriteExecutor(writer);
        }
        LOG.info("event=native_writer_registered");
    }

    /**
     * Injects HMAC key(s) for shuffle ticket verification into the native side. A process-local
     * 256-bit key is generated when no externally managed key was supplied. Tickets are minted and
     * verified by the same producer process, so sharing this secret with the Coordinator or
     * consumers is unnecessary and would enlarge the trust boundary.
     */
    static void injectShuffleHmacKey(WorkerComponentRefs refs) {
        if (!refs.nativeAvailable()) {
            LOG.info("event=phase_skipped phase=shuffle_hmac_key reason=native_unavailable");
            return;
        }
        ShuffleHmacKeys keys =
                resolveShuffleHmacKeys(refs.shuffleHmacCurrentKey(), refs.shuffleHmacPreviousKey());
        if (refs.shuffleHmacCurrentKey() == null || refs.shuffleHmacCurrentKey().length == 0) {
            LOG.info(
                    "event=shuffle_hmac_key_generated scope=worker_process keyLength={}",
                    keys.current().length);
        }
        refs.setShuffleHmacCurrentKey(keys.current());
        refs.setShuffleHmacPreviousKey(keys.previous());
        org.pangrova.worker.jni.NativeRuntime.nativeSetHmacKey(keys.current(), keys.previous());
        LOG.info("event=shuffle_hmac_key_injected keyLength={}", keys.current().length);
    }

    static ShuffleHmacKeys resolveShuffleHmacKeys(byte[] currentKey, byte[] previousKey) {
        byte[] resolvedCurrent = currentKey;
        if (resolvedCurrent == null || resolvedCurrent.length == 0) {
            resolvedCurrent = new byte[32];
            SHUFFLE_KEY_RANDOM.nextBytes(resolvedCurrent);
        } else if (resolvedCurrent.length < 32) {
            throw new IllegalArgumentException("shuffle HMAC key must contain at least 32 bytes");
        }
        byte[] resolvedPrevious = previousKey == null ? new byte[0] : previousKey;
        if (resolvedPrevious.length > 0 && resolvedPrevious.length < 32) {
            throw new IllegalArgumentException(
                    "previous shuffle HMAC key must contain at least 32 bytes");
        }
        return new ShuffleHmacKeys(resolvedCurrent, resolvedPrevious);
    }

    record ShuffleHmacKeys(byte[] current, byte[] previous) {
        ShuffleHmacKeys {
            current = current.clone();
            previous = previous.clone();
        }

        @Override
        public byte[] current() {
            return current.clone();
        }

        @Override
        public byte[] previous() {
            return previous.clone();
        }
    }

    static RemoteTaskStatusReporter createStatusReporter(
            WorkerBootstrapConfig config, WorkerTelemetryInitializer observability) {
        String coordinatorUrl = config.coordinatorUrl();
        if (coordinatorUrl == null || coordinatorUrl.isBlank()) {
            throw new org.pangrova.common.exception.BootstrapFailedException(
                    "TaskStatusReporter",
                    new IllegalStateException(
                            "coordinatorUrl must not be null or blank — "
                                    + "set worker.coordinator-url in config YAML or "
                                    + "PANGROVA_WORKER_COORDINATOR_URL env var"));
        }
        warnIfSingleHostUrl(coordinatorUrl);
        return parseReporterFromUrl(coordinatorUrl, observability, config);
    }

    static void warnIfSingleHostUrl(String coordinatorUrl) {
        try {
            java.net.URI uri = java.net.URI.create(coordinatorUrl);
            String host = uri.getHost();
            if (host == null || host.isEmpty()) {
                return;
            }
            if (looksLikeSingleHost(host)) {
                LOG.warn(
                        "event=coordinator_url_single_host_detected coordinatorUrl={} "
                                + "detail=coordinatorUrl appears to point to a single host. "
                                + "In multi-coordinator deployments, set worker.coordinator-url "
                                + "to the load-balancer VIP.",
                        coordinatorUrl);
            }
        } catch (IllegalArgumentException e) {
            // Malformed URI — parseReporterFromUrl will handle the error
        }
    }

    static boolean looksLikeSingleHost(String host) {
        if ("localhost".equalsIgnoreCase(host) || host.equals("::1")) {
            return true;
        }
        if (host.matches("\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}")) {
            return true;
        }
        if (!host.contains(".")) {
            return true;
        }
        return false;
    }

    private static RemoteTaskStatusReporter parseReporterFromUrl(
            String url, WorkerTelemetryInitializer observability, WorkerBootstrapConfig config) {
        try {
            var reporter = new RemoteTaskStatusReporter(
                    url, observability.tracingProvider(), observability.metricsProvider(), config.internalAuthSecret());
            try {
                var settings = config.transportSecurityConfig();
                if (settings.fileCustodyTlsPort() != 0) {
                    if (config.internalAuthSecret() == null || config.internalAuthSecret().isBlank()) {
                        throw new IllegalArgumentException("Task custody requires existing internal authentication");
                    }
                    var uri = java.net.URI.create(url);
                    var origin = new java.net.URI("https", null, uri.getHost(), settings.fileCustodyTlsPort(),
                            null, null, null);
                    var tls = org.pangrova.transport.http.tls.PemMutualTls.context(
                            java.nio.file.Path.of(settings.certificateChainPath()),
                            java.nio.file.Path.of(settings.privateKeyPath()),
                            java.nio.file.Path.of(settings.rootCaPath()));
                    reporter.installFileTransport(origin.toString(), tls);
                }
                return reporter;
            } catch (Exception | Error failure) {
                org.pangrova.common.lifecycle.ResourceCloser.closeOnFailure(failure, reporter);
                throw failure;
            }
        } catch (org.pangrova.common.exception.BootstrapFailedException e) {
            throw e;
        } catch (Exception e) {
            throw new org.pangrova.common.exception.BootstrapFailedException(
                    "TaskStatusReporter",
                    new IllegalArgumentException("Failed to parse coordinatorUrl: " + url, e));
        }
    }
}
