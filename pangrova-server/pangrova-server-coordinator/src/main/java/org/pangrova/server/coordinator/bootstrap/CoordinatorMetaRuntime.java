package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.lifecycle.ResourceCloser;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.metastore.api.MetaRoute;
import org.pangrova.metastore.client.CoordinatorCatalogBaselineClient;
import org.pangrova.metastore.client.CoordinatorMembershipSession;
import org.pangrova.metastore.client.MetaClient;
import org.pangrova.metastore.client.RegistryDiscovery;
import org.pangrova.metastore.client.VerifiedCoordinatorCatalogBaseline;
import org.pangrova.protocol.meta.v1.CoordinatorMemberLifecycle;
import org.pangrova.protocol.meta.v1.CoordinatorMembershipReceipt;
import org.pangrova.protocol.meta.v1.CoordinatorProcessIdentity;
import org.pangrova.protocol.meta.v1.CoordinatorRegistration;
import org.pangrova.server.bootstrap.MetaClientDeployment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/**
 * The selected Coordinator's sole Meta runtime: hard membership, bounded lease
 * renewal, and authoritative Worker topology discovery on one mTLS channel.
 * No legacy PostgreSQL registration or Worker registry write is used here.
 */
public final class CoordinatorMetaRuntime implements AutoCloseable {

    private static final Logger LOG = LoggerFactory.getLogger(CoordinatorMetaRuntime.class);
    private static final ByteString COORDINATOR_REGISTRY_SCOPE =
            ByteString.copyFromUtf8("system/coordinator-registry/v1");
    private static final ByteString WORKER_REGISTRY_SCOPE =
            ByteString.copyFromUtf8("system/worker-registry/v1");
    private static final int MAX_PORT = 65_535;
    private static final int WORKER_PAGE_MEMBERS = 128;
    private static final int WORKER_PAGE_BYTES = 1_048_576;
    private static final int WORKER_MAX_ROSTER = 1024;
    private static final long WORKER_MAX_STATIC_BYTES = 16L * 1024 * 1024;
    private static final Duration WORKER_MAX_VIEW_LIFETIME = Duration.ofSeconds(30);
    private static final CoordinatorCatalogBaselineClient.Limits BASELINE_LIMITS =
            new CoordinatorCatalogBaselineClient.Limits(128, 1_048_576, 1024, 16L * 1024 * 1024);
    private static final long DEFAULT_LEASE_SECONDS = 30;
    private static final long DEFAULT_BASELINE_BUDGET_SECONDS = 20;

    private final String coordinatorId;
    private final String incarnation;
    private final String host;
    private final WorkerShuffleDeployment shuffleDeployment;
    private final Tuning tuning;
    private final MetaClientDeployment deployment;
    private final MetaClient client;
    private final MetaRoute coordinatorRegistryRoute;
    private final MetaRoute workerRegistryRoute;
    private final RegistryDiscovery discovery;
    private final MetaWorkerRegistry workerRegistry;
    private final ScheduledExecutorService scheduler;
    private CoordinatorMembershipSession session;
    private volatile WorkerManager workerManager;
    private ScheduledFuture<?> renewalTask;
    private ScheduledFuture<?> workerTask;
    private boolean startAttempted;
    private boolean started;
    private boolean registered;
    private volatile boolean drainCommitted;
    private volatile boolean retired;
    private volatile boolean closed;

    /** Opens the sole configured channel and resolves both exact current selected routes. */
    public CoordinatorMetaRuntime(MetaDeploymentSettings settings, String coordinatorId, String incarnation,
            String host, WorkerShuffleDeployment shuffleDeployment) {
        this(settings, coordinatorId, incarnation, host, shuffleDeployment, Tuning.defaults());
    }

    CoordinatorMetaRuntime(MetaDeploymentSettings settings, String coordinatorId, String incarnation,
            String host, WorkerShuffleDeployment shuffleDeployment, Tuning tuning) {
        Objects.requireNonNull(settings, "settings");
        this.coordinatorId = requiredText(coordinatorId, "coordinatorId");
        this.incarnation = requiredText(incarnation, "incarnation");
        this.host = requiredText(host, "host");
        this.shuffleDeployment = Objects.requireNonNull(shuffleDeployment, "shuffleDeployment");
        this.tuning = Objects.requireNonNull(tuning, "tuning");
        MetaClientDeployment opened = new MetaClientDeployment(settings);
        RegistryDiscovery openedDiscovery = null;
        ScheduledExecutorService createdScheduler = null;
        try {
            MetaRoute rootRoute = opened.route();
            this.coordinatorRegistryRoute = opened.client().resolveScopeRoute(rootRoute,
                    COORDINATOR_REGISTRY_SCOPE, deadline(tuning.callBudget()));
            this.workerRegistryRoute = opened.client().resolveScopeRoute(rootRoute,
                    WORKER_REGISTRY_SCOPE, deadline(tuning.callBudget()));
            this.deployment = opened;
            this.client = opened.client();
            openedDiscovery = client.registryDiscovery(workerRegistryRoute, WORKER_PAGE_MEMBERS,
                    WORKER_PAGE_BYTES, WORKER_MAX_ROSTER, WORKER_MAX_STATIC_BYTES, WORKER_MAX_VIEW_LIFETIME);
            this.discovery = openedDiscovery;
            this.workerRegistry = new MetaWorkerRegistry(openedDiscovery, shuffleDeployment);
            createdScheduler = ManagedExecutorFactory.newScheduledThreadPool("coordinator-meta", 2);
            this.scheduler = createdScheduler;
        } catch (RuntimeException | Error failure) {
            if (createdScheduler != null) {
                createdScheduler.shutdownNow();
            }
            if (openedDiscovery != null) {
                openedDiscovery.close();
            }
            opened.close();
            throw failure;
        }
    }

    /** Registers the exact process, reads the complete fixed catalog baseline proof, then marks Ready. */
    public synchronized void start(int httpPort) {
        if (closed) {
            throw new IllegalStateException("Coordinator Meta runtime is closed");
        }
        if (startAttempted) {
            throw new IllegalStateException("Coordinator Meta runtime startup is one-shot");
        }
        if (httpPort <= 0 || httpPort > MAX_PORT) {
            throw new IllegalArgumentException("Coordinator Meta membership requires an actual HTTP port");
        }
        startAttempted = true;
        CoordinatorRegistration registration = CoordinatorRegistration.newBuilder()
                .setIdentity(CoordinatorProcessIdentity.newBuilder()
                        .setCoordinatorId(coordinatorId).setIncarnation(incarnation))
                .setHost(host).setHttpPort(httpPort).build();
        session = client.coordinatorMembership(coordinatorRegistryRoute, registration, tuning.lease());
        CoordinatorMembershipReceipt registeredReceipt = session.register(Optional.empty(),
                deadline(tuning.callBudget()));
        if (registeredReceipt.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_REGISTERED) {
            throw new IllegalStateException("Coordinator Meta registration not committed");
        }
        registered = true;
        VerifiedCoordinatorCatalogBaseline baseline = session.readCatalogBaseline(tuning.baselineLimits(),
                deadline(tuning.baselineBudget()));
        CoordinatorMembershipReceipt readyReceipt = session.markReady(baseline, deadline(tuning.callBudget()));
        if (readyReceipt.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_READY
                || !session.readyLeaseLive()) {
            throw new IllegalStateException("Coordinator Meta readiness not committed");
        }
        workerRegistry.refresh(deadline(tuning.workerListDeadline()));
        synchronizeWorkers();
        started = true;
        renewalTask = scheduler.scheduleWithFixedDelay(this::maintainLease,
                tuning.renewal().toMillis(), tuning.renewal().toMillis(), TimeUnit.MILLISECONDS);
        workerTask = scheduler.scheduleWithFixedDelay(this::refreshWorkers,
                tuning.workerRefresh().toMillis(), tuning.workerRefresh().toMillis(), TimeUnit.MILLISECONDS);
        LOG.info("event=coordinator_meta_membership_ready coordinatorId={} incarnation={} workers={}",
                coordinatorId, incarnation, workerRegistry.activeWorkerInfos().size());
    }

    /** The selected read-only Worker discovery projection. */
    MetaWorkerRegistry workerRegistry() {
        return workerRegistry;
    }

    synchronized void attachWorkerManager(WorkerManager manager) {
        Objects.requireNonNull(manager, "manager");
        if (workerManager != null) {
            throw new IllegalStateException("Coordinator Meta Worker manager already attached");
        }
        workerManager = manager;
        if (started && !closed && !retired) {
            synchronizeWorkers();
        }
    }

    /** True only while the committed Ready hard lease remains locally live. */
    public boolean readyLeaseLive() {
        CoordinatorMembershipSession selected = session;
        return selected != null && !closed && !retired && selected.readyLeaseLive();
    }

    /** True while the exact current registered hard lease remains locally live, including Draining. */
    public boolean registeredLeaseLive() {
        CoordinatorMembershipSession selected = session;
        return selected != null && !closed && !retired && selected.registeredLeaseLive();
    }

    /** Fails closed when a live Ready Meta hard lease is required. */
    public void requireLive() {
        if (!readyLeaseLive()) {
            throw new IllegalStateException("Coordinator Meta hard lease is not Ready");
        }
    }

    /** Stops new Meta query readiness while retaining the hard lease through physical drain. */
    public synchronized void beginDrain() {
        if (closed || retired || drainCommitted) {
            return;
        }
        CoordinatorMembershipSession selected = session;
        if (selected == null || !registered && !selected.hasUnresolvedOperation()) {
            return;
        }
        try {
            resolveKnown(selected);
            if (!drainCommitted && !retired) {
                CoordinatorMembershipReceipt drained = selected.beginDrain(deadline(tuning.callBudget()));
                if (drained.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING) {
                    throw new IllegalStateException("Coordinator Meta drain not committed");
                }
                drainCommitted = true;
            }
        } catch (RuntimeException failure) {
            LOG.error("event=coordinator_meta_drain_failed coordinatorId={} error={}",
                    coordinatorId, failure.getMessage(), failure);
            throw failure;
        }
    }

    /** Drains and retires the exact membership, then closes discovery, scheduler and the sole channel. */
    public synchronized void shutdown() {
        if (closed) {
            return;
        }
        Throwable failure = null;
        try {
            if (session != null && !retired && (registered || session.hasUnresolvedOperation())) {
                resolveKnown(session);
                if (!retired) {
                    if (!drainCommitted) {
                        CoordinatorMembershipReceipt drained = session.beginDrain(deadline(tuning.callBudget()));
                        if (drained.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING) {
                            throw new IllegalStateException("Coordinator Meta drain not committed");
                        }
                        drainCommitted = true;
                    }
                    CoordinatorMembershipReceipt retiredReceipt = session.retire(deadline(tuning.callBudget()));
                    if (retiredReceipt.getLifecycle() != CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED) {
                        throw new IllegalStateException("Coordinator Meta retirement not committed");
                    }
                    retired = true;
                }
            }
        } catch (RuntimeException | Error membershipFailure) {
            failure = membershipFailure;
        }
        try {
            closeOwnedResources();
        } catch (RuntimeException | Error closeFailure) {
            if (failure == null) {
                failure = closeFailure;
            } else if (failure != closeFailure) {
                failure.addSuppressed(closeFailure);
            }
        }
        if (failure instanceof RuntimeException runtime) {
            throw runtime;
        }
        if (failure instanceof Error error) {
            throw error;
        }
    }

    @Override
    public void close() {
        shutdown();
    }

    private void resolveKnown(CoordinatorMembershipSession selected) {
        if (!selected.hasUnresolvedOperation()) {
            return;
        }
        Optional<CoordinatorMembershipReceipt> resolved = selected.resolvePending(
                deadline(tuning.callBudget()));
        if (resolved.isEmpty()) {
            throw new IllegalStateException("Coordinator Meta operation outcome remains unknown");
        }
        CoordinatorMemberLifecycle lifecycle = resolved.orElseThrow().getLifecycle();
        if (lifecycle == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_RETIRED) {
            retired = true;
        } else {
            registered = true;
            if (lifecycle == CoordinatorMemberLifecycle.COORDINATOR_MEMBER_DRAINING) {
                drainCommitted = true;
            }
        }
    }

    private void maintainLease() {
        CoordinatorMembershipSession selected;
        synchronized (this) {
            if (closed || retired || !started) {
                return;
            }
            selected = session;
        }
        try {
            selected.maintainLease();
        } catch (RuntimeException failure) {
            LOG.warn("event=coordinator_meta_lease_maintenance_failed coordinatorId={} error={}",
                    coordinatorId, failure.getMessage(), failure);
        }
        if (!drainCommitted && !selected.readyLeaseLive()) {
            LOG.warn("event=coordinator_meta_ready_lease_unavailable coordinatorId={}", coordinatorId);
        }
    }

    private void refreshWorkers() {
        synchronized (this) {
            if (closed || retired) {
                return;
            }
        }
        try {
            workerRegistry.refresh(deadline(tuning.workerListDeadline()));
        } catch (RuntimeException failure) {
            LOG.warn("event=coordinator_meta_worker_refresh_failed coordinatorId={} error={}",
                    coordinatorId, failure.getMessage(), failure);
        }
        synchronizeWorkers();
    }

    private void synchronizeWorkers() {
        WorkerManager manager = workerManager;
        if (manager == null || closed) {
            return;
        }
        List<WorkerInfo> active;
        try {
            active = workerRegistry.activeWorkerInfos();
        } catch (RuntimeException invalid) {
            LOG.error("event=coordinator_meta_worker_view_invalid coordinatorId={} error={}",
                    coordinatorId, invalid.getMessage(), invalid);
            active = List.of();
        }
        manager.synchronizeAuthoritativeTopology(active);
    }

    private void closeOwnedResources() {
        closed = true;
        ScheduledFuture<?> renewal = renewalTask;
        if (renewal != null) {
            renewal.cancel(false);
        }
        ScheduledFuture<?> refresh = workerTask;
        if (refresh != null) {
            refresh.cancel(false);
        }
        ResourceCloser.closeAll(null,
                scheduler::shutdownNow,
                discovery::close,
                deployment::close);
    }

    private static String requiredText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }

    private static Instant deadline(Duration budget) {
        return Instant.now().plus(budget).truncatedTo(ChronoUnit.MICROS);
    }

    /** Explicit bounded cadence and view limits; production defaults are immutable and bounded. */
    record Tuning(Duration lease, Duration renewal, Duration workerRefresh, Duration callBudget,
                  Duration baselineBudget, Duration workerListDeadline,
                  CoordinatorCatalogBaselineClient.Limits baselineLimits) {
        Tuning {
            Objects.requireNonNull(lease, "lease");
            Objects.requireNonNull(renewal, "renewal");
            Objects.requireNonNull(workerRefresh, "workerRefresh");
            Objects.requireNonNull(callBudget, "callBudget");
            Objects.requireNonNull(baselineBudget, "baselineBudget");
            Objects.requireNonNull(workerListDeadline, "workerListDeadline");
            Objects.requireNonNull(baselineLimits, "baselineLimits");
            if (lease.isZero() || lease.isNegative() || renewal.isZero() || renewal.isNegative()
                    || workerRefresh.isZero() || workerRefresh.isNegative()
                    || callBudget.isZero() || callBudget.isNegative()
                    || baselineBudget.isZero() || baselineBudget.isNegative()
                    || workerListDeadline.isZero() || workerListDeadline.isNegative()
                    || renewal.toMillis() == 0 || workerRefresh.toMillis() == 0
                    || renewal.plus(callBudget).compareTo(lease) >= 0) {
                throw new IllegalArgumentException("Invalid Coordinator Meta runtime bounds");
            }
        }

        static Tuning defaults() {
            return new Tuning(Duration.ofSeconds(DEFAULT_LEASE_SECONDS), Duration.ofSeconds(10),
                    Duration.ofSeconds(1), CoordinatorMembershipSession.hardOperationBudget(),
                    Duration.ofSeconds(DEFAULT_BASELINE_BUDGET_SECONDS), Duration.ofSeconds(5),
                    BASELINE_LIMITS);
        }
    }
}
