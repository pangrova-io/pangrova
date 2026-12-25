package org.pangrova.server.worker.bootstrap;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.lifecycle.ProcessIncarnationStore;
import org.pangrova.config.MetaDeploymentSettings;
import org.pangrova.metastore.client.WorkerMetaMembershipDeployment;
import org.pangrova.server.bootstrap.MetaClientDeployment;
import org.pangrova.protocol.meta.v1.WorkerProcessFence;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.worker.bootstrap.membership.WorkerMembership;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

/** Production Worker hard-membership adapter over the sole typed Meta mTLS channel. */
final class WorkerMetaMembershipAdapter implements WorkerMembership {
    static final Duration LEASE = Duration.ofSeconds(30);
    static final Duration CALL_CAP = Duration.ofSeconds(5);
    static final Duration RENEWAL = Duration.ofSeconds(10);

    private final MetaClientDeployment deployment;
    private final ScheduledExecutorService scheduler;
    private final WorkerMetaMembershipDeployment membership;
    private boolean closed;

    WorkerMetaMembershipAdapter(MetaDeploymentSettings settings, ProcessIncarnationStore process) {
        Objects.requireNonNull(settings, "settings");
        Objects.requireNonNull(process, "process");
        this.deployment = new MetaClientDeployment(settings);
        ScheduledExecutorService created = null;
        try {
            created = ManagedExecutorFactory.newSingleThreadScheduledExecutor("worker-meta-membership");
            this.scheduler = created;
            this.membership = new WorkerMetaMembershipDeployment(deployment.client(), deployment.route(),
                    process, LEASE, CALL_CAP, RENEWAL, created);
        } catch (RuntimeException failure) {
            if (created != null) {
                created.shutdownNow();
            }
            deployment.close();
            throw failure;
        }
    }

    @Override
    public void register(WorkerRegistrationRequest request, Optional<WorkerProcessFence> predecessor) {
        membership.register(request, predecessor);
    }

    @Override
    public void startRenewal(Runnable permanentFence) {
        membership.startRenewal(permanentFence);
    }

    @Override
    public boolean admissionOpen() {
        return membership.admissionOpen();
    }

    @Override
    public void requireLive() {
        membership.requireLive();
    }

    @Override
    public void beginDrain() {
        membership.beginDrain();
    }

    @Override
    public void unregisterAfterDrain() {
        membership.unregisterAfterDrain();
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        RuntimeException failure = null;
        try {
            membership.close();
        } catch (RuntimeException e) {
            failure = e;
        }
        scheduler.shutdownNow();
        try {
            deployment.close();
        } catch (RuntimeException e) {
            if (failure == null) {
                failure = e;
            } else {
                failure.addSuppressed(e);
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
