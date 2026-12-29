package org.pangrova.server.coordinator.integration.bootstrap;

import org.pangrova.coordinator.testinfra.QueryManagerTestContexts;



import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.io.IOException;
import java.net.Inet4Address;
import java.net.NetworkInterface;
import org.pangrova.common.resilience.CircuitBreakerPolicy;
import org.pangrova.server.coordinator.http.CoordinatorHttpServer;
import org.pangrova.server.coordinator.http.CoordinatorHttpServerContext;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.coordinator.query.execution.QueryDispatcher;
import org.pangrova.coordinator.query.execution.QueryDispatcherContext;
import org.pangrova.coordinator.query.task.TaskStatusReceiver;
import org.pangrova.coordinator.query.task.TaskStatusReceiverContext;
import org.pangrova.coordinator.scheduler.RemoteTaskDispatcher;
import org.pangrova.scheduler.placement.TaskScheduler;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.coordinator.testinfra.SourceFreeQueryFixture;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.scheduler.strategies.placement.LoadBalancedStrategy;
import org.pangrova.planner.analysis.SqlCompiler;
import org.pangrova.security.authentication.AuthenticationManager;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.testing.testkit.constants.TestObservability;
import org.pangrova.testing.nativefixture.NativeWorkerMembership;
import org.pangrova.testing.nativefixture.TestShuffleServiceConfig;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.worker.bootstrap.WorkerBootstrap;
import org.pangrova.worker.bootstrap.config.WorkerBootstrapConfig;

/** Real HTTP task reporter and Native process with a lifecycle-only Meta membership observer. */
final class WorkerBootstrapControlFixture implements AutoCloseable {
    private final String workerHost = actualWorkerHost();
    private final String secret = UUID.randomUUID().toString();
    private final AuthenticationManager authentication = new AuthenticationManager(List.of());
    private final RemoteTaskDispatcher transport = new RemoteTaskDispatcher(
            CircuitBreakerPolicy.noOp(), TestObservability.TRACING);
    private final QueryManager queries;
    private final CoordinatorHttpServer server;
    private final List<WorkerBootstrap> workers = new ArrayList<>();
    private final NativeWorkerMembership membership = new NativeWorkerMembership();
    private final WorkerManager registrations =
            new WorkerManager(20_000, 60_000, new InMemoryWorkerRegistry());

    WorkerBootstrapControlFixture() throws Exception {
        var tracker = new CoordinatorTaskTracker();
        var context = QueryDispatcherContext.withDefaults(new SqlCompiler(), null, null, null, transport,
                new TaskScheduler(new LoadBalancedStrategy(), ignoredTenantForPlacement -> java.util.Optional.empty()), registrations, tracker, null, null, null, 30L);
        var dispatcher = new QueryDispatcher(SourceFreeQueryFixture.withPolicies(context), null, null);
        queries = new QueryManager(QueryManagerTestContexts.minimal(dispatcher, TestObservability.TRACING));
        var receiver = new TaskStatusReceiver(
                TaskStatusReceiverContext.withoutSpeculation(queries, tracker, registrations, new org.pangrova.persistence.query.memory.transaction.InMemoryWriteCommitJournal()));
        server = new CoordinatorHttpServer(0, new CoordinatorHttpServerContext(receiver, queries,
                null, authentication, null, registrations, null, null, null, null, secret, () -> 1L, null, null, null, null, null, null, null, null, null, null, null));
        try { server.start(); }
        catch (Exception | Error failure) {
            try { close(); }
            catch (Exception | Error cleanup) { failure.addSuppressed(cleanup); }
            throw failure;
        }
    }

    private WorkerBootstrapConfig config(String workerId) {
        var original = TestShuffleServiceConfig.config(WorkerBootstrapConfig.withDefaults(workerId));
        return new WorkerBootstrapConfig(original.workerId(), 0, 0, "http://127.0.0.1:" + server.getPort(),
                original.heartbeatIntervalMs(), original.observabilityEnabled(),
                original.observabilityBootstrapConfig(), original.resourceConfig(), original.resultRetentionSeconds(),
                original.cdcEnabled(), original.registrationRetryConfig(), workerHost, secret,
                original.shuffleMode(), original.cacheConfig(), workerHost, null, original.nativeFunctionConfig(),
                original.transportSecurityConfig(), original.admissionStateDirectory(),
                original.fileStorageConfig());
    }

    WorkerBootstrap bootstrap(String workerId) {
        var worker = unconfiguredCatalog(workerId);
        worker.installProductionCatalogRuntime();
        return worker;
    }

    WorkerBootstrap unconfiguredCatalog(String workerId) {
        var worker = new WorkerBootstrap(config(workerId), event -> {});
        membership.install(worker);
        workers.add(worker);
        return worker;
    }

    WorkerRegistrationRequest registration(String workerId) {
        return membership.activeRegistration().filter(value -> value.workerId().equals(workerId)).orElse(null);
    }

    boolean retiredAndClosed() {
        return membership.retiredAndClosed();
    }

    private static String actualWorkerHost() throws IOException {
        for (var network : NetworkInterface.networkInterfaces().toList()) {
            if (!network.isUp() || network.isLoopback()) {
                continue;
            }
            for (var address : network.inetAddresses().toList()) {
                if (address instanceof Inet4Address && !address.isLoopbackAddress()
                        && !address.isLinkLocalAddress() && !address.isAnyLocalAddress()) {
                    return address.getHostAddress();
                }
            }
        }
        throw new IOException("Actual Worker registration requires an active non-loopback IPv4 interface");
    }

    @Override public void close() throws Exception {
        Throwable failure = null;
        for (int index = workers.size() - 1; index >= 0; index--) {
            try { workers.get(index).shutdown(); }
            catch (Exception | Error cleanup) {
                if (failure == null) failure = cleanup;
                else if (failure != cleanup) failure.addSuppressed(cleanup);
            }
        }
        for (AutoCloseable owner : new AutoCloseable[]{server::stop, queries::stopPeriodicCleanup,
                transport, authentication, queries.getStateJournal()}) {
            try { owner.close(); }
            catch (Exception | Error cleanup) {
                if (failure == null) failure = cleanup;
                else if (failure != cleanup) failure.addSuppressed(cleanup);
            }
        }
        if (failure instanceof Error error) throw error;
        if (failure instanceof Exception exception) throw exception;
    }
}
