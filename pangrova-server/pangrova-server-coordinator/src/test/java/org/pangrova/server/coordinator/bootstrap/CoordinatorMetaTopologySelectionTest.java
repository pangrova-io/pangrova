package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.coordination.api.heartbeat.HeartbeatSnapshot;
import org.pangrova.coordination.api.membership.WorkerRegistrationIdentity;
import org.pangrova.coordination.api.membership.WorkerShuffleDeployment;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerManager;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.session.SqlSessionStore;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Meta-mode wiring selection and authoritative topology synchronization without registry writes. */
final class CoordinatorMetaTopologySelectionTest {
    private static final WorkerShuffleDeployment NATIVE = new WorkerShuffleDeployment("NATIVE", null);

    @Test
    void authoritativeTopologyReplacesExactRosterWithoutRegistryWrites() {
        var registry = new CountingRegistry();
        var manager = new WorkerManager(20_000, 60_000, registry, NATIVE);
        var sizes = new ArrayList<Integer>();
        manager.addTopologyListener(workers -> sizes.add(workers.size()));
        var first = TestWorkerInfoBuilder.active("worker-1", "host-1", 8080, 8081);
        var second = TestWorkerInfoBuilder.active("worker-2", "host-2", 8082, 8083);

        manager.synchronizeAuthoritativeTopology(List.of(first, second));
        assertThat(manager.getActiveWorkers()).extracting(worker -> worker.workerId())
                .containsExactlyInAnyOrder("worker-1", "worker-2");
        assertThat(registry.writes).hasValue(0);

        manager.synchronizeAuthoritativeTopology(List.of(second));
        assertThat(manager.getActiveWorkers()).extracting(worker -> worker.workerId())
                .containsExactly("worker-2");
        assertThat(manager.getWorker("worker-1")).isNull();

        manager.synchronizeAuthoritativeTopology(List.of());
        assertThat(manager.getActiveWorkers()).isEmpty();
        assertThat(registry.writes).hasValue(0);
        assertThat(sizes).containsExactly(2, 1, 0);
    }

    @Test
    void metaModeSelectsMetaWorkerRegistryAndDisablesLegacySqlSessionFallback() {
        var metaRegistry = new InMemoryWorkerRegistry();
        var config = CoordinatorBootstrapConfig.withDefaults("coordinator-meta", 0);
        var factory = new QueryRuntimeFactory(new QueryRuntimeFactory.Dependencies(
                config, null, null, null, null, null, null,
                Optional.empty(), Optional.of(metaRegistry), Optional.empty()));
        assertThat(factory.createWorkerRegistry()).isSameAs(metaRegistry);
        org.assertj.core.api.Assertions.assertThatThrownBy(factory::tenantAdmission)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta SQL session membership");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> factory.createSqlSessionStore(true))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("QueryJournal");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> factory.configureTenantAdmission(null))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta SQL session membership");

        var missing = new QueryRuntimeFactory(new QueryRuntimeFactory.Dependencies(
                config, null, null, null, null, null, null));
        org.assertj.core.api.Assertions.assertThatThrownBy(missing::createWorkerRegistry)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("requires MetaServer");
        org.assertj.core.api.Assertions.assertThatThrownBy(missing::tenantAdmission)
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta SQL session membership");
        org.assertj.core.api.Assertions.assertThatThrownBy(() -> missing.createSqlSessionStore(true))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta SQL session membership");
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                QueryBootstrap.sessionMembership(null, new StubSqlSessionStore()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("Meta SQL session membership");
    }

    private static final class CountingRegistry implements WorkerRegistry {
        final AtomicInteger writes = new AtomicInteger();

        @Override public void register(WorkerSnapshot worker) {
            writes.incrementAndGet();
            throw new AssertionError("Authoritative synchronization must not write the registry");
        }

        @Override public boolean refreshRegistration(WorkerSnapshot worker) {
            writes.incrementAndGet();
            throw new AssertionError("Authoritative synchronization must not write the registry");
        }

        @Override public Optional<WorkerSnapshot> heartbeat(WorkerRegistrationIdentity expected,
                HeartbeatSnapshot snapshot) {
            writes.incrementAndGet();
            throw new AssertionError("Authoritative synchronization must not write the registry");
        }

        @Override public boolean unregister(WorkerRegistrationIdentity expected) {
            writes.incrementAndGet();
            throw new AssertionError("Authoritative synchronization must not write the registry");
        }

        @Override public List<WorkerSnapshot> getActiveWorkers(Duration staleThreshold) {
            return List.of();
        }

        @Override public Optional<WorkerSnapshot> getWorker(String workerId) {
            return Optional.empty();
        }

        @Override public int expireStale(Duration threshold) {
            writes.incrementAndGet();
            throw new AssertionError("Authoritative synchronization must not write the registry");
        }
    }

    private static final class StubSqlSessionStore implements SqlSessionStore {
        @Override public SqlSessionState open(SqlSessionState.Owner owner, Map<String, String> properties,
                Duration lifetime) {
            throw new AssertionError("Unexpected call");
        }

        @Override public SqlSessionState openOrReplay(SqlSessionState.Owner owner, SqlSessionState.Open request) {
            throw new AssertionError("Unexpected call");
        }

        @Override public SqlSessionState activeHead(SqlSessionState.Owner owner, UUID sessionId) {
            throw new AssertionError("Unexpected call");
        }

        @Override public Optional<SqlSessionState> mutationReceipt(SqlSessionState.Owner owner,
                SqlSessionState.ReceiptKey key) {
            throw new AssertionError("Unexpected call");
        }

        @Override public SqlSessionState set(SqlSessionState.Owner owner, SqlSessionState.Mutation mutation) {
            throw new AssertionError("Unexpected call");
        }

        @Override public void close(SqlSessionState.Owner owner, UUID sessionId) {
            throw new AssertionError("Unexpected call");
        }

        @Override public SqlSessionState current(SqlSessionState.Owner owner, SqlSessionState.Selection expected) {
            throw new AssertionError("Unexpected call");
        }
    }
}
