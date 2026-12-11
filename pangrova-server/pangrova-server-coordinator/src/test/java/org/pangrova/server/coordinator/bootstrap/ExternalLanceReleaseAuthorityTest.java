package org.pangrova.server.coordinator.bootstrap;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.connector.api.metadata.ExternalSourceRegistration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.query.ConnectorQueryAuthority;
import org.pangrova.connector.api.query.ConnectorQueryOperation;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.scheduler.placement.WorkerSelector;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.metadata.api.catalog.CatalogDescriptor;
import org.pangrova.metadata.api.enums.CatalogState;
import org.pangrova.metadata.api.enums.CatalogType;
import org.pangrova.protocol.v2.StageResourceGrant;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.scheduler.api.exception.NoAvailableWorkerException;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Predicate;

import static org.assertj.core.api.Assertions.assertThat;

class ExternalLanceReleaseAuthorityTest {
    private static final SourceTableKey KEY = new SourceTableKey("tenant", new SchemaTableName("db", "assets"));
    private static final String ROOT = "s3://fixture-bucket/external";
    private static final String LOCATION = ROOT + "/assets";
    private static final long BUDGET = 8L * 1024 * 1024;

    @Test
    void usesTheOriginalQualifiedDdlWorkerAndOneExplicitObservationBudget() {
        var catalog = new CatalogDescriptor("lake", CatalogType.CONNECTOR, "lance", CatalogState.ACTIVE,
                Map.of("external_read_root", ROOT), "", Set.of("tenant"));
        var state = query("registration", "REGISTER TABLE lake.db.assets LOCATION '" + LOCATION + "' VERSION 7");
        var first = TestWorkerInfoBuilder.active("first", "host-a", 8080, 9090);
        var second = TestWorkerInfoBuilder.active("second", "host-b", 8081, 9091);
        var observed = new ArrayList<String>();
        var selector = new WorkerSelector() {
            @Override public WorkerInfo select(String tenant) { return selectMatching(tenant, candidate -> true); }
            @Override public WorkerInfo selectMatching(String tenant, Predicate<WorkerInfo> requirement) {
                assertThat(tenant).isEqualTo(KEY.tenant());
                return List.of(first, second).stream().filter(requirement).findFirst().orElseThrow(
                        () -> new NoAvailableWorkerException("No original observation Worker"));
            }
            @Override public StageResourceGrant computeResourceLimit(int parallelism, int stages, WorkerInfo worker) {
                observed.add(worker.workerId());
                return StageResourceGrant.newBuilder().setCpuSlots(1).setNativeMemoryBytes(BUDGET)
                        .setObjectStoreReadBytes(worker == first ? BUDGET / 2 : BUDGET).build();
            }
        };
        var current = Map.of(first.workerId(), first, second.workerId(), second);
        String artifact = Sha256Digests.sha256Hex("fixture-artifact");
        var evidence = new ExternalLanceReleaseAuthority.Qualification(artifact,
                Sha256Digests.sha256Hex("fixture-acceptance"),
                Sha256Digests.sha256Hex(second.capabilityInventory().toByteArray()), StorageType.S3);
        var catalogChecks = new AtomicInteger();
        var fenceChecks = new AtomicInteger();
        var retirement = query("retirement", "UNREGISTER TABLE lake.db.assets");
        var original = Map.of("registration", state, "retirement", retirement);
        var authority = new ExternalLanceReleaseAuthority(artifact, evidence,
                new ExternalLanceReleaseAuthority.Limits(BUDGET, Duration.ofMinutes(10)),
                new ExternalLanceReleaseAuthority.Dependencies(original::get, () -> selector, current::get,
                        (selected, tenant) -> {
                            assertThat(selected).isEqualTo(catalog);
                            assertThat(tenant).isEqualTo(KEY.tenant());
                            catalogChecks.incrementAndGet();
                        }, anchor -> {
                            assertThat(anchor).isEqualTo(original.get(anchor.executionId()).journalGrant());
                            fenceChecks.incrementAndGet();
                            return true;
                        }), Clock.systemUTC());
        var budget = authority.requireRegistration(catalog, session(state), KEY, LOCATION, 7);
        assertThat(budget.workerId()).isEqualTo(second.workerId());
        assertThat(budget.workerIdentity()).isEqualTo(second.workerExecutionIdentity());
        assertThat(budget.deadlineEpochMs()).isEqualTo(state.journalGrant().expiresAt().toEpochMilli());
        assertThat(budget.bytes()).isEqualTo(BUDGET);
        assertThat(observed).containsExactly("first", "second", "second");
        budget.owner().requireCurrent().run();
        int beforeLocal = fenceChecks.get();
        budget.owner().requireLocal().run();
        assertThat(fenceChecks.get()).isEqualTo(beforeLocal);
        var retirementOwner = authority.requireUnregister(catalog, session(retirement), new ExternalSourceRegistration(
                KEY, "fixture-registration", LOCATION, 7, new byte[32], new byte[32], new byte[] {1},
                catalog.revision()));
        assertThat(retirementOwner.anchor()).isEqualTo(retirement.journalGrant());
        retirementOwner.requireLocal().run();
        assertThat(catalogChecks.get()).isGreaterThanOrEqualTo(5);
        assertThat(fenceChecks.get()).isEqualTo(catalogChecks.get());
    }

    private static QueryStateMachine query(String id, String sql) {
        var state = new QueryStateMachine(false, "writer");
        state.setTenantId(KEY.tenant());
        state.bindSql(sql);
        state.retainJournalOwnership();
        var now = Instant.now();
        state.bindJournalGrant(new ExecutionAnchor(id, "coordinator", "incarnation", 1, now, now.plusSeconds(60)));
        state.bindConnectorAuthority(new ConnectorQueryAuthority() {
            @Override public String queryId() { return id; }
            @Override public boolean isClosed() { return false; }
            @Override public void requireDrained() { }
            @Override public ConnectorQueryOperation enterOperation() { return () -> { }; }
        });
        return state;
    }

    private static ConnectorSession session(QueryStateMachine state) {
        return new ConnectorSession() {
            @Override public String getUser() { return state.getAuditPrincipal(); }
            @Override public Optional<String> getCatalog() { return Optional.of("lake"); }
            @Override public Optional<String> getSchema() { return Optional.of("db"); }
            @Override public Map<String, String> getProperties() { return Map.of("tenant_id", KEY.tenant()); }
            @Override public Optional<ConnectorQueryAuthority> getQueryAuthority() {
                return Optional.of(state.connectorAuthority());
            }
        };
    }
}
