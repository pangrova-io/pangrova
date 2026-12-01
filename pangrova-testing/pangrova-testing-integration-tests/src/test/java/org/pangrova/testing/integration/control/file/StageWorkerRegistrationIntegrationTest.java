package org.pangrova.testing.integration.control.file;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.common.file.StagePublicationMode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordination.api.heartbeat.HeartbeatSnapshot;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.persistence.coordination.postgresql.membership.JdbcWorkerRegistry;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;
import org.pangrova.testing.testkit.postgres.SharedPostgres;

import java.util.List;
import java.util.UUID;
import javax.sql.DataSource;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Ordinary Java Stage membership integrity; no Native execution capability is asserted. */
class StageWorkerRegistrationIntegrationTest {
    // Existing ordinary registry fixture is stored as opaque bytes only. It is not a Native
    // registration/capability advertisement and is never decoded or used by the scheduler.
    private static final String REGISTRY_ONLY_INVENTORY =
            "CjIIAhogRdVbleB2e7KyN0ENsyhXMAxZ2xaezSU0lUC4Od3Gd8giDGFpLW5hdGl2ZS1y"
                    + "MigBMhZtZXRhZGF0YS1yZWdpc3RyeS10ZXN0";
    private static final StagePreparationCapability EXACT = new StagePreparationCapability(
            StagePublicationMode.EXACT_VERSIONED, Sha256Digests.sha256Hex("exact-root"));
    private static final StagePreparationCapability GOVERNED = new StagePreparationCapability(
            StagePublicationMode.GOVERNED_CONTENT, Sha256Digests.sha256Hex("governed-root"));

    @Test
    void stageCapabilityJsonIsTypedAndPortAloneNeverPromisesManagedPreparation() throws Exception {
        var mapper = JsonMapperFactory.create();
        var decoded = mapper.readValue(mapper.writeValueAsBytes(EXACT), StagePreparationCapability.class);
        assertThat(decoded).isEqualTo(EXACT);
        assertThat(decoded.matches(StagePublicationMode.EXACT_VERSIONED, EXACT.backendSha256())).isTrue();
        assertThat(decoded.matches(StagePublicationMode.GOVERNED_CONTENT, EXACT.backendSha256())).isFalse();
        assertThat(decoded.matches(StagePublicationMode.EXACT_VERSIONED, GOVERNED.backendSha256())).isFalse();
        assertThat(snapshot(identity(), null).stagePreparation()).isNull();
        // Port validation precedes the existing independent Native catalogue validation.
        assertThatThrownBy(() -> new WorkerRegistrationRequest("stage", "worker.test", 8080, 9090, 9191, 2,
                null, List.of(), null, REGISTRY_ONLY_INVENTORY, 0, identity(), null, false, EXACT))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("private COPY listener");
    }

    @Test
    void fullRegistrationUsesTheUnmodifiedCurrentNativeCatalogue() throws Exception {
        var identity = identity();
        var mapper = JsonMapperFactory.create();
        var exact = registration(identity, 9443, EXACT);
        byte[] encoded = mapper.writeValueAsBytes(exact);
        var decoded = mapper.readValue(encoded, WorkerRegistrationRequest.class);
        assertThat(decoded).isEqualTo(exact);
        assertThat(mapper.readTree(encoded).get("stage_preparation").get("mode").asText())
                .isEqualTo("EXACT_VERSIONED");
        assertThat(registration(identity, 9443, null).stagePreparation()).isNull();
    }

    @Test
    void durableWorkerStageCapabilityCannotChangeWithinTheSameProcess() throws Exception {
        exercise(new JdbcWorkerRegistry(MigratedPostgres.create()));
    }

    @Test
    void inMemoryRegistryHasTheSameOrdinaryWorkerLifecycle() {
        exercise(new InMemoryWorkerRegistry());
    }

    @Test
    void upgradeRetainsExistingWorkerWithoutInferringCapabilityAndRequiresNewIncarnation() throws Exception {
        DataSource db = SharedPostgres.isolatedDataSource();
        var preceding = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("219").load();
        preceding.migrate();
        assertThat(preceding.info().current().getVersion().getVersion()).isEqualTo("219");
        var identity = identity();
        long now = System.currentTimeMillis();
        // Existing port-only registration contains no Stage capability or inferred managed provider authority.
        try (var connection = db.getConnection(); var insert = connection.prepareStatement("""
                INSERT INTO worker_registry(worker_id,host,http_port,transport_port,protocol_version,
                    capability_inventory_proto,copy_task_tls_port,admission_domain_id,incarnation_id,
                    last_heartbeat_ms,registered_at_ms)
                VALUES('stage','worker.test',8080,9090,2,?,9443,?,?,?,?)
                """)) {
            insert.setString(1, REGISTRY_ONLY_INVENTORY);
            insert.setString(2, identity.admissionDomainId());
            insert.setString(3, identity.incarnationId());
            insert.setLong(4, now);
            insert.setLong(5, now);
            insert.executeUpdate();
        }
        var migration = Flyway.configure().dataSource(db).locations("classpath:db/migration").target("220").load();
        assertThat(migration.migrate().migrationsExecuted).isOne();
        migration.validate();
        assertThat(migration.migrate().migrationsExecuted).isZero();
        var current = Flyway.configure().dataSource(db).locations("classpath:db/migration").load();
        current.migrate();
        current.validate();
        assertThat(current.migrate().migrationsExecuted).isZero();
        var registry = new JdbcWorkerRegistry(db);
        assertThat(registry.getWorker("stage").orElseThrow().stagePreparation()).isNull();
        assertThat(registry.refreshRegistration(snapshot(identity, EXACT))).isFalse();
        var replacement = identity();
        registry.register(snapshot(replacement, EXACT));
        assertThat(registry.getWorker("stage").orElseThrow().stagePreparation()).isEqualTo(EXACT);
    }

    private static void exercise(WorkerRegistry registry) {
        var process = identity();
        var exact = snapshot(process, EXACT);
        registry.register(exact);
        assertThat(registry.getWorker("stage").orElseThrow().stagePreparation()).isEqualTo(EXACT);
        var metrics = new HeartbeatSnapshot("HIGH", 0.4, 2, 4096, null);
        assertThat(registry.heartbeat(exact.registrationIdentity(), metrics).orElseThrow().stagePreparation())
                .isEqualTo(EXACT);
        assertThat(registry.refreshRegistration(exact)).isTrue();
        assertThat(registry.refreshRegistration(snapshot(process, GOVERNED))).isFalse();
        assertThat(registry.refreshRegistration(snapshot(process, null))).isFalse();
        assertThatThrownBy(() -> registry.register(snapshot(process, GOVERNED))).isInstanceOf(RuntimeException.class);
        assertThat(registry.getWorker("stage").orElseThrow().stagePreparation()).isEqualTo(EXACT);
        var replacement = snapshot(identity(), GOVERNED);
        registry.register(replacement);
        assertThat(registry.heartbeat(exact.registrationIdentity(), metrics)).isEmpty();
        assertThat(registry.refreshRegistration(exact)).isFalse();
        assertThat(registry.getWorker("stage").orElseThrow().stagePreparation()).isEqualTo(GOVERNED);
    }

    private static WorkerExecutionIdentity identity() {
        return new WorkerExecutionIdentity(UUID.randomUUID().toString(), UUID.randomUUID().toString());
    }

    private static WorkerRegistrationRequest registration(WorkerExecutionIdentity identity, int port,
            StagePreparationCapability stage) {
        return new WorkerRegistrationRequest("stage", "worker.test", 8080, 9090, 9191, 2,
                null, List.of(), null, CapabilityInventoryCodec.encode(actualNativeCatalogue()), port,
                identity, null, false, stage);
    }

    private static WorkerSnapshot snapshot(WorkerExecutionIdentity identity, StagePreparationCapability stage) {
        long now = System.currentTimeMillis();
        return new WorkerSnapshot("stage", "worker.test", 8080, 9090, 2, null, List.of(), "NONE",
                0, 0, 4096, now, now, 9191, null, REGISTRY_ONLY_INVENTORY,
                9443, identity.admissionDomainId(), identity.incarnationId(), null, false, stage);
    }

    /** Full registration/scheduler tests must consume the unmodified actual Native exporter resource. */
    static CapabilityInventory actualNativeCatalogue() {
        try (var input = java.util.Objects.requireNonNull(StageWorkerRegistrationIntegrationTest.class
                .getResourceAsStream("/function-contracts/actual-native-catalogue.bin"))) {
            var actual = CapabilityInventory.parseFrom(input);
            CapabilityInventoryCodec.validate(actual);
            return actual;
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("Actual Native catalogue resource could not be read", failure);
        }
    }
}
