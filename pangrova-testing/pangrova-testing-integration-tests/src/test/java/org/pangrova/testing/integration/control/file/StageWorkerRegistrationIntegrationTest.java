package org.pangrova.testing.integration.control.file;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StagePreparationCapability;
import org.pangrova.common.enums.StagePublicationMode;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.coordination.api.heartbeat.HeartbeatSnapshot;
import org.pangrova.coordination.api.membership.WorkerSnapshot;
import org.pangrova.persistence.coordination.api.membership.WorkerRegistry;
import org.pangrova.persistence.coordination.memory.membership.InMemoryWorkerRegistry;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.testing.integration.e2e.CanonicalWorkerInventory;

import java.util.List;
import java.util.Set;
import java.util.UUID;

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
            StagePublicationMode.EXACT_VERSIONED, Sha256Digests.sha256Hex("exact-root"), 64,
            Set.of("application/octet-stream", "image/png"));
    private static final StagePreparationCapability GOVERNED = new StagePreparationCapability(
            StagePublicationMode.GOVERNED_CONTENT, Sha256Digests.sha256Hex("governed-root"), 128,
            Set.of("image/jpeg"));

    @Test
    void stageCapabilityJsonIsTypedAndPortAloneNeverPromisesManagedPreparation() throws Exception {
        var mapper = JsonMapperFactory.create();
        var decoded = mapper.readValue(mapper.writeValueAsBytes(EXACT), StagePreparationCapability.class);
        assertThat(decoded).isEqualTo(EXACT);
        assertThat(decoded.matches(StagePublicationMode.EXACT_VERSIONED, EXACT.backendSha256())).isTrue();
        assertThat(decoded.matches(StagePublicationMode.GOVERNED_CONTENT, EXACT.backendSha256())).isFalse();
        assertThat(decoded.matches(StagePublicationMode.EXACT_VERSIONED, GOVERNED.backendSha256())).isFalse();
        assertThat(decoded.supportsSource(64, "image/png")).isTrue();
        assertThat(decoded.supportsSource(0, "image/png")).isTrue();
        assertThat(decoded.supportsSource(65, "image/png")).isFalse();
        assertThat(decoded.supportsSource(1, "image/jpeg")).isFalse();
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
    void stagePolicyCannotChangeWithinOneWorkerProcess() {
        exercise(new InMemoryWorkerRegistry());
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
        var resized = new StagePreparationCapability(EXACT.mode(), EXACT.backendSha256(), 32, EXACT.allowedMimeTypes());
        var differentMime = new StagePreparationCapability(EXACT.mode(), EXACT.backendSha256(), EXACT.maxSourceBytes(),
                Set.of("image/png"));
        assertThat(registry.refreshRegistration(snapshot(process, resized))).isFalse();
        assertThat(registry.refreshRegistration(snapshot(process, differentMime))).isFalse();
        assertThatThrownBy(() -> registry.register(snapshot(process, resized))).isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> registry.register(snapshot(process, differentMime))).isInstanceOf(RuntimeException.class);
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

    /** Full registration/scheduler tests must consume the actual Native exporter content. */
    static CapabilityInventory actualNativeCatalogue() {
        var actual = CanonicalWorkerInventory.actual();
        CapabilityInventoryCodec.validate(actual);
        return actual;
    }
}
