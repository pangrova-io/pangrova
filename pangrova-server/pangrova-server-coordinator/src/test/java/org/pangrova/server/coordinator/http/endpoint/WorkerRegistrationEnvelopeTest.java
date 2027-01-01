package org.pangrova.server.coordinator.http.endpoint;

import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;
import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.coordinator.worker.TestWorkerInfoBuilder;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkerRegistrationEnvelopeTest {

    @Test
    void acceptsCanonicalVersionAndInventory() {
        var request = new WorkerRegistrationRequest(
                "worker-2", "host-2", 8080, 9090, 0,
                2, null, List.of(), null, canonicalInventory(),
                TestWorkerInfoBuilder.executionIdentity("worker-2"));
        assertThat(request.protocolVersion()).isEqualTo(2);
        assertThat(request.capabilityInventory()).isEqualTo(canonicalInventory());
    }

    @Test
    void registrationEnvelopeRejectsLegacyVersion1() {
        assertThatThrownBy(() -> new WorkerRegistrationRequest(
                "worker-1", "host-1", 8080, 9090, 0,
                1, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-1")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("canonical v2");
    }

    @Test
    void register_missingCanonicalInventory_isRejected() {
        assertThatThrownBy(() -> new WorkerRegistrationRequest(
                "worker-no-inventory", "host-2", 8080, 9090, 0,
                2, null, List.of(), null, null,
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-no-inventory")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("capabilityInventory");
    }

    @Test
    void register_invalidVersion0_failsBeforeTransport() {
        assertThatThrownBy(() ->
                new WorkerRegistrationRequest(
                        "worker-3", "host-3", 8080, 9090, 0,
                        0, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-3")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("protocolVersion");
    }

    @Test
    void registrationEnvelopeRejectsFutureVersion() {
        assertThatThrownBy(() -> new WorkerRegistrationRequest(
                "worker-4", "host-4", 8080, 9090, 0,
                99, null, List.of(), null, canonicalInventory(),
                org.pangrova.coordinator.worker.TestWorkerInfoBuilder.executionIdentity("worker-4")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("canonical v2");
    }

    private static String canonicalInventory() {
        return CapabilityInventoryCodec.encode(TestWorkerInfoBuilder.canonicalInventory());
    }
}
