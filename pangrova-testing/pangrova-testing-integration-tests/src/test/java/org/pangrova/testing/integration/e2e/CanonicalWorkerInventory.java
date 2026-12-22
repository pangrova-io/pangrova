package org.pangrova.testing.integration.e2e;

import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.capability.inventory.CapturedCapabilityInventory;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.io.IOException;
import java.util.Objects;

/** Complete Native-exported inventory for registry tests without an executing Worker. */
public final class CanonicalWorkerInventory {

    private CanonicalWorkerInventory() {}

    /** Recorded Native capabilities bound to the descriptor set compiled in this checkout. */
    public static CapabilityInventory actual() {
        try (var input = Objects.requireNonNull(CanonicalWorkerInventory.class
                .getResourceAsStream("/function-contracts/actual-native-catalogue.bin"),
                "Actual Native catalogue resource is required")) {
            return CapturedCapabilityInventory.bind(CapabilityInventory.parseFrom(input));
        } catch (IOException failure) {
            throw new IllegalStateException("Actual Native catalogue resource could not be read", failure);
        }
    }

    public static String encodedActual() {
        return CapabilityInventoryCodec.encode(actual());
    }
}
