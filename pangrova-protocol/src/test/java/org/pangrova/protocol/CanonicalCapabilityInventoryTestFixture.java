package org.pangrova.protocol;

import org.pangrova.protocol.capability.inventory.CapabilityInventoryCodec;
import org.pangrova.protocol.capability.inventory.CapturedCapabilityInventory;

import org.pangrova.protocol.v2.CapabilityInventory;

import java.io.IOException;
import java.util.Objects;

/** Complete inventory emitted by the actual Native catalogue exporter, raw and bound to this checkout. */
public final class CanonicalCapabilityInventoryTestFixture {

    private CanonicalCapabilityInventoryTestFixture() {}

    /** Capabilities exactly as Native exported them, with identities of the recorded checkout. */
    public static CapabilityInventory captured() {
        try (var input = Objects.requireNonNull(CanonicalCapabilityInventoryTestFixture.class
                .getResourceAsStream("/function-contracts/actual-native-catalogue.bin"),
                "Actual Native catalogue resource is required")) {
            return CapabilityInventory.parseFrom(input);
        } catch (IOException failure) {
            throw new IllegalStateException("Actual Native catalogue resource could not be read", failure);
        }
    }

    /** Recorded Native capabilities bound to the descriptor set compiled in this checkout. */
    public static CapabilityInventory inventory() {
        return CapturedCapabilityInventory.bind(captured());
    }

    public static String encodedInventory() {
        return CapabilityInventoryCodec.encode(inventory());
    }
}
