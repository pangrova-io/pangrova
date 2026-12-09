package org.pangrova.testing.testkit.function;

import org.pangrova.protocol.capability.inventory.CapturedInventoryBinding;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.testing.testkit.TestProjectPaths;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;

/** Reads the sole actual exporter artifact for checkout-local contract tests. */
public final class ActualNativeCatalogue {
    private ActualNativeCatalogue() {}

    /** Returns all original bytes; unavailable artifacts fail rather than inventing an empty catalogue. */
    public static byte[] bytes() {
        var artifact = TestProjectPaths.findProjectRoot().resolve(
                "pangrova-protocol/src/test/resources/function-contracts/actual-native-catalogue.bin");
        if (!Files.isRegularFile(artifact)) {
            throw new IllegalStateException("Actual Native catalogue exporter artifact is required: " + artifact);
        }
        try {
            byte[] bytes = Files.readAllBytes(artifact);
            if (bytes.length == 0) {
                throw new IllegalStateException("Actual Native catalogue exporter artifact is empty");
            }
            return bytes;
        } catch (IOException failure) {
            throw new UncheckedIOException("Actual Native catalogue exporter artifact could not be read", failure);
        }
    }

    /**
     * Returns the recorded Native capabilities bound to this checkout's protocol identities.
     *
     * <p>Registry, scheduling and transport tests need a complete valid inventory, not a claim about
     * which protocol revision exported it. The packaged startup handshake remains the only place that
     * asserts Native and JVM agree.</p>
     */
    public static CapabilityInventory inventory() {
        try {
            return CapturedInventoryBinding.bind(CapabilityInventory.parseFrom(bytes()));
        } catch (IOException failure) {
            throw new UncheckedIOException("Actual Native catalogue artifact is malformed", failure);
        }
    }
}
