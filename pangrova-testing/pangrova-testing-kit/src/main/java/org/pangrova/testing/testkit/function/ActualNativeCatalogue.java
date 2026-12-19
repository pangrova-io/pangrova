package org.pangrova.testing.testkit.function;

import org.pangrova.protocol.capability.inventory.CapturedCapabilityInventory;
import org.pangrova.protocol.v2.CapabilityInventory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

/** Reads the sole actual exporter artifact published by the module that owns the inventory contract. */
public final class ActualNativeCatalogue {
    /**
     * Classpath location of the recorded capture. It is shipped by the {@code native-capture} test jar of
     * {@code pangrova-protocol}, so consumers never reach into another module's source tree.
     */
    public static final String RESOURCE = "/function-contracts/actual-native-catalogue.bin";
    private static final int MAX_ARTIFACT_BYTES = 4 * 1024 * 1024;

    private ActualNativeCatalogue() {}

    /** Verifies the original bytes from this platform's exporter using the prepared fixture classpath. */
    public static void main(String[] args) throws IOException {
        if (args.length != 1) {
            throw new IllegalArgumentException("Expected one Native catalogue file");
        }
        // Only the historical reference can be rebound. Preserve every byte of the live export.
        byte[] expected = inventory().toByteArray();
        try (InputStream input = Files.newInputStream(Path.of(args[0]))) {
            byte[] actual = input.readNBytes(expected.length + 1);
            int mismatch = Arrays.mismatch(expected, actual);
            if (mismatch >= 0) {
                throw new IllegalStateException("Native catalogue differs at byte offset " + mismatch
                        + " (expected " + expected.length + " bytes, read " + actual.length + ")");
            }
        }
    }

    /** Returns all original bytes; unavailable artifacts fail rather than inventing an empty catalogue. */
    public static byte[] bytes() {
        try (InputStream artifact = ActualNativeCatalogue.class.getResourceAsStream(RESOURCE)) {
            if (artifact == null) {
                throw new IllegalStateException("Actual Native catalogue exporter artifact is absent from the "
                        + "classpath; it is published by the pangrova-protocol native-capture test jar: " + RESOURCE);
            }
            var buffer = new ByteArrayOutputStream();
            byte[] chunk = new byte[64 * 1024];
            int read;
            while ((read = artifact.read(chunk)) >= 0) {
                buffer.write(chunk, 0, read);
                if (buffer.size() > MAX_ARTIFACT_BYTES) {
                    throw new IllegalStateException("Actual Native catalogue exporter artifact exceeds its size bound");
                }
            }
            byte[] bytes = buffer.toByteArray();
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
            return CapturedCapabilityInventory.bind(CapabilityInventory.parseFrom(bytes()));
        } catch (IOException failure) {
            throw new UncheckedIOException("Actual Native catalogue artifact is malformed", failure);
        }
    }
}
