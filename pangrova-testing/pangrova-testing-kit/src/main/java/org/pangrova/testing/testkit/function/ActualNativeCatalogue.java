package org.pangrova.testing.testkit.function;

import org.pangrova.protocol.capability.inventory.CapturedCapabilityInventory;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

/** Reads the sole actual exporter artifact published by the module that owns the inventory contract. */
public final class ActualNativeCatalogue {
    private static final Logger LOG = LoggerFactory.getLogger(ActualNativeCatalogue.class);

    /**
     * Classpath location of the recorded capture. It is shipped by the {@code native-capture} test jar of
     * {@code pangrova-protocol}, so consumers never reach into another module's source tree.
     */
    public static final String RESOURCE = "/function-contracts/actual-native-catalogue.bin";
    private static final int MAX_ARTIFACT_BYTES = 4 * 1024 * 1024;

    private ActualNativeCatalogue() {}

    static final int CATALOGUE_CONTENT_MISMATCH = 42;

    /** The CI flag classifies a narrow mismatch; every nonidentical export still fails the job. */
    public static void main(String[] args) throws IOException {
        if (args.length == 2 && "--ci-classify".equals(args[0])) {
            var diagnostic = mismatch(Path.of(args[1]), true);
            if (diagnostic != null) {
                LOG.error("event=native_catalogue_content_mismatch detail={}", diagnostic);
                System.exit(CATALOGUE_CONTENT_MISMATCH);
            }
            return;
        }
        if (args.length != 1) {
            throw new IllegalArgumentException("Expected one Native catalogue file");
        }
        mismatch(Path.of(args[0]), false);
    }

    /** Returns a diagnostic only for a well-formed catalogue change on the original protocol envelope. */
    static String mismatch(Path nativeExport, boolean classify) throws IOException {
        // Only the historical reference can be rebound. Preserve every byte of the live export.
        var expected = inventory();
        byte[] expectedBytes = expected.toByteArray();
        try (InputStream input = Files.newInputStream(nativeExport)) {
            byte[] live = input.readNBytes(classify ? MAX_ARTIFACT_BYTES + 1 : expectedBytes.length + 1);
            int offset = Arrays.mismatch(expectedBytes, live);
            if (offset < 0) {
                return null;
            }
            String message = "Native catalogue differs at byte offset " + offset
                    + " (expected " + expectedBytes.length + " bytes, read " + live.length + ")";
            if (classify && live.length > 0 && live.length <= MAX_ARTIFACT_BYTES) {
                var actual = CapabilityInventory.parseFrom(live);
                if (sameEnvelope(expected, actual) && !expected.getFunctionCatalog().equals(actual.getFunctionCatalog())
                        && Arrays.equals(actual.toByteArray(), live)) {
                    return message;
                }
            }
            throw new IllegalStateException(message);
        }
    }

    private static boolean sameEnvelope(CapabilityInventory expected, CapabilityInventory actual) {
        return actual.hasProtocol() && actual.hasFunctionCatalog()
                && expected.getFunctionCatalog().getSchemaVersion() == actual.getFunctionCatalog().getSchemaVersion()
                && actual.getFunctionCatalog().getRegisteredFunctionsCount() > 0
                && expected.toBuilder().clearFunctionCatalog().clearFunctions().build().equals(
                        actual.toBuilder().clearFunctionCatalog().clearFunctions().build());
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
