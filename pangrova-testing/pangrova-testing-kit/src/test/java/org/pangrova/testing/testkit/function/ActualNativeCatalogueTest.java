package org.pangrova.testing.testkit.function;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ActualNativeCatalogueTest {
    @Test
    void verifiesTheEntireExportWithoutRepairingItsProtocolIdentity(@TempDir Path directory) throws Exception {
        Path file = directory.resolve("actual-native-catalogue.bin");
        String[] args = {file.toString()};
        assertThatThrownBy(() -> ActualNativeCatalogue.main(args)).isInstanceOf(IOException.class);
        var expected = ActualNativeCatalogue.inventory();
        byte[] bytes = expected.toByteArray();
        Files.write(file, bytes);
        ActualNativeCatalogue.main(args);

        for (byte[] incorrect : new byte[][] {
                expected.toBuilder().setProtocol(expected.getProtocol().toBuilder()
                        .clearDescriptorSetSha256()).build().toByteArray(),
                expected.toBuilder().clearFunctionCatalog().build().toByteArray(),
                Arrays.copyOf(bytes, bytes.length - 1),
                Arrays.copyOf(bytes, bytes.length + 1),
                new byte[0]}) {
            Files.write(file, incorrect);
            assertThatThrownBy(() -> ActualNativeCatalogue.main(args))
                    .isInstanceOf(IllegalStateException.class).hasMessageContaining("byte offset");
        }
    }

    @Test
    void readsOriginalExporterBytesAndNeverSharesAMutableResult() {
        byte[] baseline = ActualNativeCatalogue.bytes();
        assertThat(baseline).isNotEmpty();
        baseline[0] ^= 1;
        assertThat(ActualNativeCatalogue.bytes()).isEqualTo(readResource());
    }

    @Test
    void servesTheCaptureFromThePublishedTestClasspathOnly() {
        assertThat(ActualNativeCatalogue.RESOURCE).isEqualTo("/function-contracts/actual-native-catalogue.bin");
        assertThat(ActualNativeCatalogue.bytes()).isEqualTo(readResource());
        assertThat(ActualNativeCatalogue.inventory().getCapabilitiesCount()).isPositive();
    }

    private static byte[] readResource() {
        try (InputStream in = ActualNativeCatalogueTest.class.getResourceAsStream(ActualNativeCatalogue.RESOURCE)) {
            assertThat(in).isNotNull();
            var out = new ByteArrayOutputStream();
            in.transferTo(out);
            return out.toByteArray();
        } catch (java.io.IOException failure) {
            throw new java.io.UncheckedIOException(failure);
        }
    }
}
