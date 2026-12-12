package org.pangrova.testing.testkit.function;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;

import static org.assertj.core.api.Assertions.assertThat;

class ActualNativeCatalogueTest {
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
