package org.pangrova.testing.testkit.function;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers;
import org.pangrova.protocol.v2.SignatureArgument;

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
    void classifiesOnlyCanonicalCatalogueChangesWithoutMakingThemAcceptable(@TempDir Path directory)
            throws Exception {
        var expected = ActualNativeCatalogue.inventory();
        var file = directory.resolve("actual.bin");
        assertThatThrownBy(() -> ActualNativeCatalogue.mismatch(file, true)).isInstanceOf(IOException.class);
        Files.write(file, expected.toByteArray());
        assertThat(ActualNativeCatalogue.mismatch(file, true)).isNull();
        var modified = expected.toBuilder().setFunctionCatalog(expected.getFunctionCatalog().toBuilder()
                .setImplementationBuildId("mismatching-catalogue")).build();
        Files.write(file, modified.toByteArray());
        assertThat(ActualNativeCatalogue.mismatch(file, true)).contains("byte offset");
        assertThatThrownBy(() -> ActualNativeCatalogue.main(new String[]{file.toString()}))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("byte offset");
        Files.write(file, modified.toBuilder().clearProtocol().build().toByteArray());
        assertThatThrownBy(() -> ActualNativeCatalogue.mismatch(file, true)).isInstanceOf(IllegalStateException.class);
        Files.write(file, modified.toBuilder().clearFunctionCatalog().build().toByteArray());
        assertThatThrownBy(() -> ActualNativeCatalogue.mismatch(file, true)).isInstanceOf(IllegalStateException.class);
        Files.write(file, new byte[]{(byte) 0xff});
        assertThatThrownBy(() -> ActualNativeCatalogue.mismatch(file, true)).isInstanceOf(IOException.class);
        Files.write(file, new byte[4 * 1024 * 1024 + 1]);
        assertThatThrownBy(() -> ActualNativeCatalogue.mismatch(file, true)).isInstanceOf(IllegalStateException.class);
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

    @Test
    void retainsCurrentMultiInputAndGeneratedValuesContracts() {
        var inventory = ActualNativeCatalogue.inventory();
        assertThat(inventory.getSupportedSubstraitRelTypesList()).contains("ExtensionMultiRel");
        var generatedValues = inventory.getCapabilitiesList().stream()
                .filter(descriptor -> descriptor.getRef().getCapabilityId()
                        .equals(BuiltInCapabilityIdentifiers.GENERATED_VALUES_ARTIFACT_BUILD_ID))
                .findFirst().orElseThrow();
        assertThat(generatedValues.getRef()).isEqualTo(BuiltInCapabilityCatalog.generatedValuesArtifactBuildPlanRef()
                .toBuilder().setImplementationBuildId(BuiltInCapabilityIdentifiers.NATIVE_BUILD_ID).build());
        assertThat(generatedValues.getSupportedArtifactFormatsList())
                .containsExactly(BuiltInCapabilityCatalog.generatedValuesArtifactFormat());
        assertThat(generatedValues.getArgumentsList()).extracting(SignatureArgument::getName)
                .containsExactly("row_position", "generated_value", "model_input");
        assertThat(generatedValues.getArgumentsList()).extracting(argument -> argument.getType().getCanonicalSql())
                .containsExactly("BIGINT", "VECTOR<FLOAT>", "VARCHAR");
        assertThat(generatedValues.getArgumentsList()).allSatisfy(argument -> {
            assertThat(argument.getNullable()).isFalse();
            assertThat(argument.getVariadic()).isFalse();
        });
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
