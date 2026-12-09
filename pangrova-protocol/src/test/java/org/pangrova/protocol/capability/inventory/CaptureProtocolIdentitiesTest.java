package org.pangrova.protocol.capability.inventory;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.CanonicalCapabilityInventoryTestFixture;
import org.pangrova.protocol.descriptor.CanonicalProtocolDescriptors;
import org.pangrova.protocol.function.catalog.FunctionCatalogContracts;
import org.pangrova.protocol.v2.CapabilityInventory;

import com.google.protobuf.ByteString;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CaptureProtocolIdentitiesTest {

    @Test
    void refreshesProtocolIdentitiesWithoutTouchingNativeEvidence() {
        CapabilityInventory capture = CanonicalCapabilityInventoryTestFixture.captured();
        CapabilityInventory bound = CaptureProtocolIdentities.refresh(capture);

        assertThat(bound.getProtocol().getDescriptorSetSha256().toByteArray())
                .isEqualTo(CanonicalProtocolDescriptors.sha256());
        assertThat(bound.getFunctionCatalog().getCanonicalDescriptorSha256())
                .isEqualTo(bound.getProtocol().getDescriptorSetSha256());
        assertThat(bound.getCapabilitiesList()).isEqualTo(capture.getCapabilitiesList());
        assertThat(bound.getFunctionsList()).isEqualTo(capture.getFunctionsList());
        assertThat(bound.getModelsList()).isEqualTo(capture.getModelsList());
        assertThat(bound.getNativeEngineVersion()).isEqualTo(capture.getNativeEngineVersion());
        assertThat(bound.getFunctionCatalog().getRegisteredFunctionsList())
                .isEqualTo(capture.getFunctionCatalog().getRegisteredFunctionsList());
        FunctionCatalogContracts.validate(bound);
        assertThat(CapabilityInventoryCodec.decode(CapabilityInventoryCodec.encode(bound))).isEqualTo(bound);
    }

    @Test
    void repairsACaptureWhoseRecordedIdentitiesDriftedFromThisCheckout() {
        CapabilityInventory drifted = staleIdentity(CanonicalCapabilityInventoryTestFixture.captured());
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(drifted))
                .isInstanceOf(IllegalArgumentException.class);

        CapabilityInventory repaired = CaptureProtocolIdentities.refresh(drifted);

        assertThat(repaired).isEqualTo(CanonicalCapabilityInventoryTestFixture.inventory());
        FunctionCatalogContracts.validate(repaired);
        assertThat(repaired.getFunctionCatalog().getRegisteredFunctionsCount())
                .isEqualTo(drifted.getFunctionCatalog().getRegisteredFunctionsCount());
    }

    @Test
    void refreshingAnAlreadyCurrentCaptureChangesNothing() {
        CapabilityInventory bound = CaptureProtocolIdentities.refresh(
                CanonicalCapabilityInventoryTestFixture.captured());
        assertThat(CaptureProtocolIdentities.refresh(bound)).isEqualTo(bound);
    }

    @Test
    void aLiveRegistrationCarryingAForeignIdentityStaysRejected() {
        CapabilityInventory foreign = CanonicalCapabilityInventoryTestFixture.inventory().toBuilder()
                .setProtocol(CanonicalCapabilityInventoryTestFixture.inventory().getProtocol().toBuilder()
                        .setDescriptorSetSha256(ByteString.copyFrom(new byte[32])))
                .build();

        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(foreign))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("canonical descriptor set");
    }

    private static CapabilityInventory staleIdentity(CapabilityInventory capture) {
        ByteString zeroes = ByteString.copyFrom(new byte[32]);
        return capture.toBuilder()
                .setProtocol(capture.getProtocol().toBuilder().setDescriptorSetSha256(zeroes))
                .setFunctionCatalog(capture.getFunctionCatalog().toBuilder()
                        .setCanonicalDescriptorSha256(zeroes)
                        .setBindingDeclarationSha256(zeroes)
                        .setExecutionSelectionSha256(zeroes)
                        .setManifestSha256(zeroes))
                .build();
    }
}
