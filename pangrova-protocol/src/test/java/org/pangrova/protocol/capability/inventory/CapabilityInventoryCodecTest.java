package org.pangrova.protocol.capability.inventory;

import org.pangrova.protocol.CanonicalCapabilityInventoryTestFixture;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;

import org.pangrova.protocol.descriptor.CanonicalProtocolDescriptors;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.protocol.rest.worker.WorkerRegistrationRequest;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import java.util.List;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.pangrova.protocol.v2.ArtifactFormatRef;
import org.pangrova.protocol.v2.CapabilityDescriptor;
import org.pangrova.protocol.v2.CapabilityInventory;
import org.pangrova.protocol.v2.CapabilityKind;
import org.pangrova.protocol.v2.CapabilityRef;
import org.pangrova.protocol.v2.ExecutionMode;
import org.pangrova.protocol.v2.ExecutionPlacement;
import org.pangrova.protocol.v2.ProtocolVersion;
import org.pangrova.protocol.v2.ModelAvailability;
import org.pangrova.protocol.v2.ModelCapabilityContract;
import org.pangrova.protocol.v2.LogicalType;
import org.pangrova.protocol.v2.VersionedRef;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CapabilityInventoryCodecTest {

    @Test
    void actualExportedNativeInventoryAcceptsOnlyTheCurrentCandidateContractEpoch() {
        var actual = CanonicalCapabilityInventoryTestFixture.inventory();
        assertThat(actual.getCandidateSchemaVersion()).isEqualTo(2);
        assertThat(CapabilityInventoryCodec.decode(CapabilityInventoryCodec.encode(actual))).isEqualTo(actual);
        for (int invalid : new int[]{0, 1, 3}) {
            var drifted = actual.toBuilder().setCandidateSchemaVersion(invalid).build();
            assertThatThrownBy(() -> CapabilityInventoryCodec.encode(drifted))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("typed relation contract");
        }
    }

    @Test
    void encodedSizeLimitIsInclusiveAndIdenticalForAllProducerAndConsumerPaths() {
        var exact = inventorySized(3 * 1024 * 1024);
        String encoded = CapabilityInventoryCodec.encode(exact);
        assertThat(encoded).hasSize(4 * 1024 * 1024);
        assertThat(CapabilityInventoryCodec.decode(encoded)).isEqualTo(exact);

        var oversized = inventorySized(3 * 1024 * 1024 + 1);
        String oversizedEncoded = java.util.Base64.getEncoder().encodeToString(oversized.toByteArray());
        assertThat(oversizedEncoded).hasSize(4 * 1024 * 1024 + 4);
        assertThatThrownBy(() -> CapabilityInventoryCodec.validate(oversized))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("maximum encoded size");
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(oversized))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("maximum encoded size");
        assertThatThrownBy(() -> CapabilityInventoryCodec.decode(oversizedEncoded))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("maximum encoded size");
    }

    @Test
    void maximumCanonicalInventoryFitsTheRegistrationWireContract() throws Exception {
        String encoded = CapabilityInventoryCodec.encode(inventorySized(3 * 1024 * 1024));
        var request = new WorkerRegistrationRequest("worker-1", "localhost", 8080, 9090,
                0, 2, null, java.util.List.of(), null, encoded, new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity("00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"));
        var mapper = JsonMapperFactory.shared();
        request.requireBoundedMetadata(mapper);
        byte[] body = mapper.writeValueAsBytes(request);
        assertThat(body.length).isGreaterThan(1024 * 1024);
        assertThat(body.length).isLessThanOrEqualTo(
                WorkerRegistrationRequest.MAX_REGISTRATION_BODY_BYTES);
    }

    @Test
    void registrationMetadataCannotBorrowUnusedInventoryAllowance() {
        String encoded = CapabilityInventoryCodec.encode(baseInventory().build());
        var request = new WorkerRegistrationRequest("worker-1", "localhost", 8080, 9090,
                0, 2, "x".repeat(WorkerRegistrationRequest.MAX_METADATA_JSON_BYTES),
                java.util.List.of(), null, encoded, new org.pangrova.protocol.execution.identity.WorkerExecutionIdentity("00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002"));
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> request.requireBoundedMetadata(JsonMapperFactory.shared()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("metadata exceeds maximum");
    }

    private static CapabilityInventory inventorySized(int bytes) {
        var base = baseInventory().clearSupportedRelationTypeUrls().build();
        int length = bytes - base.getSerializedSize();
        CapabilityInventory inventory = base;
        for (int pass = 0; pass < 2; pass++) {
            inventory = base.toBuilder().addSupportedRelationTypeUrls("x".repeat(length)).build();
            length += bytes - inventory.getSerializedSize();
        }
        assertThat(inventory.getSerializedSize()).isEqualTo(bytes);
        return inventory;
    }

    @Test
    void losslesslyRoundTripsExactCapabilityAndArtifactIdentity() {
        CapabilityInventory inventory = baseInventory()
                .addCapabilities(validCapability())
                .build();

        CapabilityInventory decoded = CapabilityInventoryCodec.decode(
                CapabilityInventoryCodec.encode(inventory));

        assertThat(decoded).isEqualTo(inventory);
        assertThat(decoded.getCapabilities(0).getSupportedArtifactFormats(0)
                .getWriterBuildId()).isEqualTo("native-test");
    }

    @Test
    void materializationDoesNotRequireARetrievalCandidateSchemaOrLimit() {
        var materializer = validCapability().toBuilder()
                .setRef(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef().toBuilder()
                        .setImplementationBuildId("native-test"))
                .setKind(CapabilityKind.CAPABILITY_KIND_MATERIALIZER)
                .setLimits(org.pangrova.protocol.v2.CapabilityLimits.newBuilder()
                        .setMaxInputBytes(1_048_576).setMaxOutputBytes(1_048_576))
                .build();
        var inventory = baseInventory().clearCandidateSchemaVersion()
                .addCapabilities(materializer).build();

        assertThat(CapabilityInventoryCodec.decode(CapabilityInventoryCodec.encode(inventory)))
                .isEqualTo(inventory);
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(inventory.toBuilder()
                .clearSupportedRelationTypeUrls().build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("materializer capabilities are missing their typed relation contract");
    }

    @Test
    void configuredArtifactCacheCapacityRequiresExactReadinessAndSignedAccounting() throws Exception {
        var materializer = validCapability().toBuilder()
                .setRef(BuiltInCapabilityCatalog.generatedValuesOverlayPlanRef().toBuilder()
                        .setImplementationBuildId("native-test"))
                .setKind(CapabilityKind.CAPABILITY_KIND_MATERIALIZER)
                .setLimits(org.pangrova.protocol.v2.CapabilityLimits.newBuilder()
                        .setMaxInputBytes(1_048_576).setMaxOutputBytes(1_048_576))
                .build();
        // This targeted field contract is independent of the actual Native
        // golden inventory, which must be genuinely recaptured after descriptor changes.
        var inventory = CapabilityInventory.newBuilder().addCapabilities(materializer)
                .setImmutableArtifactCacheCapacityBytes(64L * 1024 * 1024).build();
        var roundTrip = CapabilityInventory.parseFrom(inventory.toByteArray());
        assertThat(roundTrip).isEqualTo(inventory);
        CapabilityInventoryCodec.validateImmutableArtifactCache(roundTrip);
        CapabilityInventoryCodec.validateImmutableArtifactCache(roundTrip.toBuilder()
                .clearImmutableArtifactCacheCapacityBytes().build());
        assertThatThrownBy(() -> CapabilityInventoryCodec.validateImmutableArtifactCache(inventory.toBuilder()
                .clearCapabilities().build())).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("overlay readiness");
        assertThatThrownBy(() -> CapabilityInventoryCodec.validateImmutableArtifactCache(inventory.toBuilder()
                .setImmutableArtifactCacheCapacityBytes(-1).build())).isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("signed accounting");
    }

    @ParameterizedTest
    @EnumSource(value = CapabilityKind.class, names = {"CAPABILITY_KIND_RETRIEVAL_SOURCE",
            "CAPABILITY_KIND_RETRIEVAL_MERGE", "CAPABILITY_KIND_RERANK"})
    void retrievalStillRequiresCandidateBoundsAndTheTypedRelationContract(CapabilityKind kind) {
        var descriptor = validCapability().toBuilder().setKind(kind)
                .setRequiredPrivilege(kind == CapabilityKind.CAPABILITY_KIND_RERANK
                        ? org.pangrova.protocol.constants.BuiltInCapabilityIdentifiers.AI_MODEL_USAGE_PRIVILEGE
                        : "CREATE INDEX")
                .build();
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(
                baseInventory().addCapabilities(descriptor).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("candidate bound");
        var bounded = descriptor.toBuilder().setLimits(org.pangrova.protocol.v2.CapabilityLimits.newBuilder()
                .setMaxCandidateRows(100)).build();
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(baseInventory()
                .clearCandidateSchemaVersion().clearSupportedRelationTypeUrls().addCapabilities(bounded).build()))
                .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("typed relation contract");
    }

    @Test
    void governedModelCapabilitiesMustDeclareTheModelUsagePrivilege() {
        for (CapabilityKind kind : List.of(CapabilityKind.CAPABILITY_KIND_MODEL_INVOCATION,
                CapabilityKind.CAPABILITY_KIND_RERANK)) {
            var undeclared = validCapability().toBuilder().setKind(kind)
                    .setRequiredPrivilege("CREATE INDEX").build();
            assertThatThrownBy(() -> CapabilityInventoryCodec.encode(
                    baseInventory().addCapabilities(undeclared).build()))
                    .as("%s must declare the privilege the Coordinator enforces", kind)
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("AI_MODEL_USAGE");
        }
    }

    @Test
    void rejectsDescriptorDriftAndMalformedBase64() {
        CapabilityInventory drift = baseInventory()
                .setProtocol(protocol().setDescriptorSetSha256(
                        ByteString.copyFrom(new byte[32])))
                .build();

        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(drift))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("canonical descriptor set");
        assertThatThrownBy(() -> CapabilityInventoryCodec.decode("not-base64%%%"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Base64");
    }

    @Test
    void rejectsIncompleteArtifactFormatAndDuplicateExactIdentity() {
        CapabilityDescriptor invalidFormat = validCapability().toBuilder()
                .clearSupportedArtifactFormats()
                .addSupportedArtifactFormats(ArtifactFormatRef.newBuilder()
                        .setFormatId("diskann"))
                .build();
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(
                baseInventory().addCapabilities(invalidFormat).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("artifact format identity");

        CapabilityDescriptor capability = validCapability();
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(
                baseInventory().addCapabilities(capability)
                        .addCapabilities(capability).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate capability identity");
    }

    @Test
    void modelAvailabilityMustReferenceAnExactAdvertisedCapability() {
        CapabilityDescriptor capability = validCapability();
        ModelAvailability model = ModelAvailability.newBuilder()
                .setModel(VersionedRef.newBuilder()
                        .setId("reranker")
                        .setVersion("v1")
                        .setSignatureSha256(ByteString.copyFrom(new byte[32])))
                .setLimits(org.pangrova.protocol.v2.CapabilityLimits.newBuilder()
                        .setMaxBatchItems(16)
                        .setMaxInputTokens(8_192)
                        .setMaxConcurrency(4)
                        .setMaxProviderItemsPerTask(1_024)
                                .setMaxProviderAttemptsPerTask(1_024)
                                .setMaxRequestBytes(1_048_576)
                                .setMaxResponseBytes(2_097_152))
                .addCapabilityContracts(modelContract(capability.getRef()))
                .build();
        CapabilityInventory inventory = baseInventory()
                .addCapabilities(capability)
                .addModels(model)
                .build();

        assertThat(CapabilityInventoryCodec.decode(
                CapabilityInventoryCodec.encode(inventory))).isEqualTo(inventory);
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(
                baseInventory().addModels(model).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("absent from the same inventory");

        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(
                inventory.toBuilder().setModels(0, model.toBuilder()
                        .setLimits(model.getLimits().toBuilder()
                                .clearMaxProviderItemsPerTask())).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("incomplete limits");

        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(
                inventory.toBuilder().setModels(0, model.toBuilder()
                        .addCapabilityContracts(modelContract(capability.getRef()))).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("duplicate capability");
    }

    @Test
    void modelCapabilityBindingMustBeAnIndependentDeploymentDigest() {
        CapabilityDescriptor capability = validCapability();
        ByteString modelSignature = ByteString.copyFrom(new byte[32]);
        ModelAvailability model = ModelAvailability.newBuilder()
                .setModel(VersionedRef.newBuilder()
                        .setId("reranker")
                        .setVersion("v1")
                        .setSignatureSha256(modelSignature))
                .setLimits(org.pangrova.protocol.v2.CapabilityLimits.newBuilder()
                        .setMaxBatchItems(16)
                        .setMaxInputTokens(8_192)
                        .setMaxConcurrency(4)
                        .setMaxProviderItemsPerTask(1_024)
                        .setMaxProviderAttemptsPerTask(1_024)
                        .setMaxRequestBytes(1_048_576)
                        .setMaxResponseBytes(2_097_152))
                .addCapabilityContracts(modelContract(capability.getRef()))
                .build();

        // A binding that repeats the public model signature proves nothing about
        // the serving deployment, so the inventory must refuse to schedule it.
        ModelAvailability echoed = model.toBuilder()
                .setCapabilityContracts(0, model.getCapabilityContracts(0).toBuilder()
                        .setBindingContractSha256(modelSignature))
                .build();
        assertThatThrownBy(() -> CapabilityInventoryCodec.encode(
                baseInventory().addCapabilities(capability).addModels(echoed).build()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("binding contract repeats the model signature");
    }

    private static CapabilityInventory.Builder baseInventory() {
        return CanonicalCapabilityInventoryTestFixture.inventory().toBuilder()
                .setProtocol(protocol())
                .clearCapabilities().clearModels();
    }

    private static ModelCapabilityContract modelContract(CapabilityRef capability) {
        return ModelCapabilityContract.newBuilder()
                .setCapability(capability)
                .setOutputType(LogicalType.newBuilder()
                        .setCanonicalSql("BIGINT")
                        .setSubstraitType(io.substrait.proto.Type.newBuilder()
                                .setI64(io.substrait.proto.Type.I64.newBuilder()
                                        .setNullability(io.substrait.proto.Type.Nullability
                                                .NULLABILITY_NULLABLE))))
                .setBindingContractSha256(ByteString.copyFromUtf8("b".repeat(32)))
                .build();
    }

    private static ProtocolVersion.Builder protocol() {
        return ProtocolVersion.newBuilder()
                .setMajor(2)
                .setMinor(0)
                .setDescriptorSetSha256(ByteString.copyFrom(
                        CanonicalProtocolDescriptors.sha256()))
                .setRolloutEpoch("test");
    }

    private static CapabilityDescriptor validCapability() {
        return CapabilityDescriptor.newBuilder()
                .setRef(CapabilityRef.newBuilder()
                        .setCapabilityId("pangrova.artifact.build.test")
                        .setSemanticVersion("1.0.0")
                        .setImplementationBuildId("native-test")
                        .setSignatureSha256(ByteString.copyFrom(new byte[32])))
                .setKind(CapabilityKind.CAPABILITY_KIND_BACKGROUND_SINK)
                .setPlacement(ExecutionPlacement.EXECUTION_PLACEMENT_NATIVE)
                .addExecutionModes(ExecutionMode.EXECUTION_MODE_BATCH)
                .setRequiredPrivilege("CREATE INDEX")
                .addSupportedArtifactFormats(ArtifactFormatRef.newBuilder()
                        .setFormatId("pangrova.test")
                        .setMajorVersion(1)
                        .setSchemaSha256(ByteString.copyFrom(new byte[32]))
                        .setWriterBuildId("native-test"))
                .build();
    }
}
