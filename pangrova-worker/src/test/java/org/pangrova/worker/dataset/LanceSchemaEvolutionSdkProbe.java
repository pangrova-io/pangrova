package org.pangrova.worker.dataset;

import com.google.protobuf.Any;
import com.google.protobuf.Message;
import org.pangrova.protocol.catalog.NativeDatasetMutationCodec;
import org.pangrova.protocol.catalog.NativeRetainedManifestScan;
import org.pangrova.protocol.catalog.NativeSchemaMutationObservationCodec;
import org.pangrova.protocol.v2.DatasetScanPartitionsRequest;
import org.pangrova.protocol.descriptor.CanonicalProtocolIdentity;
import org.pangrova.protocol.v2.ObjectStoreExecutionBinding;
import org.pangrova.protocol.v2.ObserveSchemaMutationRequest;
import org.pangrova.protocol.v2.ObserveSchemaMutationResult;
import org.pangrova.protocol.v2.PrepareSchemaEvolutionResult;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;
import org.pangrova.protocol.v2.RuntimeInitConfig;
import org.pangrova.worker.jni.NativeCapabilityLoader;
import org.pangrova.worker.jni.NativeRuntime;
import org.pangrova.worker.memory.NativeMemoryCoordinator;
import org.pangrova.worker.resource.memory.MemoryArbitrator;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

/** Runs against the official SDK's live, isolated, versioned MinIO schema fixture in a fresh JVM. */
public final class LanceSchemaEvolutionSdkProbe {
    private static final long MEMORY_BYTES = 256L << 20;

    private LanceSchemaEvolutionSdkProbe() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 1) throw new IllegalArgumentException("Expected the live SDK schema fixture directory");
        Path directory = Path.of(args[0]);
        var binding = ObjectStoreExecutionBinding.parseFrom(Files.readAllBytes(directory.resolve("binding.pb")));
        var config = RuntimeInitConfig.newBuilder().setMaxMemoryBytes(MEMORY_BYTES).setIoThreadCount(2).build();
        NativeRuntime.initNativeRuntime(config.toByteArray(),
                new NativeMemoryCoordinator(MEMORY_BYTES, new MemoryArbitrator(MEMORY_BYTES, 0)));
        try {
            NativeCapabilityLoader.finalizeStartup();
            for (int version : new int[]{2, 3, 4}) verify(directory, version, binding);
        } finally {
            NativeRuntime.shutdownNativeRuntime();
            NativeRuntime.finalizeNativeProcess();
        }
    }

    private static void verify(Path directory, int version, ObjectStoreExecutionBinding binding) throws Exception {
        String prefix = "observe-" + version;
        var request = ObserveSchemaMutationRequest.parseFrom(
                Files.readAllBytes(directory.resolve(prefix + "-request.pb")));
        var expected = ObserveSchemaMutationResult.parseFrom(
                Files.readAllBytes(directory.resolve(prefix + "-result.pb")));
        var preparation = request.getPreparation();
        NativeDatasetMutationCodec.requireRequest(preparation);
        var source = preparation.getSource();
        var scan = DatasetScanPartitionsRequest.newBuilder().setCatalog(preparation.getCatalog())
                .setSecurity(preparation.getSecurity()).setDatasetUri(preparation.getDatasetUri())
                .setVersion(preparation.getVersion()).setAcceptedSnapshot(source.getAcceptedSnapshot())
                .setPhysicalSchemaSha256(source.getAcceptedSnapshot().getPhysicalSchemaSha256())
                .setDeadlineEpochMs(preparation.getDeadlineEpochMs()).setPageSize(1).setIncludeOriginalFields(true)
                .setRetainedManifest(source.getExactReceipts().getManifest())
                .setMetadataBudgetBytes(source.getMetadataBudgetBytes()).build();
        var observed = NativeRetainedManifestScan.observation(scan,
                call(RuntimeCommandType.RUNTIME_COMMAND_TYPE_DATASET_SCAN_PARTITIONS, scan, binding));
        var schema = observed.schema().orElseThrow();
        assertThat(schema.fields()).containsExactlyElementsOf(expected.getBase().getFieldsList().stream()
                .filter(field -> field.getParentFieldId() == -1)
                .map(field -> new org.pangrova.connector.api.metadata.NativeDatasetOriginalField(
                        field.getFieldId(), field.getName())).toList());
        if (preparation.hasAddNullableField()) {
            assertThat(schema.nextFieldId()).hasValue(preparation.getAddNullableField().getAllocatedFieldId());
        }
        var prepared = call(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_SCHEMA_EVOLUTION, preparation, binding)
                .getPayload().unpack(PrepareSchemaEvolutionResult.class);
        var candidate = NativeDatasetMutationCodec.requireCandidate(preparation, prepared);
        assertThat(candidate.getTransactionSha256()).isEqualTo(request.getCandidateTransaction().getContentSha256());
        assertThat(candidate.getCandidateManifestSha256()).isEqualTo(request.getCandidateManifest().getContentSha256());
        var result = call(RuntimeCommandType.RUNTIME_COMMAND_TYPE_OBSERVE_SCHEMA_MUTATION, request, binding)
                .getPayload().unpack(ObserveSchemaMutationResult.class);
        NativeSchemaMutationObservationCodec.requireResult(request, result);
        assertThat(result).isEqualTo(expected);
    }

    private static RuntimeCommandResponse call(RuntimeCommandType type, Message payload,
            ObjectStoreExecutionBinding binding) throws Exception {
        var command = RuntimeCommand.newBuilder().setProtocol(CanonicalProtocolIdentity.current()).setCommandType(type)
                .setPayload(Any.pack(payload)).addWorkerLocalStorageBindings(binding).build();
        var response = RuntimeCommandResponse.parseFrom(NativeRuntime.nativeCommand(0, command.toByteArray()));
        assertThat(response.getSuccess()).as("%s: %s", type, response.getError().getMessage()).isTrue();
        return response;
    }
}
