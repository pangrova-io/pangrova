package org.pangrova.coordinator.metadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;

import org.pangrova.protocol.catalog.LanceOrdinaryPreparationRequest;
import org.pangrova.protocol.v2.PrepareDistributedWriteResult;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;

import java.net.URI;

/**
 * Test-scoped only. A denied request cannot execute an SDK mutation; no alternate Worker or signing
 * material is accepted.
 */
public final class IssuedDatasetPrepareFault {
    private IssuedDatasetPrepareFault() {}

    public static void rejectMissingOwner(
            OrdinaryPublicationDispatch dispatch, NativeDatasetControlClient client) {
        var request = dispatch.issuedRequest();
        var original = LanceOrdinaryPreparationRequest.from(request);
        var issued = dispatch.invocation();
        assertThat(original.digest()).isEqualTo(issued.requestSha256());
        assertThat(original.invocationId()).isEqualTo(issued.invocationId());
        assertThat(request.getExecutionOwner().getFencingToken()).isPositive();
        var invalid = request.toBuilder().clearExecutionOwner().build();
        assertThat(invalid.toBuilder().setExecutionOwner(request.getExecutionOwner()).build())
                .isEqualTo(request);
        // Real authenticated HTTP call: must reach the enrolled Worker's control/owner validation.
        assertThatThrownBy(
                        () ->
                                client.call(
                                        URI.create(issued.workerEndpoint()),
                                        WorkerNativeDatasetControl.command(
                                                RuntimeCommandType
                                                        .RUNTIME_COMMAND_TYPE_PREPARE_DISTRIBUTED_WRITE,
                                                invalid),
                                        request.getDeadlineEpochMs()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("HTTP 400")
                .hasMessageContaining("INVALID_METADATA_CONTROL")
                .hasMessageContaining("ownerId must not be blank");
    }

    public static void unsealedMalformedReply(OrdinaryPublicationDispatch dispatch) {
        var original = dispatch.invocation();
        var response =
                RuntimeCommandResponse.newBuilder()
                        .setSuccess(true)
                        .setPayload(
                                Any.newBuilder()
                                        .setTypeUrl(
                                                Any.pack(
                                                                PrepareDistributedWriteResult
                                                                        .getDefaultInstance())
                                                        .getTypeUrl())
                                        .setValue(ByteString.copyFrom(new byte[] {(byte) 0x80})))
                        .build();
        // Failure is observed by the same production marker parser at the issued/pre-commit cut.
        OrdinaryPublicationDispatch.requireMarker(
                response, original.fingerprint(), original.invocationId());
    }
}
