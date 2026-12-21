package org.pangrova.worker.dataset;

import com.google.protobuf.Any;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.ErrorClass;
import org.pangrova.protocol.v2.ExecutionError;
import org.pangrova.protocol.v2.RuntimeCommand;
import org.pangrova.protocol.v2.RuntimeCommandResponse;
import org.pangrova.protocol.v2.RuntimeCommandType;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

class NativeRealtimeEventControlTest {
    private static final RuntimeCommand COMMAND = RuntimeCommand.newBuilder()
            .setCommandType(RuntimeCommandType.RUNTIME_COMMAND_TYPE_PREPARE_REALTIME_EVENT_INITIALIZATION).build();

    @Test
    void reportsTheOperationAndClassWithoutDisclosingNativeDiagnostics() {
        var failure = ExecutionError.newBuilder().setFailedComponent("native-realtime-event-control")
                .setErrorClass(ErrorClass.ERROR_CLASS_INVALID_REQUEST)
                .setCode("private-provider-code").setMessage("private-provider-diagnostic");
        var response = RuntimeCommandResponse.newBuilder().setError(failure).build();
        assertThatThrownBy(() -> NativeRealtimeEventControl.response(COMMAND, response.toByteArray()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("PREPARE_REALTIME_EVENT_INITIALIZATION")
                .hasMessageContaining("ERROR_CLASS_INVALID_REQUEST")
                .hasMessageNotContaining("private-provider");
    }

    @Test
    void anAmbiguousSuccessCannotConfirmPublication() {
        var response = RuntimeCommandResponse.newBuilder().setSuccess(true)
                .setPayload(Any.pack(COMMAND)).setError(ExecutionError.getDefaultInstance()).build();
        assertThatThrownBy(() -> NativeRealtimeEventControl.response(COMMAND, response.toByteArray()))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("INVALID_RESPONSE");
    }
}
