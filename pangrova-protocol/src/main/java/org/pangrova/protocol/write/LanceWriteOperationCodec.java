package org.pangrova.protocol.write;

import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.protocol.v2.LanceWriteOperation;

/** The distributed Lance sink operation; row deletions use the independent control plane. */
public final class LanceWriteOperationCodec {
    private LanceWriteOperationCodec() {}

    /** Encode a connector-owned allocation without deriving protocol values from enum names. */
    public static LanceWriteOperation encode(NativeWriteOperation operation) {
        return switch (operation) {
            case CREATE -> LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE;
            case APPEND -> LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND;
            case OVERWRITE -> LanceWriteOperation.LANCE_WRITE_OPERATION_OVERWRITE;
            case UPDATE -> LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE;
            case MERGE -> LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE;
            case DELETE -> throw new IllegalArgumentException(
                    "Row deletion uses the control-plane path, not distributed write binding");
        };
    }

    /** Holds for the same supported transaction at dispatch, Worker admission and winner commit. */
    public static boolean matches(NativeWriteOperation operation, LanceWriteOperation received) {
        return operation != NativeWriteOperation.DELETE && encode(operation) == received;
    }
}
