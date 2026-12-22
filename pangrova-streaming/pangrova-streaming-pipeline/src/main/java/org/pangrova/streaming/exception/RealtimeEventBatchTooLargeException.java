package org.pangrova.streaming.exception;

import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;

/** An Arrow fragment exhausts the staging grant for one realtime event batch. */
public final class RealtimeEventBatchTooLargeException extends PangrovaException {
    private static final long serialVersionUID = 1L;

    public RealtimeEventBatchTooLargeException() {
        super(PangrovaErrorCode.STREAMING_CDC_QUOTA_EXCEEDED,
                "Realtime event Arrow fragment exceeds the admitted staging budget");
    }
}
