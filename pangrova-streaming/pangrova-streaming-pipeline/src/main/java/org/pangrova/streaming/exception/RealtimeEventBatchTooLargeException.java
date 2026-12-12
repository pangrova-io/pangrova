package org.pangrova.streaming.exception;

/** An Arrow fragment exhausts the staging grant for one realtime event batch. */
public final class RealtimeEventBatchTooLargeException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public RealtimeEventBatchTooLargeException() {
        super("Realtime event Arrow fragment exceeds the admitted staging budget");
    }
}
