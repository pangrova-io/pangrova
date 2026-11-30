package org.pangrova.transport.client;

/** Wire-message limit is independent of the decoded Arrow allocator's retained-buffer cap. */
final class ResultFlightLimits {
    // Matches Native CanonicalBatchStream's 256 MiB IPC ceiling; allow a small
    // envelope for FlightData protobuf/gRPC framing, not an unbounded network message.
    static final int MAXIMUM_MESSAGE_BYTES = 256 * 1024 * 1024 + 64 * 1024;

    private ResultFlightLimits() {}

    static int defaultMessageBytes(long allocatorLimitBytes) {
        if (allocatorLimitBytes <= 0) {
            throw new IllegalArgumentException("allocatorLimitBytes must be positive");
        }
        return (int) Math.min(allocatorLimitBytes, MAXIMUM_MESSAGE_BYTES);
    }

    static int checkedMessageBytes(long allocatorLimitBytes, int messageBytes) {
        if (messageBytes <= 0 || messageBytes > defaultMessageBytes(allocatorLimitBytes)) {
            throw new IllegalArgumentException("maxFlightMessageBytes must be positive and within the result limits");
        }
        return messageBytes;
    }
}
