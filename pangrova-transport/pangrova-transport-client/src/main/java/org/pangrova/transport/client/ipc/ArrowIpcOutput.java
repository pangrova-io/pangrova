package org.pangrova.transport.client.ipc;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.WritableByteChannel;
import java.util.Objects;

/** Caller-owned IPC destination that the official Arrow writer may close independently. */
public final class ArrowIpcOutput {
    private ArrowIpcOutput() {}

    /** Borrow the destination without transferring its close or force responsibility. */
    public static WritableByteChannel borrow(WritableByteChannel destination) {
        return new BorrowedChannel(Objects.requireNonNull(destination, "Arrow IPC output"));
    }

    private record BorrowedChannel(WritableByteChannel delegate) implements WritableByteChannel {
        @Override
        public int write(ByteBuffer source) throws IOException {
            return delegate.write(source);
        }

        @Override
        public boolean isOpen() {
            return delegate.isOpen();
        }

        @Override
        public void close() {
            // The caller owns the destination. The Arrow stream must still be closed.
        }
    }
}
