package org.pangrova.connector.runtime.lifecycle;

import org.pangrova.connector.runtime.classloader.PluginClassLoader;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Objects;

/** Caller-owned streams whose operations retain the connector that opened them. */
final class ConnectorStreams {
    private ConnectorStreams() {
    }

    static InputStream input(PluginClassLoader loader, InputStream delegate) {
        return new ScopedInput(loader, delegate);
    }

    static OutputStream output(PluginClassLoader loader, OutputStream delegate) {
        return new ScopedOutput(loader, delegate);
    }

    @FunctionalInterface
    private interface IoSupplier<T> {
        T get() throws IOException;
    }

    @FunctionalInterface
    private interface IoAction {
        void run() throws IOException;
    }

    private static <T> T io(PluginClassLoader loader, IoSupplier<T> call) throws IOException {
        try {
            return loader.withContext(() -> {
                try {
                    return call.get();
                } catch (IOException failure) {
                    throw new IoFailure(failure);
                }
            });
        } catch (IoFailure failure) {
            throw (IOException) failure.getCause();
        }
    }

    private static void run(PluginClassLoader loader, IoAction call) throws IOException {
        io(loader, () -> {
            call.run();
            return null;
        });
    }

    private static final class ScopedInput extends InputStream {
        private final PluginClassLoader loader;
        private final InputStream delegate;

        ScopedInput(PluginClassLoader loader, InputStream delegate) {
            this.loader = Objects.requireNonNull(loader);
            this.delegate = Objects.requireNonNull(delegate);
        }

        @Override public int read() throws IOException { return io(loader, delegate::read); }
        @Override public int read(byte[] buffer) throws IOException { return io(loader, () -> delegate.read(buffer)); }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            return io(loader, () -> delegate.read(buffer, offset, length));
        }

        @Override public byte[] readAllBytes() throws IOException { return io(loader, delegate::readAllBytes); }
        @Override public byte[] readNBytes(int length) throws IOException {
            return io(loader, () -> delegate.readNBytes(length));
        }

        @Override
        public int readNBytes(byte[] buffer, int offset, int length) throws IOException {
            return io(loader, () -> delegate.readNBytes(buffer, offset, length));
        }

        @Override public long skip(long count) throws IOException { return io(loader, () -> delegate.skip(count)); }
        @Override public void skipNBytes(long length) throws IOException {
            run(loader, () -> delegate.skipNBytes(length));
        }

        @Override public int available() throws IOException { return io(loader, delegate::available); }

        @Override
        public void mark(int readLimit) {
            loader.withContext(() -> {
                delegate.mark(readLimit);
                return null;
            });
        }

        @Override public void reset() throws IOException { run(loader, delegate::reset); }
        @Override public boolean markSupported() { return loader.withContext(delegate::markSupported); }

        // InputStream.transferTo calls this stream's scoped read() and keeps the
        // output stream's caller context. No extra stream ownership is acquired.
        @Override public void close() throws IOException { run(loader, delegate::close); }
    }

    private static final class ScopedOutput extends OutputStream {
        private final PluginClassLoader loader;
        private final OutputStream delegate;

        ScopedOutput(PluginClassLoader loader, OutputStream delegate) {
            this.loader = Objects.requireNonNull(loader);
            this.delegate = Objects.requireNonNull(delegate);
        }

        @Override public void write(int value) throws IOException { run(loader, () -> delegate.write(value)); }
        @Override public void write(byte[] data) throws IOException { run(loader, () -> delegate.write(data)); }

        @Override
        public void write(byte[] data, int offset, int length) throws IOException {
            run(loader, () -> delegate.write(data, offset, length));
        }

        @Override public void flush() throws IOException { run(loader, delegate::flush); }
        @Override public void close() throws IOException { run(loader, delegate::close); }
    }

    private static final class IoFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        IoFailure(IOException cause) {
            super(cause);
        }
    }
}
