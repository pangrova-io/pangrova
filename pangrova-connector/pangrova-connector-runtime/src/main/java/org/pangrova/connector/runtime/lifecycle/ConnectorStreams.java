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

    static InputStream input(PluginClassLoader loader, InputStream delegate, ConnectorCatalogLifetime.Resource owner) {
        return new ScopedInput(loader, delegate, owner);
    }

    static OutputStream output(PluginClassLoader loader, OutputStream delegate,
            ConnectorCatalogLifetime.Resource owner) {
        return new ScopedOutput(loader, delegate, owner);
    }

    @FunctionalInterface
    private interface IoSupplier<T> {
        T get() throws IOException;
    }

    @FunctionalInterface
    private interface IoAction {
        void run() throws IOException;
    }

    private static <T> T io(PluginClassLoader loader, ConnectorCatalogLifetime.Resource owner,
            boolean close, IoSupplier<T> call) throws IOException {
        if (!owner.enter(close)) return null;
        boolean success = false;
        try {
            T value = loader.withContext(() -> {
                try {
                    return call.get();
                } catch (IOException failure) {
                    throw new IoFailure(failure);
                }
            });
            success = true;
            return value;
        } catch (IoFailure failure) {
            throw (IOException) failure.getCause();
        } finally {
            owner.exit(close, success);
        }
    }

    private static void run(PluginClassLoader loader, ConnectorCatalogLifetime.Resource owner,
            boolean close, IoAction call) throws IOException {
        io(loader, owner, close, () -> {
            call.run();
            return null;
        });
    }

    private static <T> T observe(PluginClassLoader loader, ConnectorCatalogLifetime.Resource owner,
            java.util.function.Supplier<T> call) {
        owner.enter(false);
        boolean success = false;
        try {
            T value = loader.withContext(call);
            success = true;
            return value;
        } finally {
            owner.exit(false, success);
        }
    }

    private static final class ScopedInput extends InputStream {
        private final PluginClassLoader loader;
        private final InputStream delegate;
        private final ConnectorCatalogLifetime.Resource owner;

        ScopedInput(PluginClassLoader loader, InputStream delegate, ConnectorCatalogLifetime.Resource owner) {
            this.loader = Objects.requireNonNull(loader);
            this.delegate = Objects.requireNonNull(delegate);
            this.owner = Objects.requireNonNull(owner);
        }

        @Override public int read() throws IOException { return io(loader, owner, false, delegate::read); }
        @Override public int read(byte[] buffer) throws IOException { return io(loader, owner, false, () -> delegate.read(buffer)); }

        @Override
        public int read(byte[] buffer, int offset, int length) throws IOException {
            return io(loader, owner, false, () -> delegate.read(buffer, offset, length));
        }

        @Override public byte[] readAllBytes() throws IOException { return io(loader, owner, false, delegate::readAllBytes); }
        @Override public byte[] readNBytes(int length) throws IOException {
            return io(loader, owner, false, () -> delegate.readNBytes(length));
        }

        @Override
        public int readNBytes(byte[] buffer, int offset, int length) throws IOException {
            return io(loader, owner, false, () -> delegate.readNBytes(buffer, offset, length));
        }

        @Override public long skip(long count) throws IOException { return io(loader, owner, false, () -> delegate.skip(count)); }
        @Override public void skipNBytes(long length) throws IOException {
            run(loader, owner, false, () -> delegate.skipNBytes(length));
        }

        @Override public int available() throws IOException { return io(loader, owner, false, delegate::available); }

        @Override
        public void mark(int readLimit) {
            observe(loader, owner, () -> {
                delegate.mark(readLimit);
                return null;
            });
        }

        @Override public void reset() throws IOException { run(loader, owner, false, delegate::reset); }
        @Override public boolean markSupported() { return observe(loader, owner, delegate::markSupported); }

        /** Keep the stream admitted across the entire transfer; destination callbacks retain caller context. */
        @Override
        public long transferTo(OutputStream output) throws IOException {
            owner.enter(false);
            try {
                return super.transferTo(output);
            } finally {
                owner.exit(false, true);
            }
        }

        @Override public void close() throws IOException { run(loader, owner, true, delegate::close); }
    }

    private static final class ScopedOutput extends OutputStream {
        private final PluginClassLoader loader;
        private final OutputStream delegate;
        private final ConnectorCatalogLifetime.Resource owner;

        ScopedOutput(PluginClassLoader loader, OutputStream delegate, ConnectorCatalogLifetime.Resource owner) {
            this.loader = Objects.requireNonNull(loader);
            this.delegate = Objects.requireNonNull(delegate);
            this.owner = Objects.requireNonNull(owner);
        }

        @Override public void write(int value) throws IOException { run(loader, owner, false, () -> delegate.write(value)); }
        @Override public void write(byte[] data) throws IOException { run(loader, owner, false, () -> delegate.write(data)); }

        @Override
        public void write(byte[] data, int offset, int length) throws IOException {
            run(loader, owner, false, () -> delegate.write(data, offset, length));
        }

        @Override public void flush() throws IOException { run(loader, owner, false, delegate::flush); }
        @Override public void close() throws IOException { run(loader, owner, true, delegate::close); }
    }

    private static final class IoFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        IoFailure(IOException cause) {
            super(cause);
        }
    }
}
