package org.pangrova.filesystem.s3.blob;

import java.io.IOException;
import java.util.Objects;
import java.util.function.Consumer;

import software.amazon.awssdk.http.ExecutableHttpRequest;
import software.amazon.awssdk.http.HttpExecuteRequest;
import software.amazon.awssdk.http.SdkHttpClient;
import software.amazon.awssdk.http.SdkHttpMethod;
import software.amazon.awssdk.utils.AttributeMap;

/** Publishes the provider's own per-attempt pre-header abort handle on the same AWS SDK path. */
final class S3OpeningReadTransport implements SdkHttpClient {
    private static final ThreadLocal<Consumer<Runnable>> CURRENT = new ThreadLocal<>();
    private final SdkHttpClient delegate;

    private S3OpeningReadTransport(SdkHttpClient delegate) {
        this.delegate = delegate;
    }

    static Builder wrap(SdkHttpClient.Builder<?> delegate) {
        return new Builder(delegate);
    }

    static final class Builder implements SdkHttpClient.Builder<Builder> {
        private final SdkHttpClient.Builder<?> delegate;

        private Builder(SdkHttpClient.Builder<?> delegate) {
            this.delegate = delegate;
        }

        @Override
        public SdkHttpClient buildWithDefaults(AttributeMap defaults) {
            return new S3OpeningReadTransport(delegate.buildWithDefaults(defaults));
        }
    }

    @FunctionalInterface
    interface Open {
        java.io.InputStream open() throws IOException;
    }

    static java.io.InputStream withAbort(Consumer<Runnable> abortBinder, Open body) throws IOException {
        Objects.requireNonNull(abortBinder, "S3 opening read abort binder");
        if (CURRENT.get() != null) throw new IllegalStateException("Nested S3 read abort binding");
        CURRENT.set(abortBinder);
        try {
            return body.open();
        } finally {
            CURRENT.remove();
        }
    }

    @Override
    public ExecutableHttpRequest prepareRequest(HttpExecuteRequest request) {
        var executable = delegate.prepareRequest(request);
        var binder = CURRENT.get();
        if (binder != null && request.httpRequest().method() == SdkHttpMethod.GET) {
            binder.accept(executable::abort);
        }
        return executable;
    }

    @Override
    public String clientName() {
        return delegate.clientName();
    }

    @Override
    public void close() {
        delegate.close();
    }
}
