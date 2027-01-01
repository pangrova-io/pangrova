package org.pangrova.filesystem.oss.client;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Locale;
import java.util.OptionalLong;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLContext;

import com.aliyun.sdk.service.oss2.transport.AbortableInputStream;
import com.aliyun.sdk.service.oss2.transport.BinaryData;
import com.aliyun.sdk.service.oss2.transport.HttpClient;
import com.aliyun.sdk.service.oss2.transport.RequestContext;
import com.aliyun.sdk.service.oss2.transport.RequestException;
import com.aliyun.sdk.service.oss2.transport.RequestMessage;
import com.aliyun.sdk.service.oss2.transport.ResponseMessage;
import org.apache.hc.client5.http.classic.methods.HttpUriRequestBase;
import org.apache.hc.client5.http.config.ConnectionConfig;
import org.apache.hc.client5.http.config.RequestConfig;
import org.apache.hc.client5.http.impl.classic.CloseableHttpClient;
import org.apache.hc.client5.http.impl.classic.HttpClients;
import org.apache.hc.client5.http.impl.io.PoolingHttpClientConnectionManagerBuilder;
import org.apache.hc.client5.http.protocol.HttpClientContext;
import org.apache.hc.client5.http.ssl.DefaultClientTlsStrategy;
import org.apache.hc.core5.http.ClassicHttpResponse;
import org.apache.hc.core5.http.io.entity.InputStreamEntity;
import org.apache.hc.core5.io.CloseMode;
import org.apache.hc.core5.util.Timeout;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.concurrency.NotThreadSafe;
import org.pangrova.common.concurrency.ThreadSafe;
import org.pangrova.filesystem.oss.client.exception.OversizedControlResponse;

/** Synchronous SDK transport: verified TLS, no redirects/retries and cancellation before remote-body close. */
@ThreadSafe
final class OssHttpTransport implements HttpClient, AutoCloseable {
    private static final int MAX_CONTROL_RESPONSE_BYTES = 64 * 1024;
    private static final int POOL_WAIT_MILLIS = 5000;
    private static final Set<String> SINGLETON_HEADERS = Set.of("content-length", "content-range",
            "content-encoding", "transfer-encoding", "etag", "last-modified", "x-oss-version-id",
            "x-oss-delete-marker", "x-oss-server-side-encryption", "x-oss-server-side-encryption-key-id",
            "x-oss-hash-crc64ecma");
    private final CloseableHttpClient client;
    private final RequestConfig requestConfig;
    private final ScheduledExecutorService retentionDeadlines;

    OssHttpTransport(OssStorageSettings settings, SSLContext tlsContext) {
        var connections = PoolingHttpClientConnectionManagerBuilder.create()
                .setTlsSocketStrategy(tlsContext == null ? DefaultClientTlsStrategy.createSystemDefault()
                        : new DefaultClientTlsStrategy(tlsContext))
                .setMaxConnTotal(64).setMaxConnPerRoute(64)
                .setDefaultConnectionConfig(ConnectionConfig.custom()
                        .setConnectTimeout(Timeout.ofMilliseconds(settings.connectTimeout().toMillis()))
                        .setSocketTimeout(Timeout.ofMilliseconds(settings.readTimeout().toMillis())).build()).build();
        try {
            client = HttpClients.custom().setConnectionManager(connections).disableAutomaticRetries()
                    .disableRedirectHandling().disableContentCompression().disableCookieManagement().build();
        } catch (RuntimeException | Error failure) {
            connections.close(CloseMode.IMMEDIATE);
            throw failure;
        }
        requestConfig = RequestConfig.custom().setConnectionRequestTimeout(Timeout.ofMilliseconds(POOL_WAIT_MILLIS))
                .setResponseTimeout(Timeout.ofMilliseconds(settings.readTimeout().toMillis()))
                .setRedirectsEnabled(false).setAuthenticationEnabled(false).setContentCompressionEnabled(false).build();
        retentionDeadlines = ManagedExecutorFactory.newSingleThreadScheduledExecutor("oss-retention-deadline");
    }

    @Override
    public ResponseMessage send(RequestMessage request, RequestContext context) {
        HttpUriRequestBase outgoing = new HttpUriRequestBase(request.method(), request.uri());
        var remaining = OssSdkClients.remainingDeadlineNanos();
        outgoing.setConfig(retentionControlConfig(outgoing, request.uri(), context, remaining));
        request.headers().forEach((name, value) -> {
            if (!"Content-Length".equalsIgnoreCase(name)) outgoing.addHeader(name, value);
        });
        if (request.body() != null) {
            Long length = request.body().getLength();
            outgoing.setEntity(new InputStreamEntity(request.body().toStream(), length == null ? -1 : length, null));
        }
        bindOpeningReadAbort(outgoing, context);
        var cancel = scheduleRetentionCancellation(outgoing, remaining.isPresent());
        try {
            checkpointRetention(cancel);
            ClassicHttpResponse response = client.executeOpen(null, outgoing, HttpClientContext.create());
            try {
                Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
                for (var header : response.getHeaders()) {
                    String name = header.getName();
                    if (headers.containsKey(name) && SINGLETON_HEADERS.contains(name.toLowerCase(Locale.ROOT))) {
                        throw new IOException("OSS response contains duplicate identity or framing headers");
                    }
                    headers.put(name, header.getValue());
                }
                InputStream content = response.getEntity() == null
                        ? InputStream.nullInputStream() : response.getEntity().getContent();
                var body = new ResponseBody(content, outgoing, response);
                BinaryData data;
                if (response.getCode() / 100 == 2 && RequestContext.HttpCompletionOption.ResponseHeadersRead.equals(
                        context.get(RequestContext.Key.HTTP_COMPLETION_OPTION))) {
                    data = BinaryData.fromStream(AbortableInputStream.create(body, body::abort));
                } else {
                    try (body) {
                        byte[] bytes = body.readNBytes(MAX_CONTROL_RESPONSE_BYTES + 1);
                        if (bytes.length > MAX_CONTROL_RESPONSE_BYTES) {
                            body.abort();
                            throw controlResponseLimit(response.getCode());
                        }
                        data = BinaryData.fromBytes(bytes);
                    }
                }
                checkpointRetention(cancel);
                return ResponseMessage.newBuilder().request(request).statusCode(response.getCode())
                        .headers(headers).body(data).build();
            } catch (IOException | RuntimeException | Error failure) {
                try {
                    abort(outgoing, response);
                } catch (RuntimeException | Error cleanup) {
                    if (cleanup != failure) failure.addSuppressed(cleanup);
                }
                throw failure;
            }
        } catch (IOException failure) {
            throw new RequestException("OSS HTTP request failed", failure);
        } finally {
            cancelDeadline(cancel);
        }
    }

    private RequestConfig retentionControlConfig(HttpUriRequestBase outgoing, java.net.URI uri,
            RequestContext context, OptionalLong remaining) {
        if (remaining.isEmpty()) return requestConfig;
        // Each bounded operation has a separate exact request family. No generic deadline
        // enables arbitrary provider mutations or alters original response-body ownership.
        String query = uri.getRawQuery();
        boolean exactVersion = hasQuery(query, "versionId");
        boolean retention = hasQuery(query, "retention");
        boolean versioning = hasQuery(query, "versioning");
        boolean streaming = RequestContext.HttpCompletionOption.ResponseHeadersRead.equals(
                context.get(RequestContext.Key.HTTP_COMPLETION_OPTION));
        String method = outgoing.getMethod();
        boolean allowed = switch (OssSdkClients.deadlinePurpose()) {
            case RETENTION -> exactVersion && !streaming
                    && ("HEAD".equals(method) || ("GET".equals(method) && retention));
            case RETENTION_EXTENSION -> exactVersion && !streaming
                    && ("HEAD".equals(method) || retention && ("GET".equals(method) || "PUT".equals(method)));
            case RESERVED_STAT -> exactVersion && !streaming && "HEAD".equals(method);
            case BUCKET_RETENTION -> !streaming && "GET".equals(method) && !exactVersion
                    && ("versioning".equals(query) || "versioning=".equals(query)
                            || "objectWorm".equals(query) || "objectWorm=".equals(query));
            case RESERVED_PUT -> !streaming && (("GET".equals(method) && versioning)
                    || ("PUT".equals(method) && query == null));
            case RANGE_OPEN -> streaming && exactVersion && "GET".equals(method) && !retention;
        };
        if (!allowed) throw new IllegalStateException("Not an admitted exact OSS deadline request");
        long millis = Math.max(1, TimeUnit.NANOSECONDS.toMillis(remaining.orElseThrow()));
        return RequestConfig.copy(requestConfig)
                .setConnectionRequestTimeout(Timeout.ofMilliseconds(Math.min(millis,
                        requestConfig.getConnectionRequestTimeout().toMilliseconds())))
                .setResponseTimeout(Timeout.ofMilliseconds(Math.min(millis,
                        requestConfig.getResponseTimeout().toMilliseconds())))
                .setHardCancellationEnabled(true).build();
    }

    private static boolean hasQuery(String query, String name) {
        return query != null && java.util.Arrays.stream(query.split("&"))
                .anyMatch(parameter -> parameter.equals(name) || parameter.startsWith(name + "="));
    }

    private ScheduledFuture<?> scheduleRetentionCancellation(HttpUriRequestBase outgoing, boolean bounded) {
        if (!bounded) return null;
        long remaining = OssSdkClients.remainingDeadlineNanos().orElseThrow();
        return retentionDeadlines.schedule(outgoing::cancel, remaining, TimeUnit.NANOSECONDS);
    }

    private static void checkpointRetention(ScheduledFuture<?> deadline) {
        if (deadline != null) OssSdkClients.remainingDeadlineNanos();
    }

    private static void cancelDeadline(ScheduledFuture<?> deadline) {
        if (deadline != null) deadline.cancel(false);
    }

    private static void bindOpeningReadAbort(HttpUriRequestBase outgoing, RequestContext context) {
        if ("GET".equals(outgoing.getMethod()) && RequestContext.HttpCompletionOption.ResponseHeadersRead.equals(
                context.get(RequestContext.Key.HTTP_COMPLETION_OPTION))) {
            OssSdkClients.bindOpeningReadAbort(outgoing::cancel);
        }
    }

    private static IOException controlResponseLimit(int status) {
        return status / 100 == 2 ? new OversizedControlResponse()
                : new IOException("OSS control response exceeds its byte limit");
    }

    private static void abort(HttpUriRequestBase request, ClassicHttpResponse response) {
        request.cancel(); // Closing the live socket first prevents graceful entity close from draining it.
        response.setEntity(null); // The cancelled socket owns no reusable entity; do not read it during close.
        try {
            response.close();
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }

    @Override public String name() { return "Pangrova OSS synchronous HTTP"; }
    @Override public void close() {
        try {
            client.close(CloseMode.IMMEDIATE);
        } finally {
            retentionDeadlines.shutdownNow();
        }
    }

    @NotThreadSafe
    private static final class ResponseBody extends FilterInputStream {
        private final HttpUriRequestBase request;
        private final ClassicHttpResponse response;
        private boolean ended;

        private ResponseBody(InputStream content, HttpUriRequestBase request, ClassicHttpResponse response) {
            super(content);
            this.request = request;
            this.response = response;
        }

        private void abort() {
            if (!ended) {
                ended = true;
                OssHttpTransport.abort(request, response);
            }
        }

        @Override
        public void close() throws IOException {
            if (!ended) {
                ended = true;
                response.close();
            }
        }
    }
}
