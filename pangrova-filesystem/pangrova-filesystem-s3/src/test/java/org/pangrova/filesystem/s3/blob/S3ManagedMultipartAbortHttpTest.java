package org.pangrova.filesystem.s3.blob;

import org.pangrova.filesystem.s3.transfer.S3MultipartAbort;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.ListPartsRequest;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Real SDK loopback protocol qualification for exact incomplete-upload absence, never object removal. */
class S3ManagedMultipartAbortHttpTest {
    private static final String BUCKET = "fixture-bucket";
    private static final String KEY = "managed/fixture";
    private static final String UPLOAD = "opaque-upload";
    private static final String OWNER = "123456789012";

    @Test
    void ambiguousServiceAbortConvergesOnlyWithIndependentExactUploadAbsence() throws Exception {
        try (var fixture = new Fixture(500, "InternalError", 404, "NoSuchUpload")) {
            fixture.requireAbsent();
            assertThat(fixture.aborts).hasValue(1);
            assertThat(fixture.probes).hasValue(1);
        }
    }

    @Test
    void successfulOrAlreadyAbsentAbortStillRequiresIndependentExactUploadAbsence() throws Exception {
        for (int status : new int[]{204, 404}) {
            try (var fixture = new Fixture(status, "NoSuchUpload", 404, "NoSuchUpload")) {
                fixture.requireAbsent();
                assertThat(fixture.aborts).hasValue(1);
                assertThat(fixture.probes).hasValue(1);
            }
        }
    }

    @Test
    void ambiguousAbortWithRetainedUploadOrUnqualifiedProbeDoesNotSettle() throws Exception {
        try (var fixture = new Fixture(500, "InternalError", 200, "")) {
            assertThatThrownBy(fixture::requireAbsent).isInstanceOf(IOException.class)
                    .hasMessageContaining("abort unknown")
                    .satisfies(failure -> assertThat(failure.getSuppressed()).singleElement()
                            .satisfies(probe -> assertThat(probe.getMessage()).contains("remains present")));
            assertThat(fixture.probes).hasValue(1);
        }
        for (String code : new String[]{"NoSuchKey", "NoSuchBucket", "AccessDenied"}) {
            int status = code.equals("AccessDenied") ? 403 : 404;
            try (var fixture = new Fixture(500, "InternalError", status, code)) {
                assertThatThrownBy(fixture::requireAbsent).isInstanceOf(IOException.class)
                        .hasMessageContaining("abort unknown")
                        .satisfies(failure -> assertThat(failure.getSuppressed()).singleElement()
                                .satisfies(probe -> assertThat(probe.getMessage()).contains("absence unknown")));
                assertThat(fixture.probes).hasValue(1);
            }
        }
    }

    @Test
    void definitiveDenialOrGenericAbortNotFoundDoesNotIssueAnotherRequest() throws Exception {
        for (String code : new String[]{"AccessDenied", "NoSuchKey"}) {
            int status = code.equals("AccessDenied") ? 403 : 404;
            try (var fixture = new Fixture(status, code, 404, "NoSuchUpload")) {
                assertThatThrownBy(fixture::requireAbsent).isInstanceOf(IOException.class)
                        .hasMessageContaining("abort unknown");
                assertThat(fixture.aborts).hasValue(1);
                assertThat(fixture.probes).hasValue(0);
            }
        }
    }

    @Test
    void closedTransportCanConvergeThroughExactIndependentProviderObservation() throws Exception {
        // A normal lost HTTP response, no external network. The exact read-only probe follows the same upload.
        try (var fixture = new Fixture(0, "", 404, "NoSuchUpload")) {
            fixture.requireAbsent();
            assertThat(fixture.aborts.get()).isPositive();
            assertThat(fixture.probes).hasValue(1);
        }
    }

    @Test
    void requestPairMustIdentifyTheExactSameUploadBeforeAnyIo() throws Exception {
        try (var fixture = new Fixture(204, "", 404, "NoSuchUpload")) {
            var different = fixture.probe().toBuilder().key("managed/another-fixture").build();
            assertThatThrownBy(() -> S3MultipartAbort.requireAbsent(fixture.client,
                    fixture.abort(), different)).isInstanceOf(IllegalArgumentException.class);
            assertThat(fixture.aborts).hasValue(0);
            assertThat(fixture.probes).hasValue(0);
        }
    }

    private static final class Fixture implements AutoCloseable {
        private final HttpServer server;
        private final S3Client client;
        private final int abortStatus;
        private final String abortCode;
        private final int probeStatus;
        private final String probeCode;
        final AtomicInteger aborts = new AtomicInteger();
        final AtomicInteger probes = new AtomicInteger();

        Fixture(int abortStatus, String abortCode, int probeStatus, String probeCode) throws IOException {
            this.abortStatus = abortStatus;
            this.abortCode = abortCode;
            this.probeStatus = probeStatus;
            this.probeCode = probeCode;
            server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.createContext("/", this::request);
            server.start();
            client = S3Client.builder().region(Region.US_EAST_1)
                    .endpointOverride(URI.create("http://127.0.0.1:" + server.getAddress().getPort()))
                    .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test")))
                    .serviceConfiguration(S3Configuration.builder().pathStyleAccessEnabled(true).build())
                    .overrideConfiguration(config -> config.retryPolicy(RetryPolicy.none()))
                    .build();
        }

        AbortMultipartUploadRequest abort() {
            return AbortMultipartUploadRequest.builder().bucket(BUCKET).key(KEY).uploadId(UPLOAD)
                    .expectedBucketOwner(OWNER).build();
        }

        ListPartsRequest probe() {
            return ListPartsRequest.builder().bucket(BUCKET).key(KEY).uploadId(UPLOAD)
                    .expectedBucketOwner(OWNER).maxParts(1).build();
        }

        void requireAbsent() throws IOException {
            S3MultipartAbort.requireAbsent(client, abort(), probe());
        }

        private void request(HttpExchange exchange) throws IOException {
            try (exchange) {
                String method = exchange.getRequestMethod();
                String query = exchange.getRequestURI().getRawQuery();
                if (!("/" + BUCKET + "/" + KEY).equals(exchange.getRequestURI().getPath())
                        || query == null || !query.contains("uploadId=" + UPLOAD)
                        || !OWNER.equals(exchange.getRequestHeaders().getFirst("x-amz-expected-bucket-owner"))) {
                    throw new IOException("Multipart fixture lost exact upload authority");
                }
                if ("DELETE".equals(method)) {
                    aborts.incrementAndGet();
                    if (abortStatus == 0) return; // close before sending any response
                    if (abortStatus == 204) {
                        exchange.sendResponseHeaders(204, -1);
                    } else {
                        xml(exchange, abortStatus, "<Error><Code>" + abortCode + "</Code></Error>");
                    }
                } else if ("GET".equals(method)) {
                    probes.incrementAndGet();
                    if (!query.contains("max-parts=1")) throw new IOException("Unbounded upload probe");
                    if (probeStatus == 200) {
                        xml(exchange, 200, "<ListPartsResult><Bucket>" + BUCKET + "</Bucket><Key>" + KEY
                                + "</Key><UploadId>" + UPLOAD + "</UploadId><MaxParts>1</MaxParts>"
                                + "<IsTruncated>false</IsTruncated></ListPartsResult>");
                    } else {
                        xml(exchange, probeStatus, "<Error><Code>" + probeCode + "</Code></Error>");
                    }
                } else {
                    throw new IOException("Unexpected incomplete-upload protocol request");
                }
            }
        }

        @Override public void close() {
            client.close();
            server.stop(0);
        }
    }

    private static void xml(HttpExchange exchange, int status, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/xml");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
}
