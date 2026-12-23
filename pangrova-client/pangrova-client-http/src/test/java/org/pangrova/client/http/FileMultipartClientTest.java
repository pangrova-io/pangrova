package org.pangrova.client.http;

import org.pangrova.client.http.exception.MultipartOutcomeUncertain;
import org.pangrova.client.http.exception.MultipartPartNotAdmitted;
import org.pangrova.client.http.file.MultipartLimits;
import org.pangrova.client.http.file.MultipartPart;
import org.pangrova.client.http.file.MultipartReceipt;
import com.sun.net.httpserver.HttpExchange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.FileClientTest.Fixture;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.pangrova.client.http.FileClientTest.LOCATION;
import static org.pangrova.client.http.FileClientTest.json;
import static org.pangrova.client.http.FileClientTest.requireIndependentWorker;
import static org.pangrova.client.http.FileClientTest.stat;

class FileMultipartClientTest {
    private static final byte[] CONTENT = "abcdefgh".getBytes(StandardCharsets.US_ASCII);
    private static final String TOKEN = "fixture-session";
    private static final String MIME = "audio/wav";
    private static final int PART_SIZE = 4;

    @Test
    void exactSourceManifestAndDurablePartIntentsSurviveNewClient(@TempDir Path directory) throws Exception {
        Path source = Files.write(directory.resolve("source.bin"), CONTENT);
        var history = new CopyOnWriteArrayList<MultipartReceipt>();
        var accepted = new CopyOnWriteArrayList<String>();
        var operations = new CopyOnWriteArrayList<String>();
        var durable = directory.resolve("receipt.json");
        MultipartReceiptWriter persist = receipt -> {
            Files.writeString(durable, receipt.toJson());
            history.add(MultipartReceipt.fromJson(Files.readString(durable)));
        };
        try (var fixture = new Fixture(exchange -> {
            requireIndependentWorker(exchange);
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/begin")) {
                begin(exchange, PART_SIZE);
            } else if (path.endsWith("/part")) {
                int number = accepted.size() + 1;
                assertThat(history.get(history.size() - 1).partAttempted()).isEqualTo(number);
                assertThat(exchange.getRequestURI().getRawQuery()).contains("uploadId=" + TOKEN,
                        "partNumber=" + number, "length=4");
                assertThat(exchange.getRequestHeaders().getFirst("Content-Length")).isEqualTo("4");
                accepted.add(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.US_ASCII));
                json(exchange, 200, Map.of("partNumber", number, "etag", "part-" + number, "size", PART_SIZE));
            } else {
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                assertThat(history.get(history.size() - 1).completionAttempted()).isTrue();
                assertThat(body.get("uploadId").textValue()).isEqualTo(TOKEN);
                assertThat(body.get("parts").size()).isEqualTo(2);
                assertThat(body.get("parts").get(0).has("sourceSha256")).isFalse();
                assertThat(body.has("sourceManifest")).isFalse();
                json(exchange, 200, stat(LOCATION.path(), CONTENT.length));
            }
        }, operations::add)) {
            try (var rest = fixture.rest(); var files = rest.files(fixture.config(2, Duration.ofSeconds(3)))) {
                var opened = files.beginUpload(LOCATION, CONTENT.length, MIME);
                assertThat(opened.sourceManifest()).isNull();
                assertThat(opened.toString()).doesNotContain(TOKEN);
                persist.write(opened);
                var invalid = Files.newByteChannel(source);
                assertThatThrownBy(() -> files.uploadNextPart(opened, invalid, persist))
                        .isInstanceOf(IllegalStateException.class);
                assertThat(invalid.isOpen()).isFalse();
                assertThat(fixture.grantCalls).hasValue(1);
                var bound = files.bindUploadSource(opened, source, persist);
                assertThat(bound.sourceManifest().sha256()).isEqualTo(Sha256Digests.sha256Hex(CONTENT));
                assertThat(bound.sourceManifest().partSha256()).containsExactly(
                        Sha256Digests.sha256Hex("abcd"), Sha256Digests.sha256Hex("efgh"));
                assertThat(fixture.workerCalls).hasValue(1);
                var first = files.uploadNextPart(bound, source, persist);
                assertThat(first.acceptedBytes()).isEqualTo(PART_SIZE);
            }
            var restored = MultipartReceipt.fromJson(Files.readString(durable));
            try (var rest = fixture.rest(); var files = rest.files(fixture.config(2, Duration.ofSeconds(3)))) {
                var complete = files.uploadNextPart(restored, source, persist);
                assertThat(complete.parts()).extracting(MultipartPart::sourceSha256)
                        .containsExactlyElementsOf(complete.sourceManifest().partSha256());
                assertThat(files.completeUpload(complete, persist).size()).isEqualTo(CONTENT.length);
            }
            assertThat(accepted).containsExactly("abcd", "efgh");
            assertThat(operations).containsExactly("write", "write", "write", "write");
            assertThat(fixture.workerCalls).hasValue(4);
            assertThat(history).extracting(MultipartReceipt::partAttempted)
                    .containsExactly(null, null, 1, null, 2, null, null);
            assertThat(history.get(history.size() - 1).completionAttempted()).isTrue();
        }
    }

    @Test
    void onlyTypedWorkerAdmissionRefusalRestoresDurableProgressBeforeExplicitRetry(@TempDir Path directory)
            throws Exception {
        var source = Files.write(directory.resolve("limited.bin"), CONTENT);
        var durable = directory.resolve("receipt.json");
        MultipartReceiptWriter save = receipt -> Files.writeString(durable, receipt.toJson());
        var mutation = new CopyOnWriteArrayList<Integer>();
        var refusal = new java.util.concurrent.atomic.AtomicReference<>("FILE-0008");
        try (var fixture = new Fixture(exchange -> {
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/begin")) {
                begin(exchange, PART_SIZE);
            } else {
                String raw = exchange.getRequestURI().getRawQuery();
                int number = raw.contains("partNumber=1&") ? 1 : 2;
                String code = refusal.getAndSet(null);
                if (number == 2 && code != null) {
                    json(exchange, 429, Map.of("error_code", code, "error_type", "USER_ERROR", "message", "busy"));
                } else {
                    assertThat(exchange.getRequestBody().readAllBytes()).isEqualTo(
                            number == 1 ? "abcd".getBytes(StandardCharsets.US_ASCII)
                                    : "efgh".getBytes(StandardCharsets.US_ASCII));
                    mutation.add(number);
                    json(exchange, 200, Map.of("partNumber", number, "etag", "part-" + number, "size", PART_SIZE));
                }
            }
        }, ignored -> {})) {
            var config = fixture.config(2, Duration.ofSeconds(5));
            MultipartReceipt acknowledged;
            try (var rest = fixture.rest(); var file = rest.files(config)) {
                var bound = file.bindUploadSource(file.beginUpload(LOCATION, CONTENT.length, MIME), source, save);
                acknowledged = file.uploadNextPart(bound, source, save);
                refusal.set("FILE-0008");
                assertThatThrownBy(() -> file.uploadNextPart(acknowledged, source, save))
                        .isInstanceOfSatisfying(MultipartPartNotAdmitted.class,
                                result -> assertThat(result.receipt()).isEqualTo(acknowledged));
                assertThat(MultipartReceipt.fromJson(Files.readString(durable))).isEqualTo(acknowledged);
                assertThat(mutation).containsExactly(1);
            }
            try (var rest = fixture.rest(); var file = rest.files(config)) {
                var restored = MultipartReceipt.fromJson(Files.readString(durable));
                assertThat(file.uploadNextPart(restored, source, save).acceptedBytes()).isEqualTo(CONTENT.length);
                assertThat(mutation).containsExactly(1, 2);

                var distinct = file.bindUploadSource(file.beginUpload(LOCATION, CONTENT.length, MIME), source, save);
                var firstOfDistinct = file.uploadNextPart(distinct, source, save);
                refusal.set("UNRELATED_THROTTLE");
                assertThatThrownBy(() -> file.uploadNextPart(firstOfDistinct, source, save))
                        .isInstanceOfSatisfying(MultipartOutcomeUncertain.class,
                                result -> assertThat(result.receipt().partAttempted()).isEqualTo(2));
                assertThat(MultipartReceipt.fromJson(Files.readString(durable)).partAttempted()).isEqualTo(2);
                assertThat(mutation).containsExactly(1, 2, 1);
            }
        }
    }

    @Test
    void sameSizeSourceChangeMakesPartUncertainAndExplicitAbortStillPossible(@TempDir Path directory) throws Exception {
        Path source = Files.write(directory.resolve("source.bin"), CONTENT);
        var history = new CopyOnWriteArrayList<MultipartReceipt>();
        var partCalls = new AtomicInteger();
        var abortCalls = new AtomicInteger();
        try (var fixture = new Fixture(exchange -> {
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/begin")) begin(exchange, PART_SIZE);
            else if (path.endsWith("/part")) {
                int number = partCalls.incrementAndGet();
                assertThat(exchange.getRequestBody().readAllBytes()).hasSize(PART_SIZE);
                json(exchange, 200, Map.of("partNumber", number, "etag", "part-" + number, "size", PART_SIZE));
            } else {
                assertThat(exchange.getRequestMethod()).isEqualTo("DELETE");
                abortCalls.incrementAndGet();
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            }
        }, ignored -> {});
                var rest = fixture.rest(); var files = rest.files(fixture.config(2, Duration.ofSeconds(3)))) {
            var opened = files.beginUpload(LOCATION, CONTENT.length, MIME);
            var bound = files.bindUploadSource(opened, source, history::add);
            var first = files.uploadNextPart(bound, source, history::add);
            Files.writeString(source, "abcdEFGH");
            assertThatThrownBy(() -> files.uploadNextPart(first, source, history::add))
                    .isInstanceOfSatisfying(MultipartOutcomeUncertain.class,
                            failure -> assertThat(failure.receipt()).isEqualTo(history.get(history.size() - 1)));
            var uncertain = history.get(history.size() - 1);
            assertThat(uncertain.acceptedBytes()).isEqualTo(PART_SIZE);
            assertThat(uncertain.partAttempted()).isEqualTo(2);
            assertThat(fixture.workerCalls).hasValue(3);
            assertThatThrownBy(() -> files.uploadNextPart(uncertain, source, history::add))
                    .isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> files.completeUpload(uncertain, history::add))
                    .isInstanceOf(IllegalStateException.class);
            assertThat(fixture.workerCalls).hasValue(3);
            files.abortUpload(uncertain);
            assertThat(partCalls).hasValue(2);
            assertThat(abortCalls).hasValue(1);
        }
    }

    @Test
    void failedPersistenceDoesNotSendPartAndUncertainCompletionCannotRetryOrAbort(@TempDir Path directory)
            throws Exception {
        Path source = Files.write(directory.resolve("source.bin"), CONTENT);
        var history = new CopyOnWriteArrayList<MultipartReceipt>();
        try (var fixture = new Fixture(exchange -> {
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/begin")) begin(exchange, CONTENT.length);
            else if (path.endsWith("/part")) {
                assertThat(exchange.getRequestBody().readAllBytes()).isEqualTo(CONTENT);
                json(exchange, 200, Map.of("partNumber", 1, "etag", "part-1", "size", CONTENT.length));
            } else {
                assertThat(path).endsWith("/complete");
                json(exchange, 503, Map.of("code", "unavailable"));
            }
        }, ignored -> {});
                var rest = fixture.rest(); var files = rest.files(fixture.config(2, Duration.ofSeconds(3)))) {
            var bound = files.bindUploadSource(files.beginUpload(LOCATION, CONTENT.length, MIME), source, history::add);
            assertThatThrownBy(() -> files.uploadNextPart(bound, source, receipt -> {
                throw new IOException("durable store unavailable");
            })).isInstanceOf(IOException.class);
            assertThat(fixture.workerCalls).hasValue(1);
            var complete = files.uploadNextPart(bound, source, history::add);
            assertThatThrownBy(() -> files.completeUpload(complete, history::add))
                    .isInstanceOfSatisfying(MultipartOutcomeUncertain.class,
                            failure -> assertThat(failure.receipt()).isEqualTo(history.get(history.size() - 1)));
            var uncertain = history.get(history.size() - 1);
            assertThat(uncertain.completionAttempted()).isTrue();
            assertThat(fixture.workerCalls).hasValue(3);
            assertThatThrownBy(() -> files.completeUpload(uncertain, history::add)).isInstanceOf(IllegalStateException.class);
            assertThatThrownBy(() -> files.abortUpload(uncertain)).isInstanceOf(IllegalStateException.class);
            assertThat(fixture.workerCalls).hasValue(3);
        }
    }

    @Test
    void actualLargeMultipartFileUsesBoundedSourceReadsAndExactDigest(@TempDir Path directory) throws Exception {
        int chunk = 64 * 1024;
        long size = 70L * 1024 * 1024;
        Path source = directory.resolve("large.bin");
        try (var channel = Files.newByteChannel(source, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            channel.position(size - 1).write(ByteBuffer.wrap(new byte[]{42}));
        }
        var digests = new CopyOnWriteArrayList<String>();
        var sizes = new CopyOnWriteArrayList<Long>();
        try (var fixture = new Fixture(exchange -> {
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/begin")) begin(exchange, MultipartLimits.MAX_PART_BYTES);
            else if (path.endsWith("/part")) {
                long expected = Long.parseLong(exchange.getRequestHeaders().getFirst("Content-Length"));
                var digest = Sha256Digests.sha256();
                long count = 0;
                byte[] buffer = new byte[chunk];
                try (var input = exchange.getRequestBody()) {
                    int read;
                    while ((read = input.read(buffer)) >= 0) {
                        digest.update(buffer, 0, read);
                        count += read;
                    }
                }
                assertThat(count).isEqualTo(expected);
                sizes.add(count);
                digests.add(HexFormat.of().formatHex(digest.digest()));
                json(exchange, 200, Map.of("partNumber", sizes.size(), "etag", "part-" + sizes.size(), "size", count));
            } else json(exchange, 200, stat(LOCATION.path(), size));
        }, ignored -> {});
                var rest = fixture.rest(); var files = rest.files(fixture.config(chunk, Duration.ofSeconds(20)))) {
            var receipt = files.beginUpload(LOCATION, size, MIME);
            receipt = files.bindUploadSource(receipt, source, ignored -> {});
            while (receipt.acceptedBytes() < size) receipt = files.uploadNextPart(receipt, source, ignored -> {});
            assertThat(receipt.sourceManifest().partSha256()).containsExactlyElementsOf(digests);
            assertThat(sizes).containsExactly(MultipartLimits.MAX_PART_BYTES, size - MultipartLimits.MAX_PART_BYTES);
            assertThat(files.completeUpload(receipt, ignored -> {}).size()).isEqualTo(size);
        }
    }

    private static void begin(HttpExchange exchange, long partSize) throws IOException {
        var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
        assertThat(body.get("contentType").textValue()).isEqualTo(MIME);
        json(exchange, 200, Map.of("uploadId", TOKEN, "descriptor", body.get("descriptor").textValue(),
                "signature", body.get("signature").textValue(), "partSize", partSize,
                "expiresAtEpochMillis", Instant.now().plusSeconds(300).toEpochMilli()));
    }
}
