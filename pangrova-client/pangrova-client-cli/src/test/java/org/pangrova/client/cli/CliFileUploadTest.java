package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.file.FileVersion;
import org.pangrova.client.http.file.MultipartReceipt;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class CliFileUploadTest {
    private static final String OBJECT = "media/source.bin";
    private static final String TOKEN = "private-fixture-upload";
    private static final byte[] CONTENT = "abcdefgh".getBytes(StandardCharsets.US_ASCII);
    private static final int PART = 4;

    @Test
    void actualSinglePutExactZeroAndPrivateResultReceiptNeverOverwriteOrReadLockedSource(@TempDir Path directory)
            throws Exception {
        Path source = Files.write(directory.resolve("binary"), CONTENT);
        Path result = directory.resolve("result.json");
        try (var fixture = new Fixture()) {
            try (var locked = FileChannel.open(source, StandardOpenOption.WRITE); var lock = locked.lock()) {
                var rejected = process(fixture, directory, single(source, result));
                assertThat(rejected.status()).isNotZero();
                assertThat(fixture.grants).hasValue(0);
            }
            var written = process(fixture, directory, single(source, result));
            assertThat(written.status()).isZero();
            var version = FileVersion.fromJson(written.stdout());
            assertThat(version.size()).isEqualTo(CONTENT.length);
            assertThat(FileVersion.fromJson(Files.readString(result))).isEqualTo(version);
            assertThat(fixture.singleBodies).containsExactly(CONTENT);
            String durable = Files.readString(result);
            assertThat(process(fixture, directory, single(source, result)).status()).isNotZero();
            assertThat(Files.readString(result)).isEqualTo(durable);
            assertThat(fixture.grants).hasValue(1);
            Path zero = Files.createFile(directory.resolve("empty"));
            var empty = process(fixture, directory, "--file-action", "upload", "--file-path", OBJECT,
                    "--file-source", zero.toString(), "--file-upload-mode", "single");
            assertThat(empty.status()).isZero();
            assertThat(FileVersion.fromJson(empty.stdout()).size()).isZero();
            assertThat(fixture.singleBodies).containsExactly(CONTENT, new byte[0]);
            assertThat(fixture.grants).hasValue(2);
        }
    }

    @Test
    void cleanAcknowledgedPartSurvivesKilledCliAndResumesWithRealDurableDigestAndResult(@TempDir Path directory)
            throws Exception {
        Path source = Files.write(directory.resolve("source.bin"), CONTENT);
        Path receiptPath = directory.resolve("upload.json");
        Path result = directory.resolve("result.json");
        try (var fixture = new Fixture()) {
            pauseAfterFirstPart(fixture, directory, source, receiptPath, result);
            var saved = MultipartReceipt.fromJson(Files.readString(receiptPath));
            assertThat(saved.acceptedBytes()).isEqualTo(PART);
            assertThat(saved.partAttempted()).isNull();
            assertThat(saved.sourceManifest().sha256()).isEqualTo(Sha256Digests.sha256Hex(CONTENT));
            var resumed = process(fixture, directory, multipart(source, receiptPath, result, true));
            assertThat(resumed.status()).isZero();
            assertThat(resumed.stdout()).doesNotContain(TOKEN);
            var version = FileVersion.fromJson(resumed.stdout());
            assertThat(version.size()).isEqualTo(CONTENT.length);
            assertThat(FileVersion.fromJson(Files.readString(result))).isEqualTo(version);
            assertThat(fixture.parts).containsExactly("abcd", "efgh");
            assertThat(fixture.completes).hasValue(1);
            var finalReceipt = MultipartReceipt.fromJson(Files.readString(receiptPath));
            assertThat(finalReceipt.completionAttempted()).isTrue();
            assertThat(finalReceipt.parts()).extracting(org.pangrova.client.http.file.MultipartPart::sourceSha256)
                    .containsExactlyElementsOf(finalReceipt.sourceManifest().partSha256());
            int grants = fixture.grants.get();
            assertThat(process(fixture, directory, abort(receiptPath)).status()).isNotZero();
            assertThat(fixture.aborts).hasValue(0);
            assertThat(fixture.grants).hasValue(grants);
            if (Files.getFileStore(receiptPath).supportsFileAttributeView("posix")) {
                var privateMode = java.nio.file.attribute.PosixFilePermissions.fromString("rw-------");
                assertThat(Files.getPosixFilePermissions(receiptPath)).isEqualTo(privateMode);
                assertThat(Files.getPosixFilePermissions(result)).isEqualTo(privateMode);
            }
        }
    }

    @Test
    void ordinaryUncertainPartCannotResumeAndRequiresExplicitAbort(@TempDir Path directory) throws Exception {
        Path source = Files.write(directory.resolve("source.bin"), CONTENT);
        Path receiptPath = directory.resolve("upload.json");
        Path result = directory.resolve("result.json");
        try (var fixture = new Fixture()) {
            fixture.failPart.set(true);
            var failed = process(fixture, directory, multipart(source, receiptPath, result, false));
            assertThat(failed.status()).isNotZero();
            assertThat(failed.stdout()).isEmpty();
            assertThat(failed.stderr()).doesNotContain(TOKEN);
            var uncertain = MultipartReceipt.fromJson(Files.readString(receiptPath));
            assertThat(uncertain.partAttempted()).isEqualTo(1);
            assertThat(uncertain.acceptedBytes()).isZero();
            assertThat(Files.exists(result)).isFalse();
            int grants = fixture.grants.get();
            assertThat(process(fixture, directory, multipart(source, receiptPath, result, true)).status()).isNotZero();
            assertThat(fixture.grants).hasValue(grants);
            assertThat(fixture.aborts).hasValue(0);
            var aborted = process(fixture, directory, abort(receiptPath));
            assertThat(aborted.status()).isZero();
            assertThat(JsonMapperFactory.reader().readTree(aborted.stdout()).get("aborted").booleanValue()).isTrue();
            assertThat(aborted.stdout()).doesNotContain(TOKEN);
            assertThat(fixture.aborts).hasValue(1);
            assertThat(fixture.completes).hasValue(0);
        }
    }

    @Test
    void changedResumeBytesCannotProduceAcceptedPartOrComplete(@TempDir Path directory) throws Exception {
        Path source = Files.write(directory.resolve("source.bin"), CONTENT);
        Path receiptPath = directory.resolve("upload.json");
        Path result = directory.resolve("result.json");
        try (var fixture = new Fixture()) {
            pauseAfterFirstPart(fixture, directory, source, receiptPath, result);
            Files.writeString(source, "abcdEFGH");
            var changed = process(fixture, directory, multipart(source, receiptPath, result, true));
            assertThat(changed.status()).isNotZero();
            assertThat(changed.stdout()).isEmpty();
            var uncertain = MultipartReceipt.fromJson(Files.readString(receiptPath));
            assertThat(uncertain.acceptedBytes()).isEqualTo(PART);
            assertThat(uncertain.partAttempted()).isEqualTo(2);
            assertThat(fixture.parts).containsExactly("abcd", "EFGH");
            assertThat(fixture.completes).hasValue(0);
            assertThat(Files.exists(result)).isFalse();
        }
    }

    @Test
    void uncertainCompletionPersistsIntentAndCannotResumeOrAbort(@TempDir Path directory) throws Exception {
        Path source = Files.write(directory.resolve("source.bin"), CONTENT);
        Path receiptPath = directory.resolve("upload.json");
        Path result = directory.resolve("result.json");
        try (var fixture = new Fixture()) {
            fixture.failComplete.set(true);
            var failed = process(fixture, directory, multipart(source, receiptPath, result, false));
            assertThat(failed.status()).isNotZero();
            assertThat(failed.stdout()).isEmpty();
            assertThat(failed.stderr()).doesNotContain(TOKEN);
            var uncertain = MultipartReceipt.fromJson(Files.readString(receiptPath));
            assertThat(uncertain.acceptedBytes()).isEqualTo(CONTENT.length);
            assertThat(uncertain.completionAttempted()).isTrue();
            assertThat(Files.exists(result)).isFalse();
            int grants = fixture.grants.get();
            assertThat(process(fixture, directory, multipart(source, receiptPath, result, true)).status()).isNotZero();
            assertThat(process(fixture, directory, abort(receiptPath)).status()).isNotZero();
            assertThat(fixture.grants).hasValue(grants);
            assertThat(fixture.completes).hasValue(1);
            assertThat(fixture.aborts).hasValue(0);
        }
    }

    private static void pauseAfterFirstPart(Fixture fixture, Path directory, Path source, Path receipt, Path result)
            throws Exception {
        fixture.blockGrant.set(3);
        var child = start(fixture, directory, multipart(source, receipt, result, false));
        try {
            assertThat(fixture.blocked.await(15, TimeUnit.SECONDS)).isTrue();
            var saved = MultipartReceipt.fromJson(Files.readString(receipt));
            assertThat(saved.acceptedBytes()).isEqualTo(PART);
            assertThat(saved.partAttempted()).isNull();
            assertThat(fixture.parts).containsExactly("abcd");
        } finally {
            child.process().destroyForcibly();
            child.process().waitFor(5, TimeUnit.SECONDS);
            fixture.release.countDown();
        }
    }

    private static String[] single(Path source, Path result) {
        return new String[]{"--file-action", "upload", "--file-path", OBJECT, "--file-source", source.toString(),
                "--file-upload-mode", "single", "--file-result-receipt", result.toString()};
    }

    private static String[] multipart(Path source, Path receipt, Path result, boolean resume) {
        return new String[]{"--file-action", "upload", "--file-path", OBJECT, "--file-source", source.toString(),
                "--file-upload-mode", "multipart", "--file-content-type", "audio/wav",
                "--file-upload-receipt", receipt.toString(), "--file-result-receipt", result.toString(),
                "--file-resume", Boolean.toString(resume)};
    }

    private static String[] abort(Path receipt) {
        return new String[]{"--file-action", "abort-upload", "--file-path", OBJECT,
                "--file-upload-receipt", receipt.toString()};
    }

    private record ProcessReceipt(int status, String stdout, String stderr) {}

    private record Child(Process process, Path stdout, Path stderr) {}

    private static ProcessReceipt process(Fixture fixture, Path directory, String... flags) throws Exception {
        var child = start(fixture, directory, flags);
        if (!child.process().waitFor(20, TimeUnit.SECONDS)) {
            child.process().destroyForcibly();
            throw new IllegalStateException("CLI FILE upload process did not exit");
        }
        return new ProcessReceipt(child.process().exitValue(), Files.readString(child.stdout()),
                Files.readString(child.stderr()));
    }

    private static Child start(Fixture fixture, Path directory, String... flags) throws IOException {
        Path stdout = Files.createTempFile(directory, "stdout-", ".txt");
        Path stderr = Files.createTempFile(directory, "stderr-", ".txt");
        String runtime = Arrays.stream(System.getProperty("java.class.path").split(
                java.util.regex.Pattern.quote(java.io.File.pathSeparator)))
                .filter(path -> !path.contains("logback-classic") && !path.contains("logback-core"))
                .collect(java.util.stream.Collectors.joining(java.io.File.pathSeparator));
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-Darrow.allocation.manager.type=Unsafe",
                "-cp", runtime, PangrovaCli.class.getName(), "--host", "127.0.0.1", "--port",
                Integer.toString(fixture.coordinator.getAddress().getPort()), "--token", "upload-fixture",
                "--file-kind", "stages", "--file-catalog", "lake", "--file-schema", "raw", "--file-space", "media",
                "--file-worker-origins", fixture.origin, "--file-allow-plain-http", "true", "--file-chunk-bytes", "2"));
        command.addAll(List.of(flags));
        var child = new ProcessBuilder(command).redirectOutput(stdout.toFile()).redirectError(stderr.toFile()).start();
        child.getOutputStream().close();
        return new Child(child, stdout, stderr);
    }

    private static final class Fixture implements AutoCloseable {
        private final HttpServer coordinator;
        private final HttpServer worker;
        private final String origin;
        private final AtomicInteger grants = new AtomicInteger();
        private final AtomicInteger blockGrant = new AtomicInteger(-1);
        private final CountDownLatch blocked = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final AtomicBoolean failPart = new AtomicBoolean();
        private final AtomicBoolean failComplete = new AtomicBoolean();
        private final AtomicInteger completes = new AtomicInteger();
        private final AtomicInteger aborts = new AtomicInteger();
        private final List<byte[]> singleBodies = new CopyOnWriteArrayList<>();
        private final List<String> parts = new CopyOnWriteArrayList<>();

        Fixture() throws IOException {
            worker = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            origin = "http://127.0.0.1:" + worker.getAddress().getPort();
            worker.createContext("/v1/file-space/", this::worker);
            worker.start();
            coordinator = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            coordinator.createContext("/v1/stages/lake/raw/media/files/access", exchange -> {
                assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer upload-fixture");
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                assertThat(body.get("operation").textValue()).isEqualTo("write");
                int count = grants.incrementAndGet();
                if (blockGrant.compareAndSet(count, -1)) {
                    blocked.countDown();
                    try {
                        release.await(15, TimeUnit.SECONDS);
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                }
                json(exchange, 200, Map.of("path", OBJECT, "operation", "write", "workerUrl", origin,
                        "descriptor", "grant-" + count, "signature", "fixture-signature",
                        "expiresAtEpochMillis", Instant.now().plusSeconds(60).toEpochMilli()));
            });
            coordinator.start();
        }

        private void worker(HttpExchange exchange) throws IOException {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isNull();
            String path = exchange.getRequestURI().getPath();
            if (path.endsWith("/object")) {
                assertThat(exchange.getRequestMethod()).isEqualTo("PUT");
                byte[] body = exchange.getRequestBody().readAllBytes();
                singleBodies.add(body);
                json(exchange, 200, stat(body.length));
            } else if (path.endsWith("/begin")) {
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                json(exchange, 200, Map.of("uploadId", TOKEN, "partSize", PART,
                        "descriptor", body.get("descriptor").textValue(), "signature", body.get("signature").textValue(),
                        "expiresAtEpochMillis", Instant.now().plusSeconds(300).toEpochMilli()));
            } else if (path.endsWith("/part")) {
                byte[] body = exchange.getRequestBody().readAllBytes();
                parts.add(new String(body, StandardCharsets.US_ASCII));
                if (failPart.get()) json(exchange, 503, Map.of("code", "UNAVAILABLE"));
                else json(exchange, 200, Map.of("partNumber", parts.size(), "etag", "part-" + parts.size(),
                        "size", body.length));
            } else if (path.endsWith("/complete")) {
                completes.incrementAndGet();
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                assertThat(body.get("parts").size()).isEqualTo(2);
                if (failComplete.get()) json(exchange, 503, Map.of("code", "UNAVAILABLE"));
                else json(exchange, 200, stat(CONTENT.length));
            } else {
                assertThat(exchange.getRequestMethod()).isEqualTo("DELETE");
                aborts.incrementAndGet();
                exchange.sendResponseHeaders(204, -1);
                exchange.close();
            }
        }

        @Override public void close() {
            release.countDown();
            coordinator.stop(0);
            worker.stop(0);
        }
    }

    private static Map<String, Object> stat(long size) {
        var fields = new LinkedHashMap<String, Object>();
        fields.put("path", OBJECT);
        fields.put("size", size);
        fields.put("lastModified", Instant.EPOCH.toString());
        fields.put("etag", "uploaded-tag");
        fields.put("contentType", "application/octet-stream");
        fields.put("providerVersion", "uploaded-current");
        fields.put("md5", null);
        fields.put("immutableVersionId", "uploaded-current");
        return fields;
    }

    private static void json(HttpExchange exchange, int status, Object value) throws IOException {
        byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (exchange) {
            exchange.getResponseBody().write(bytes);
        }
    }
}
