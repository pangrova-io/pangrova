package org.pangrova.client.cli;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.FileRangeCheckpoint;
import org.pangrova.client.http.FileVersion;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.json.JsonMapperFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class CliFileDownloadTest {
    private static final String OBJECT = "media/audio.bin";
    private static final String VERSION = "observed-current-version";
    private static final String TAG = "fixture-tag";
    private static final byte[] CONTENT = "abcdefghijkl".getBytes(StandardCharsets.US_ASCII);

    @Test
    void independentProcessesResumeOnlyConfirmedWindowsAndCompleteWithoutAnyRequest(@TempDir Path directory)
            throws Exception {
        Path target = directory.resolve("download.part");
        Path checkpoint = directory.resolve("checkpoint.json");
        try (var fixture = new RangeFixture(CONTENT.length, CONTENT)) {
            fixture.failStart.set(4);
            var failed = download(fixture, directory, target, checkpoint, false, 4);
            assertThat(failed.status()).isNotZero();
            assertThat(failed.stdout()).isEmpty();
            var confirmed = FileRangeCheckpoint.fromJson(Files.readString(checkpoint));
            assertThat(confirmed.nextOffset()).isEqualTo(4);
            assertThat(Files.size(target)).isBetween(4L, 8L);
            // A prior process may have forced an unconfirmed suffix before its checkpoint replacement.
            if (Files.size(target) == 4) Files.write(target, new byte[]{99}, StandardOpenOption.APPEND);
            int before = fixture.grants.size();
            var restored = download(fixture, directory, target, checkpoint, true, 4);
            assertThat(restored.status()).isZero();
            assertThat(FileRangeCheckpoint.fromJson(restored.stdout()).complete()).isTrue();
            assertThat(Files.readAllBytes(target)).isEqualTo(CONTENT);
            if (Files.getFileStore(target).supportsFileAttributeView("posix")) {
                var ownerOnly = java.nio.file.attribute.PosixFilePermissions.fromString("rw-------");
                assertThat(Files.getPosixFilePermissions(target)).isEqualTo(ownerOnly);
                assertThat(Files.getPosixFilePermissions(checkpoint)).isEqualTo(ownerOnly);
            }
            assertThat(fixture.grants.subList(before, fixture.grants.size())).containsExactly("read", "read");
            assertThat(fixture.ranges).containsExactly(0L, 4L, 4L, 8L);
            int finished = fixture.grants.size();
            var complete = download(fixture, directory, target, checkpoint, true, 4);
            assertThat(complete.status()).isZero();
            assertThat(FileRangeCheckpoint.fromJson(complete.stdout()).complete()).isTrue();
            assertThat(fixture.grants).hasSize(finished);
        }
    }

    @Test
    void resumeChangedCurrentVersionDoesNotRestatOrAdvanceAndExistingFilesRemainProtected(@TempDir Path directory)
            throws Exception {
        Path target = directory.resolve("download.part");
        Path checkpoint = directory.resolve("checkpoint.json");
        try (var fixture = new RangeFixture(CONTENT.length, CONTENT)) {
            fixture.failStart.set(4);
            assertThat(download(fixture, directory, target, checkpoint, false, 4).status()).isNotZero();
            var saved = Files.readString(checkpoint);
            int prior = fixture.grants.size();
            assertThat(download(fixture, directory, target, checkpoint, false, 4).status()).isNotZero();
            assertThat(fixture.grants).hasSize(prior);
            try (var owner = FileChannel.open(target, StandardOpenOption.WRITE); var lock = owner.lock()) {
                assertThat(download(fixture, directory, target, checkpoint, true, 4).status()).isNotZero();
                assertThat(fixture.grants).hasSize(prior);
            }
            Path lockPath = checkpoint.resolveSibling(checkpoint.getFileName() + ".lock");
            try (var owner = FileChannel.open(lockPath, StandardOpenOption.WRITE); var lock = owner.lock()) {
                assertThat(download(fixture, directory, target, checkpoint, true, 4).status()).isNotZero();
                assertThat(fixture.grants).hasSize(prior);
            }
            try (var ownedTarget = FileChannel.open(target, StandardOpenOption.WRITE)) {
                ownedTarget.position(8).write(ByteBuffer.wrap(new byte[]{0}));
            }
            assertThat(Files.size(target)).isEqualTo(9);
            assertThat(download(fixture, directory, target, checkpoint, true, 4).status()).isNotZero();
            assertThat(Files.size(target)).isEqualTo(9);
            assertThat(fixture.grants).hasSize(prior);
            // Restore the known test-owned one-window unconfirmed suffix before checking a changed provider version.
            try (var ownedTarget = FileChannel.open(target, StandardOpenOption.WRITE)) {
                ownedTarget.truncate(8);
            }
            fixture.current.set("different-current-version");
            var changed = download(fixture, directory, target, checkpoint, true, 4);
            assertThat(changed.status()).isNotZero();
            assertThat(changed.stdout()).isEmpty();
            assertThat(Files.readString(checkpoint)).isEqualTo(saved);
            assertThat(fixture.grants.subList(prior, fixture.grants.size())).containsExactly("read");
            assertThat(Files.size(target)).isEqualTo(4);
        }
    }

    @Test
    void actualSparseHundredGiBResumeUsesBoundedWindowsAndLoadsRealPng(@TempDir Path directory) throws Exception {
        long confirmed = 100L * 1024 * 1024 * 1024;
        int tailLength = 512 * 1024;
        int window = 256 * 1024;
        byte[] tail = new byte[tailLength];
        var image = new java.awt.image.BufferedImage(3, 3, java.awt.image.BufferedImage.TYPE_INT_RGB);
        image.setRGB(1, 1, 0x123456);
        var png = new ByteArrayOutputStream();
        assertThat(javax.imageio.ImageIO.write(image, "png", png)).isTrue();
        System.arraycopy(png.toByteArray(), 0, tail, 0, png.size());
        tail[tail.length - 1] = 42;
        Path target = directory.resolve("large.part");
        Path checkpoint = directory.resolve("large-checkpoint.json");
        try (var fixture = new RangeFixture(confirmed + tailLength, tail)) {
            var observed = process(fixture, directory, "--file-action", "stat", "--file-path", OBJECT);
            assertThat(observed.status()).isZero();
            var version = JsonMapperFactory.create().readValue(observed.stdout(), FileVersion.class);
            assertThat(version.size()).isEqualTo(confirmed + tailLength);
            try (var output = FileChannel.open(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
                output.position(confirmed - 1).write(ByteBuffer.wrap(new byte[]{0}));
                output.force(true);
            }
            // Seed an application-confirmed sparse prefix, not a physical 100 GiB transfer claim.
            var restored = FileRangeCheckpoint.begin(version).advance(0, confirmed);
            Files.writeString(checkpoint, restored.toJson(), StandardOpenOption.CREATE_NEW);
            var result = download(fixture, directory, target, checkpoint, true, window);
            assertThat(result.status()).isZero();
            assertThat(FileRangeCheckpoint.fromJson(result.stdout()).complete()).isTrue();
            assertThat(Files.size(target)).isEqualTo(confirmed + tailLength);
            assertThat(fixture.grants).containsExactly("head", "read", "read");
            assertThat(fixture.ranges).containsExactly(confirmed, confirmed + window);
            try (var data = FileChannel.open(target, StandardOpenOption.READ)) {
                data.position(confirmed);
                var decoded = javax.imageio.ImageIO.read(Channels.newInputStream(data));
                assertThat(decoded.getRGB(1, 1) & 0xFFFFFF).isEqualTo(0x123456);
            }
            try (var data = FileChannel.open(target, StandardOpenOption.READ)) {
                data.position(confirmed);
                var bytes = ByteBuffer.allocate(tailLength);
                while (bytes.hasRemaining()) assertThat(data.read(bytes)).isPositive();
                assertThat(Sha256Digests.sha256Hex(bytes.array())).isEqualTo(Sha256Digests.sha256Hex(tail));
            }
        }
    }

    @Test
    void emptyObjectCreatesCompleteCheckpointWithoutRangeAndWithoutOverwritingOtherFiles(@TempDir Path directory)
            throws Exception {
        Path target = directory.resolve("empty.part");
        Path checkpoint = directory.resolve("empty-checkpoint.json");
        try (var fixture = new RangeFixture(0, new byte[0])) {
            var receipt = download(fixture, directory, target, checkpoint, false, 8);
            assertThat(receipt.status()).isZero();
            assertThat(FileRangeCheckpoint.fromJson(receipt.stdout()).complete()).isTrue();
            assertThat(Files.size(target)).isZero();
            assertThat(fixture.grants).containsExactly("head");
            assertThat(fixture.ranges).isEmpty();
            var again = download(fixture, directory, target, checkpoint, true, 8);
            assertThat(again.status()).isZero();
            assertThat(fixture.grants).containsExactly("head");
        }
    }

    private record ProcessReceipt(int status, String stdout) {}

    private static ProcessReceipt download(RangeFixture fixture, Path directory, Path target, Path checkpoint,
            boolean resume, int window) throws Exception {
        return process(fixture, directory, "--file-action", "download", "--file-path", OBJECT,
                "--file-destination", target.toString(), "--file-checkpoint", checkpoint.toString(),
                "--file-resume", Boolean.toString(resume), "--file-window-bytes", Integer.toString(window));
    }

    private static ProcessReceipt process(RangeFixture fixture, Path directory, String... flags) throws Exception {
        Path stdout = Files.createTempFile(directory, "stdout-", ".txt");
        Path stderr = Files.createTempFile(directory, "stderr-", ".txt");
        String runtime = Arrays.stream(System.getProperty("java.class.path").split(
                java.util.regex.Pattern.quote(java.io.File.pathSeparator)))
                .filter(path -> !path.contains("logback-classic") && !path.contains("logback-core"))
                .collect(java.util.stream.Collectors.joining(java.io.File.pathSeparator));
        var command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "--add-opens=java.base/java.nio=ALL-UNNAMED", "-Darrow.allocation.manager.type=Unsafe",
                "-Djava.awt.headless=true", "-cp", runtime, PangrovaCli.class.getName(), "--host", "127.0.0.1", "--port",
                Integer.toString(fixture.coordinator.getAddress().getPort()), "--token", "download-fixture",
                "--file-kind", "stages", "--file-catalog", "lake", "--file-schema", "raw", "--file-space", "media",
                "--file-worker-origins", fixture.origin, "--file-allow-plain-http", "true", "--file-chunk-bytes", "65536"));
        command.addAll(List.of(flags));
        var child = new ProcessBuilder(command).redirectOutput(stdout.toFile()).redirectError(stderr.toFile()).start();
        child.getOutputStream().close();
        if (!child.waitFor(20, TimeUnit.SECONDS)) {
            child.destroyForcibly();
            throw new IllegalStateException("CLI FILE download process did not exit");
        }
        return new ProcessReceipt(child.exitValue(), Files.readString(stdout));
    }

    private static final class RangeFixture implements AutoCloseable {
        private final HttpServer coordinator;
        private final HttpServer worker;
        private final String origin;
        private final long size;
        private final byte[] tail;
        private final List<String> grants = new CopyOnWriteArrayList<>();
        private final List<Long> ranges = new CopyOnWriteArrayList<>();
        private final AtomicLong failStart = new AtomicLong(-1);
        private final AtomicReference<String> current = new AtomicReference<>(VERSION);

        RangeFixture(long size, byte[] tail) throws IOException {
            this.size = size;
            this.tail = tail.clone();
            worker = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            origin = "http://127.0.0.1:" + worker.getAddress().getPort();
            worker.createContext("/v1/file-space/", this::worker);
            worker.start();
            coordinator = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            coordinator.createContext("/v1/stages/lake/raw/media/files/access", exchange -> {
                assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer download-fixture");
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                String operation = body.get("operation").textValue();
                grants.add(operation);
                json(exchange, Map.of("path", OBJECT, "operation", operation, "workerUrl", origin,
                        "descriptor", "grant-" + grants.size(), "signature", "fixture-signature",
                        "expiresAtEpochMillis", Instant.now().plusSeconds(60).toEpochMilli()));
            });
            coordinator.start();
        }

        private void worker(HttpExchange exchange) throws IOException {
            assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isNull();
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                var fields = new LinkedHashMap<String, Object>();
                fields.put("path", OBJECT);
                fields.put("size", size);
                fields.put("lastModified", Instant.EPOCH.toString());
                fields.put("etag", TAG);
                fields.put("contentType", "application/octet-stream");
                fields.put("providerVersion", current.get());
                fields.put("md5", null);
                fields.put("immutableVersionId", current.get());
                json(exchange, fields);
                return;
            }
            String range = exchange.getRequestHeaders().getFirst("Range");
            String[] bounds = range.substring("bytes=".length()).split("-");
            long start = Long.parseLong(bounds[0]);
            long stop = Long.parseLong(bounds[1]) + 1;
            ranges.add(start);
            if (!exchange.getRequestURI().getRawQuery().contains("version=" + current.get())) {
                exchange.sendResponseHeaders(412, -1);
                exchange.close();
                return;
            }
            int length = Math.toIntExact(stop - start);
            byte[] bytes = new byte[length];
            long tailStart = size - tail.length;
            long copyStart = Math.max(start, tailStart);
            long copyStop = Math.min(stop, size);
            if (copyStop > copyStart) {
                System.arraycopy(tail, Math.toIntExact(copyStart - tailStart), bytes,
                        Math.toIntExact(copyStart - start), Math.toIntExact(copyStop - copyStart));
            }
            exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + (stop - 1) + "/" + size);
            exchange.getResponseHeaders().set("ETag", "\"" + TAG + "\"");
            exchange.sendResponseHeaders(206, length);
            try (exchange) {
                if (failStart.compareAndSet(start, -1)) exchange.getResponseBody().write(bytes, 0, length / 2);
                else exchange.getResponseBody().write(bytes);
            } catch (IOException expectedShortBody) {
                // The selected normal transport interruption deliberately closes before the declared end.
            }
        }

        @Override public void close() {
            coordinator.stop(0);
            worker.stop(0);
        }
    }

    private static void json(HttpExchange exchange, Object value) throws IOException {
        byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(200, bytes.length);
        try (exchange) {
            exchange.getResponseBody().write(bytes);
        }
    }
}
