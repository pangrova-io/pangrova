package org.pangrova.client.http;

import org.pangrova.client.http.file.FileRangeCheckpoint;
import org.pangrova.client.http.file.FileSpace;
import org.pangrova.client.http.file.FileLocation;
import org.pangrova.client.http.enums.FileSpaceKind;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.pangrova.client.http.authentication.ClientAuthentication;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.common.json.JsonMapperFactory;
import org.pangrova.testing.testkit.security.TestHttpsEndpoint;
import org.pangrova.testing.testkit.security.TestTlsAuthority;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ReadOnlyBufferException;
import java.nio.channels.Channels;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NonWritableChannelException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;

class FileClientTest {
    private static final FileSpace SPACE = new FileSpace(FileSpaceKind.VOLUME, "media", "raw", "landing");
    static final FileLocation LOCATION = new FileLocation(SPACE, "images/a.bin");
    static final String VERSION = "opaque-current";
    static final byte[] DATA = "hello-world".getBytes(StandardCharsets.US_ASCII);
    private static final String ACCESS = "/v1/volumes/media/raw/landing/files/access";

    @Test
    void metadataListAndConditionalReadUseSeparateAuthorizedServices() throws Exception {
        var operations = new ArrayList<String>();
        try (var fixture = new Fixture(exchange -> {
            requireIndependentWorker(exchange);
            var uri = exchange.getRequestURI();
            if (uri.getPath().endsWith("/head")) {
                assertThat(exchange.getRequestMethod()).isEqualTo("POST");
                assertThat(uri.getRawQuery()).contains("descriptor=fixture-grant", "signature=fixture-signature");
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
            } else if (uri.getPath().endsWith("/list")) {
                var request = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                assertThat(request.path("descriptor").textValue()).isEqualTo("fixture-grant");
                assertThat(request.path("signature").textValue()).isEqualTo("fixture-signature");
                assertThat(request.path("pageSize").intValue()).isEqualTo(3);
                assertThat(request.get("pageToken").isNull()).isTrue();
                json(exchange, 200, Map.of("files", List.of(stat(LOCATION.path(), DATA.length)),
                        "nextPageToken", "next-page"));
            } else {
                assertThat(exchange.getRequestMethod()).isEqualTo("GET");
                assertThat(uri.getRawQuery()).contains("version=" + VERSION);
                assertThat(exchange.getRequestHeaders().getFirst("Range")).isEqualTo("bytes=2-8");
                assertThat(exchange.getRequestHeaders().getFirst("If-Match")).isEqualTo("\"file-tag\"");
                assertThat(exchange.getRequestHeaders().getFirst("Accept-Encoding")).isEqualTo("identity");
                range(exchange, DATA.length, 2, 9, false);
            }
        }, operations::add);
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(3)))) {
            var version = files.stat(LOCATION);
            assertThat(version.version()).isEqualTo(VERSION);
            assertThat(files.metadata(LOCATION).immutableVersionId()).isEqualTo(VERSION);
            assertThat(version.size()).isEqualTo(DATA.length);
            var listing = files.listPage(SPACE, "", null, 3);
            assertThat(listing.files()).extracting(org.pangrova.filesystem.api.object.FileStat::path)
                    .containsExactly(LOCATION.path());
            assertThat(listing.nextPageToken()).isEqualTo("next-page");
            var output = new ByteArrayOutputStream();
            try (var reader = files.openRange(version, 2, 9)) {
                byte[] buffer = new byte[32];
                int count;
                while ((count = reader.read(buffer, 0, buffer.length)) >= 0) {
                    assertThat(count).isBetween(1, 3);
                    output.write(buffer, 0, count);
                }
            }
            assertThat(output.toString(StandardCharsets.US_ASCII)).isEqualTo("llo-wor");
            assertThat(operations).containsExactly("head", "head", "list", "read");
            assertThat(fixture.workerCalls).hasValue(4);
        }
    }

    @Test
    void largeRangeTransfersThroughOneBoundedBufferWithoutAccumulation() throws Exception {
        int bytes = 32 * 1024 * 1024;
        int chunk = 32 * 1024;
        var largest = new AtomicInteger();
        var transferred = new java.util.concurrent.atomic.AtomicLong();
        try (var fixture = new Fixture(exchange -> {
            requireIndependentWorker(exchange);
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), bytes));
                return;
            }
            exchange.getResponseHeaders().set("Content-Range", "bytes 0-" + (bytes - 1) + "/" + bytes);
            exchange.getResponseHeaders().set("ETag", "\"file-tag\"");
            exchange.sendResponseHeaders(206, bytes);
            byte[] block = new byte[chunk];
            try (exchange) {
                for (int sent = 0; sent < bytes; sent += block.length) exchange.getResponseBody().write(block);
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(chunk, Duration.ofSeconds(15)))) {
            var version = files.stat(LOCATION);
            try (var reader = files.openRange(version)) {
                OutputStream sink = new OutputStream() {
                    @Override public void write(int value) { transferred.incrementAndGet(); }
                    @Override public void write(byte[] bytes, int offset, int length) {
                        largest.accumulateAndGet(length, Math::max);
                        transferred.addAndGet(length);
                    }
                };
                assertThat(reader.transferTo(sink)).isEqualTo(bytes);
                assertThat(reader.read(new byte[1], 0, 1)).isEqualTo(-1);
            }
            assertThat(transferred).hasValue(bytes);
            assertThat(largest.get()).isLessThanOrEqualTo(chunk);
            assertThat(fixture.workerCalls).hasValue(2);
        }
    }

    @Test
    void malformedRangeIsRejectedBeforeBodyAndNoReplayOccurs() throws Exception {
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
            } else {
                range(exchange, DATA.length, 2, 5, true);
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(3)))) {
            var version = files.stat(LOCATION);
            assertThatThrownBy(() -> files.openRange(version, 2, 5))
                    .isInstanceOf(PangrovaProtocolException.class);
            assertThat(fixture.workerCalls).hasValue(2);
        }
    }

    @Test
    void transferEncodingWithContentLengthIsRejectedBeforeBodyDelivery() throws Exception {
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
                return;
            }
            exchange.getResponseHeaders().set("Content-Range", "bytes 0-10/11");
            exchange.getResponseHeaders().set("ETag", "\"file-tag\"");
            exchange.getResponseHeaders().set("Content-Length", Integer.toString(DATA.length));
            exchange.sendResponseHeaders(206, 0);
            try (exchange) {
                exchange.getResponseBody().write(DATA);
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(3)))) {
            var version = files.stat(LOCATION);
            assertThatThrownBy(() -> files.openRange(version))
                    .isInstanceOf(PangrovaProtocolException.class);
            assertThat(fixture.workerCalls).hasValue(2);
        }
    }

    @Test
    void metadataControlResponseAndLocalBoundsAreActuallyBounded() throws Exception {
        try (var fixture = new Fixture(exchange -> {
            byte[] oversized = new byte[FileWire.METADATA_BYTES + 1];
            exchange.sendResponseHeaders(200, oversized.length);
            try (exchange) {
                exchange.getResponseBody().write(oversized);
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(3)))) {
            assertThatThrownBy(() -> files.listPage(SPACE, "", null, 1001))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> files.listPage(SPACE, "", "", 2))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(fixture.grantCalls).hasValue(0);
            assertThatThrownBy(() -> files.metadata(LOCATION)).isInstanceOf(PangrovaProtocolException.class);
            assertThat(fixture.workerCalls).hasValue(1);
        }
    }

    @Test
    void deadlineClosesBlockedBodyRatherThanWaitingForCallerRead() throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
                return;
            }
            exchange.getResponseHeaders().set("Content-Range", "bytes 0-10/11");
            exchange.getResponseHeaders().set("ETag", "\"file-tag\"");
            exchange.sendResponseHeaders(206, DATA.length);
            try (exchange) {
                exchange.getResponseBody().write(DATA, 0, 2);
                exchange.getResponseBody().flush();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(2, Duration.ofSeconds(1)))) {
            var version = files.stat(LOCATION);
            try (var reader = files.openRange(version)) {
                byte[] buffer = new byte[2];
                assertThat(reader.read(buffer, 0, buffer.length)).isEqualTo(2);
                assertTimeoutPreemptively(Duration.ofSeconds(3), () ->
                        assertThatThrownBy(() -> reader.read(buffer, 0, buffer.length))
                                .isInstanceOf(PangrovaConnectionException.class));
            } finally {
                release.countDown();
            }
            assertThat(fixture.workerCalls).hasValue(2);
        } finally {
            release.countDown();
        }
    }

    @Test
    void closingRestOwnerSealsEveryWorkerScopeAndItsActiveReaders() throws Exception {
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
            } else {
                range(exchange, DATA.length, 0, DATA.length, false);
            }
        }, operation -> {});
                var rest = fixture.rest()) {
            var config = fixture.config(2, Duration.ofSeconds(3));
            var first = rest.files(config);
            var second = rest.files(config);
            var version = first.stat(LOCATION);
            try (var reader = first.openRange(version);
                    var channel = second.openSeekable(version, 2, 2)) {
                assertThat(reader.read(new byte[2], 0, 2)).isEqualTo(2);
                rest.close();
                assertThat(channel.isOpen()).isFalse();
                assertThatThrownBy(() -> reader.read(new byte[2], 0, 2)).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> first.stat(LOCATION)).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> rest.files(config)).isInstanceOf(IllegalStateException.class);
            }
            assertThat(fixture.grantCalls).hasValue(2);
        }
    }

    @Test
    void closingFacadeSealsActiveReaderAndNewGrants() throws Exception {
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
            } else {
                range(exchange, DATA.length, 0, DATA.length, false);
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(2, Duration.ofSeconds(3)))) {
            var version = files.stat(LOCATION);
            try (var reader = files.openRange(version)) {
                assertThat(reader.read(new byte[2], 0, 2)).isEqualTo(2);
                files.close();
                assertThatThrownBy(() -> reader.read(new byte[2], 0, 2)).isInstanceOf(IllegalStateException.class);
                assertThatThrownBy(() -> files.stat(LOCATION)).isInstanceOf(IllegalStateException.class);
            }
            assertThat(fixture.grantCalls).hasValue(2);
        }
    }

    @Test
    void explicitWorkerCaPerformsActualTlsHandshake(@TempDir Path directory) throws Exception {
        try (var authority = new TestTlsAuthority(directory)) {
            var identity = authority.issue("file-worker", "localhost", false);
            var https = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            https.setHttpsConfigurator(new HttpsConfigurator(TestHttpsEndpoint.serverContext(authority.root(), identity)));
            try (var fixture = new Fixture(https, "https://localhost:", exchange -> {
                requireIndependentWorker(exchange);
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
            }, operation -> {});
                    var rest = fixture.rest()) {
                var policy = new FileTransportConfig(Set.of(fixture.origin), Duration.ofSeconds(3),
                        128, authority.root(), false);
                try (var files = rest.files(policy)) {
                    assertThat(files.stat(LOCATION).version()).isEqualTo(VERSION);
                }
                assertThat(fixture.workerCalls).hasValue(1);
            }
        }
    }

    @Test
    void emptyObjectHasExactZeroLengthAndDoesNotAllocateOrReplay() throws Exception {
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), 0));
                return;
            }
            assertThat(exchange.getRequestHeaders().getFirst("Range")).isNull();
            exchange.getResponseHeaders().set("ETag", "\"file-tag\"");
            exchange.getResponseHeaders().set("Content-Length", "0");
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(4, Duration.ofSeconds(3)))) {
            try (var reader = files.openRange(files.stat(LOCATION))) {
                assertThat(reader.read(new byte[4], 0, 4)).isEqualTo(-1);
                assertThat(reader.transferTo(OutputStream.nullOutputStream())).isZero();
            }
            assertThat(fixture.workerCalls).hasValue(2);
        }
    }

    @Test
    void failedCloseRetainsExactReaderForExplicitCleanupRetry() {
        var attempts = new AtomicInteger();
        var released = new AtomicInteger();
        InputStream input = new InputStream() {
            @Override public int read() { return 1; }
            @Override public void close() throws IOException {
                if (attempts.getAndIncrement() == 0) throw new IOException("local close fixture");
            }
        };
        var reader = new FileRangeReader(input, 1, 1, System.nanoTime(),
                Duration.ofSeconds(3).toNanos(), Instant.now().plusSeconds(3), ignored -> released.incrementAndGet());
        assertThatThrownBy(reader::close).isInstanceOf(PangrovaConnectionException.class);
        assertThat(released).hasValue(0);
        assertThatThrownBy(() -> reader.read(new byte[1], 0, 1)).isInstanceOf(IllegalStateException.class);
        reader.close();
        reader.close();
        assertThat(attempts).hasValue(2);
        assertThat(released).hasValue(1);
    }

    @Test
    void checkpointResumesConfirmedOffsetsWithoutAutomaticProgressOrRequestsWhenComplete() throws Exception {
        var requested = new ArrayList<String>();
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
                return;
            }
            String header = exchange.getRequestHeaders().getFirst("Range");
            requested.add(header);
            String[] bounds = header.substring("bytes=".length()).split("-");
            range(exchange, DATA.length, Integer.parseInt(bounds[0]), Integer.parseInt(bounds[1]) + 1, false);
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(2, Duration.ofSeconds(3)))) {
            var checkpoint = FileRangeCheckpoint.begin(files.stat(LOCATION), 2, 9);
            var output = new ByteArrayOutputStream();
            for (int i = 0; i < 3; i++) {
                var window = checkpoint.nextWindow(3).orElseThrow();
                try (var reader = files.openCheckpoint(checkpoint, 3).orElseThrow()) {
                    assertThat(reader.transferTo(output)).isEqualTo(window.stop() - window.start());
                }
                assertThat(checkpoint.nextOffset()).isEqualTo(window.start());
                checkpoint = FileRangeCheckpoint.fromJson(
                        checkpoint.advance(window.start(), window.stop()).toJson());
            }
            assertThat(checkpoint.complete()).isTrue();
            assertThat(files.openCheckpoint(checkpoint, 3)).isEmpty();
            assertThat(output.toString(StandardCharsets.US_ASCII)).isEqualTo("llo-wor");
            assertThat(requested).containsExactly("bytes=2-4", "bytes=5-7", "bytes=8-8");
            assertThat(fixture.grantCalls).hasValue(4);
            assertThat(fixture.workerCalls).hasValue(4);
        }
    }

    @Test
    void seekableChannelReusesOneWindowAndHonorsStandardCursorAndReadBounds() throws Exception {
        var ranges = new java.util.concurrent.CopyOnWriteArrayList<String>();
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
                return;
            }
            String header = exchange.getRequestHeaders().getFirst("Range");
            ranges.add(header);
            String[] bounds = header.substring("bytes=".length()).split("-");
            range(exchange, DATA.length, Integer.parseInt(bounds[0]), Integer.parseInt(bounds[1]) + 1, false);
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(2, Duration.ofSeconds(3)))) {
            var version = files.stat(LOCATION);
            assertThatThrownBy(() -> files.openSeekable(version, 0, 3)).isInstanceOf(IllegalArgumentException.class);
            try (var channel = files.openSeekable(version, 4, 3)) {
                assertThat(channel.size()).isEqualTo(DATA.length);
                assertThat(ranges).isEmpty();
                assertThat(read(channel, 12)).isEqualTo("hel");
                assertThat(read(channel, 12)).isEqualTo("l");
                assertThat(ranges).containsExactly("bytes=0-3");
                channel.position(1);
                assertThat(read(channel, 2)).isEqualTo("el");
                assertThat(ranges).hasSize(1);
                channel.position(5);
                assertThat(read(channel, 32)).isEqualTo("-wo");
                assertThat(channel.position()).isEqualTo(8);
                assertThat(ranges).containsExactly("bytes=0-3", "bytes=4-7");
                channel.position(100);
                assertThat(channel.read(ByteBuffer.allocate(1))).isEqualTo(-1);
                assertThat(channel.read(ByteBuffer.allocate(0))).isZero();
                assertThatThrownBy(() -> channel.read(ByteBuffer.allocate(1).asReadOnlyBuffer()))
                        .isInstanceOf(ReadOnlyBufferException.class);
                assertThatThrownBy(() -> channel.write(ByteBuffer.allocate(1)))
                        .isInstanceOf(NonWritableChannelException.class);
                assertThat(ranges).hasSize(2);
                files.close();
                assertThat(channel.isOpen()).isFalse();
                assertThatThrownBy(channel::position).isInstanceOf(ClosedChannelException.class);
            }
        }
    }

    @Test
    void seekableFailedWindowDoesNotCommitCursorOrSilentlyRestat() throws Exception {
        var requests = new AtomicInteger();
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
                return;
            }
            if (requests.getAndIncrement() == 0) {
                range(exchange, DATA.length, 0, 4, false);
            } else {
                json(exchange, 412, Map.of("message", "Observed current version changed"));
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(2, Duration.ofSeconds(3)));
                var channel = files.openSeekable(files.stat(LOCATION), 4, 4)) {
            assertThat(read(channel, 4)).isEqualTo("hell");
            assertThat(channel.position()).isEqualTo(4);
            ByteBuffer target = ByteBuffer.allocate(4);
            assertThatThrownBy(() -> channel.read(target)).isInstanceOf(IOException.class);
            assertThat(target.position()).isZero();
            assertThat(channel.position()).isEqualTo(4);
            assertThat(requests).hasValue(2);
            assertThat(fixture.grantCalls).hasValue(3);
        }
    }

    @Test
    void realJdkImageLoaderReadsPngAt64BitLogicalOffsetWithoutWholeObjectAllocation() throws Exception {
        long offset = 100L * 1024 * 1024 * 1024 + 12345;
        int window = 64 * 1024;
        var image = new java.awt.image.BufferedImage(2, 2, java.awt.image.BufferedImage.TYPE_INT_RGB);
        image.setRGB(1, 1, 0x12AB34);
        var bytes = new ByteArrayOutputStream();
        assertThat(javax.imageio.ImageIO.write(image, "PNG", bytes)).isTrue();
        byte[] png = bytes.toByteArray();
        long logicalSize = offset + png.length;
        var largest = new AtomicInteger();
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), logicalSize));
                return;
            }
            String[] bounds = exchange.getRequestHeaders().getFirst("Range").substring("bytes=".length()).split("-");
            long start = Long.parseLong(bounds[0]);
            long stop = Long.parseLong(bounds[1]) + 1;
            int length = Math.toIntExact(stop - start);
            largest.accumulateAndGet(length, Math::max);
            assertThat(length).isLessThanOrEqualTo(window);
            byte[] range = new byte[length];
            long from = Math.max(start, offset);
            long to = Math.min(stop, logicalSize);
            if (to > from) {
                System.arraycopy(png, Math.toIntExact(from - offset), range,
                        Math.toIntExact(from - start), Math.toIntExact(to - from));
            }
            exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + (stop - 1) + "/" + logicalSize);
            exchange.getResponseHeaders().set("ETag", "\"file-tag\"");
            exchange.sendResponseHeaders(206, range.length);
            try (exchange) {
                exchange.getResponseBody().write(range);
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(4096, Duration.ofSeconds(3)));
                var channel = files.openSeekable(files.stat(LOCATION), window, window)) {
            assertThat(channel.size()).isEqualTo(logicalSize);
            channel.position(offset);
            assertThat(fixture.workerCalls).hasValue(1);
            var decoded = javax.imageio.ImageIO.read(Channels.newInputStream(channel));
            assertThat(decoded).isNotNull();
            assertThat(decoded.getRGB(1, 1) & 0xFFFFFF).isEqualTo(0x12AB34);
            assertThat(largest.get()).isBetween(1, window);
            assertThat(fixture.workerCalls.get()).isLessThanOrEqualTo(3);
        }
    }

    @Test
    void closingSeekableDuringAnActualWindowReadCancelsTheOwnedRange() throws Exception {
        CountDownLatch bytesSent = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        var executor = org.pangrova.common.concurrency.ManagedExecutorFactory
                .newSingleThreadExecutor("file-seekable-test");
        try (var fixture = new Fixture(exchange -> {
            if (exchange.getRequestURI().getPath().endsWith("/head")) {
                json(exchange, 200, stat(LOCATION.path(), DATA.length));
                return;
            }
            exchange.getResponseHeaders().set("Content-Range", "bytes 0-7/11");
            exchange.getResponseHeaders().set("ETag", "\"file-tag\"");
            exchange.sendResponseHeaders(206, 8);
            try (exchange) {
                exchange.getResponseBody().write(DATA, 0, 2);
                exchange.getResponseBody().flush();
                bytesSent.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(2, Duration.ofSeconds(4)));
                var channel = files.openSeekable(files.stat(LOCATION), 8, 8)) {
            var reading = executor.submit(() -> channel.read(ByteBuffer.allocate(8)));
            assertThat(bytesSent.await(2, TimeUnit.SECONDS)).isTrue();
            channel.close();
            assertThat(channel.isOpen()).isFalse();
            assertThatThrownBy(() -> reading.get(3, TimeUnit.SECONDS))
                    .isInstanceOf(java.util.concurrent.ExecutionException.class)
                    .hasCauseInstanceOf(IOException.class);
            assertThat(fixture.grantCalls).hasValue(2);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    private static String read(java.nio.channels.SeekableByteChannel channel, int capacity) throws IOException {
        ByteBuffer target = ByteBuffer.allocate(capacity);
        int count = channel.read(target);
        return count < 0 ? "" : new String(target.array(), 0, count, StandardCharsets.US_ASCII);
    }

    @Test
    void securePolicyDoesNotSilentlyEnablePlaintext() {
        assertThatThrownBy(() -> FileTransportConfig.secure(Set.of(URI.create("http://localhost:8080"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    static void requireIndependentWorker(HttpExchange exchange) {
        assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isNull();
        assertThat(exchange.getRequestHeaders().getFirst("X-Internal-Auth")).isNull();
    }

    static Map<String, Object> stat(String path, long size) {
        var fields = new HashMap<String, Object>();
        fields.put("path", path);
        fields.put("size", size);
        fields.put("lastModified", Instant.EPOCH.toString());
        fields.put("etag", "file-tag");
        fields.put("contentType", "application/octet-stream");
        fields.put("providerVersion", VERSION);
        fields.put("immutableVersionId", VERSION);
        fields.put("md5", null);
        return fields;
    }

    static void json(HttpExchange exchange, int code, Object value) throws IOException {
        byte[] bytes = JsonMapperFactory.writer().writeValueAsBytes(value);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, bytes.length);
        try (exchange) {
            exchange.getResponseBody().write(bytes);
        }
    }

    private static void range(HttpExchange exchange, int total, int start, int stop, boolean malformed)
            throws IOException {
        exchange.getResponseHeaders().set("Content-Range", "bytes " + start + "-" + (stop - 1)
                + "/" + (malformed ? total + 1 : total));
        exchange.getResponseHeaders().set("ETag", "\"file-tag\"");
        exchange.sendResponseHeaders(206, stop - start);
        try (exchange) {
            exchange.getResponseBody().write(DATA, start, stop - start);
        }
    }

    static final class Fixture implements AutoCloseable {
        private final HttpServer coordinator;
        private final HttpServer worker;
        private final URI origin;
        final AtomicInteger grantCalls = new AtomicInteger();
        final AtomicInteger workerCalls = new AtomicInteger();

        Fixture(HttpHandler workerHandler, Consumer<String> operation) throws IOException {
            this(HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0), "http://127.0.0.1:",
                    workerHandler, operation);
        }

        Fixture(HttpServer worker, String originPrefix, HttpHandler handler, Consumer<String> operation)
                throws IOException {
            this.worker = worker;
            this.origin = URI.create(originPrefix + worker.getAddress().getPort());
            worker.createContext("/v1/file-space/", exchange -> {
                workerCalls.incrementAndGet();
                handler.handle(exchange);
            });
            worker.start();
            coordinator = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            coordinator.createContext(ACCESS, exchange -> {
                grantCalls.incrementAndGet();
                assertThat(exchange.getRequestHeaders().getFirst("Authorization")).isEqualTo("Bearer file-fixture");
                var body = JsonMapperFactory.reader().readTree(exchange.getRequestBody());
                String requested = body.path("operation").textValue();
                operation.accept(requested);
                json(exchange, 200, Map.of("path", body.path("path").textValue(), "operation", requested,
                        "workerUrl", origin.toString(), "descriptor", "fixture-grant", "signature", "fixture-signature",
                        "expiresAtEpochMillis", Instant.now().plusSeconds(60).toEpochMilli()));
            });
            coordinator.start();
        }

        PangrovaRestClient rest() {
            return PangrovaRestClient.builder().coordinatorHost("127.0.0.1")
                    .coordinatorPort(coordinator.getAddress().getPort()).requestTimeout(Duration.ofSeconds(3))
                    .authentication(ClientAuthentication.bearer("file-fixture")).build();
        }

        FileTransportConfig config(int chunkBytes, Duration timeout) {
            return new FileTransportConfig(Set.of(origin), timeout, chunkBytes, null, true);
        }

        @Override public void close() {
            coordinator.stop(0);
            worker.stop(0);
        }
    }
}
