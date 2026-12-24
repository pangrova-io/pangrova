package org.pangrova.client.http;

import com.sun.net.httpserver.HttpExchange;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.pangrova.client.http.FileClientTest.Fixture;
import org.pangrova.common.client.exception.PangrovaConnectionException;
import org.pangrova.common.client.exception.PangrovaProtocolException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.pangrova.client.http.FileClientTest.DATA;
import static org.pangrova.client.http.FileClientTest.LOCATION;
import static org.pangrova.client.http.FileClientTest.VERSION;
import static org.pangrova.client.http.FileClientTest.json;
import static org.pangrova.client.http.FileClientTest.requireIndependentWorker;
import static org.pangrova.client.http.FileClientTest.stat;

class FilePutClientTest {
    @Test
    void singlePutAndEmptyFileUseExactLengthSignedWorkerRequests(@TempDir Path directory) throws Exception {
        Path content = Files.write(directory.resolve("binary"), DATA);
        Path empty = Files.createFile(directory.resolve("empty"));
        var operations = new java.util.concurrent.CopyOnWriteArrayList<String>();
        try (var fixture = new Fixture(exchange -> {
            requirePutHeaders(exchange);
            long length = Long.parseLong(exchange.getRequestHeaders().getFirst("Content-Length"));
            assertThat(exchange.getRequestURI().getRawQuery()).isEqualTo("length=" + length);
            assertThat(exchange.getRequestBody().readAllBytes()).isEqualTo(length == 0 ? new byte[0] : DATA);
            json(exchange, 200, stat(LOCATION.path(), length));
        }, operations::add);
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(3)))) {
            assertThat(files.putFile(LOCATION, content, DATA.length).version()).isEqualTo(VERSION);
            var source = Files.newByteChannel(empty);
            assertThat(files.putFile(LOCATION, source, 0).size()).isZero();
            assertThat(source.isOpen()).isFalse();
            assertThat(operations).containsExactly("write", "write");
            assertThat(fixture.workerCalls).hasValue(2);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {4096, 256 * 1024})
    void singlePutStreamsActualSparseFileThroughBoundedReads(int chunk, @TempDir Path directory) throws Exception {
        int size = 16 * 1024 * 1024;
        Path path = directory.resolve("large");
        try (var output = Files.newByteChannel(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            output.position(size - 1L).write(ByteBuffer.wrap(new byte[]{42}));
        }
        var largest = new AtomicInteger();
        var source = new ObservedSource(Files.newByteChannel(path), largest);
        try (var fixture = new Fixture(exchange -> {
            requirePutHeaders(exchange);
            assertThat(exchange.getRequestHeaders().getFirst("Content-Length")).isEqualTo(Integer.toString(size));
            byte[] buffer = new byte[8192];
            long total = 0;
            int count;
            int last = 0;
            try (InputStream input = exchange.getRequestBody()) {
                while ((count = input.read(buffer)) >= 0) {
                    total += count;
                    last = buffer[count - 1];
                }
            }
            assertThat(total).isEqualTo(size);
            assertThat(last).isEqualTo(42);
            json(exchange, 200, stat(LOCATION.path(), total));
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(chunk, Duration.ofSeconds(15)))) {
            assertThat(files.putFile(LOCATION, source, size).size()).isEqualTo(size);
            assertThat(largest.get()).isEqualTo(Math.min(chunk, 64 * 1024));
            assertThat(source.isOpen()).isFalse();
            assertThat(fixture.grantCalls).hasValue(1);
            assertThat(fixture.workerCalls).hasValue(1);
        }
    }

    @Test
    void invalidSinglePutSourceClosesWithoutAcquiringGrant(@TempDir Path directory) throws Exception {
        Path path = Files.write(directory.resolve("binary"), DATA);
        try (var fixture = new Fixture(exchange -> json(exchange, 500, Map.of()), operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(3)))) {
            for (long size : new long[]{-1, DATA.length - 1L, 5L * 1024 * 1024 * 1024 + 1}) {
                var source = Files.newByteChannel(path);
                assertThatThrownBy(() -> files.putFile(LOCATION, source, size))
                        .isInstanceOf(IllegalArgumentException.class);
                assertThat(source.isOpen()).isFalse();
            }
            var positioned = Files.newByteChannel(path);
            positioned.position(1);
            assertThatThrownBy(() -> files.putFile(LOCATION, positioned, DATA.length))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThat(positioned.isOpen()).isFalse();
            assertThat(fixture.grantCalls).hasValue(0);
            assertThat(fixture.workerCalls).hasValue(0);
        }
    }

    @Test
    void inconclusiveSinglePutReceiptIsNotReplayedOrRestatted(@TempDir Path directory) throws Exception {
        Path path = Files.write(directory.resolve("binary"), DATA);
        try (var fixture = new Fixture(exchange -> {
            requirePutHeaders(exchange);
            assertThat(exchange.getRequestBody().readAllBytes()).isEqualTo(DATA);
            json(exchange, 200, stat(LOCATION.path(), DATA.length + 1));
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(3)))) {
            var source = Files.newByteChannel(path);
            assertThatThrownBy(() -> files.putFile(LOCATION, source, DATA.length))
                    .isInstanceOf(PangrovaProtocolException.class);
            assertThat(source.isOpen()).isFalse();
            assertThat(fixture.grantCalls).hasValue(1);
            assertThat(fixture.workerCalls).hasValue(1);
        }
    }

    @Test
    void closeCancelsAnOutstandingSinglePutWithoutReplayingIt(@TempDir Path directory) throws Exception {
        Path path = Files.write(directory.resolve("binary"), DATA);
        var accepted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var executor = org.pangrova.common.concurrency.ManagedExecutorFactory.newSingleThreadExecutor("file-put-test");
        try (var fixture = new Fixture(exchange -> {
            requirePutHeaders(exchange);
            assertThat(exchange.getRequestBody().readAllBytes()).isEqualTo(DATA);
            accepted.countDown();
            try (exchange) {
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(10)))) {
            var source = Files.newByteChannel(path);
            var writing = executor.submit(() -> files.putFile(LOCATION, source, DATA.length));
            assertThat(accepted.await(3, TimeUnit.SECONDS)).isTrue();
            files.close();
            assertThat(source.isOpen()).isFalse();
            assertThatThrownBy(() -> writing.get(3, TimeUnit.SECONDS))
                    .isInstanceOf(java.util.concurrent.ExecutionException.class);
            assertThat(fixture.grantCalls).hasValue(1);
            assertThat(fixture.workerCalls).hasValue(1);
        } finally {
            release.countDown();
            executor.shutdownNow();
        }
    }

    @Test
    void singlePutDeadlineAfterAcceptanceDoesNotClaimRollbackOrReplay(@TempDir Path directory) throws Exception {
        Path path = Files.write(directory.resolve("binary"), DATA);
        var accepted = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        try (var fixture = new Fixture(exchange -> {
            requirePutHeaders(exchange);
            assertThat(exchange.getRequestBody().readAllBytes()).isEqualTo(DATA);
            accepted.countDown();
            try (exchange) {
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }, operation -> {});
                var rest = fixture.rest();
                var files = rest.files(fixture.config(3, Duration.ofSeconds(1)))) {
            var source = Files.newByteChannel(path);
            assertTimeoutPreemptively(Duration.ofSeconds(4), () ->
                    assertThatThrownBy(() -> files.putFile(LOCATION, source, DATA.length))
                            .isInstanceOf(PangrovaConnectionException.class));
            assertThat(accepted.getCount()).isZero();
            assertThat(source.isOpen()).isFalse();
            assertThat(fixture.grantCalls).hasValue(1);
            assertThat(fixture.workerCalls).hasValue(1);
        } finally {
            release.countDown();
        }
    }

    private static void requirePutHeaders(HttpExchange exchange) {
        requireIndependentWorker(exchange);
        assertThat(exchange.getRequestMethod()).isEqualTo("PUT");
        assertThat(exchange.getRequestURI().getPath()).isEqualTo("/v1/file-space/object");
        assertThat(exchange.getRequestHeaders().getFirst("X-Pangrova-File-Descriptor")).isEqualTo("fixture-grant");
        assertThat(exchange.getRequestHeaders().getFirst("X-Pangrova-File-Signature")).isEqualTo("fixture-signature");
        assertThat(exchange.getRequestHeaders().getFirst("Content-Type")).isEqualTo("application/octet-stream");
    }

    private record ObservedSource(java.nio.channels.SeekableByteChannel channel, AtomicInteger largest)
            implements java.nio.channels.SeekableByteChannel {
        @Override public int read(ByteBuffer target) throws IOException {
            largest.accumulateAndGet(target.remaining(), Math::max);
            return channel.read(target);
        }
        @Override public int write(ByteBuffer source) { throw new java.nio.channels.NonWritableChannelException(); }
        @Override public long position() throws IOException { return channel.position(); }
        @Override public java.nio.channels.SeekableByteChannel position(long position) throws IOException {
            channel.position(position);
            return this;
        }
        @Override public long size() throws IOException { return channel.size(); }
        @Override public java.nio.channels.SeekableByteChannel truncate(long size) {
            throw new java.nio.channels.NonWritableChannelException();
        }
        @Override public boolean isOpen() { return channel.isOpen(); }
        @Override public void close() throws IOException { channel.close(); }
    }

}
