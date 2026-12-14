package org.pangrova.protocol.catalog;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.Iterator;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaimonStageFrameTest {
    @Test
    void exactUtf8BudgetRoundTripsAcrossChunkBoundaries() throws IOException {
        String value = "界".repeat(1024);
        int limit = value.getBytes(java.nio.charset.StandardCharsets.UTF_8).length + 2;
        var encoded = CompactionStageFrames.encode(value, limit);
        assertThat(encoded.size()).isEqualTo(limit);
        var wire = new ByteArrayOutputStream();
        encoded.writeTo(wire);
        byte[] payload = wire.toByteArray();
        var receiver = new CompactionStageFrames.FrameBuffer(limit);
        receiver.write(payload, 0, 997);
        receiver.write(payload, 997, payload.length - 997);
        var complete = receiver.finish();
        assertThat(complete.read(String.class)).isEqualTo(value);
        assertThatThrownBy(() -> receiver.write(0)).isInstanceOf(IOException.class);
        assertThatThrownBy(() -> CompactionStageFrames.encode(value, limit - 1)).isInstanceOf(IOException.class);
    }

    @Test
    void exactMemberKeyUsesTheSameBoundedFrame() throws IOException {
        var key = new PaimonStageExchange.MemberKey("s3://bucket/root/metadata/原始文件");
        var frame = CompactionStageFrames.value(key);
        assertThat(CompactionStageFrames.read(frame, PaimonStageExchange.MemberKey.class)).isEqualTo(key);
        assertThatThrownBy(() -> new PaimonStageExchange.MemberKey(" "))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PaimonStageExchange.MemberKey("界".repeat(11_000)))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void oversizedPageStopsSerializationBeforeEnumeratingTheFullResult() {
        var visited = new AtomicInteger();
        int population = 40_000;
        Iterator<String> page = IntStream.range(0, population).mapToObj(index -> {
            visited.incrementAndGet();
            return "row-" + index;
        }).iterator();
        assertThatThrownBy(() -> CompactionStageFrames.encode(page, 2_048)).isInstanceOf(IOException.class);
        assertThat(visited.get()).isBetween(1, population - 1);
    }
}
