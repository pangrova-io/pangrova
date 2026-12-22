package org.pangrova.streaming.format.json;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRecordConverter;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.source.SourceRecord;
import org.pangrova.streaming.format.canal.CanalJsonConverter;
import org.pangrova.streaming.format.debezium.DebeziumJsonConverter;
import org.pangrova.streaming.format.maxwell.MaxwellJsonConverter;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class CdcJsonTypedRowTest {
    private static final String AFTER = """
            {"id":1,"amount":12345678901234567890.123400,"wide":9223372036854775808,
             "tags":["camera",null,"lidar"],"weights":{"front":1.234500,"missing":null},
             "pose":{"x":1.234567890123456789,"valid":true}}
            """;
    private static final String BEFORE = """
            {"id":1,"amount":12345678901234567890.120000,"wide":9223372036854775808,
             "tags":["camera",null,"lidar"],"weights":{"front":1.234500,"missing":null},
             "pose":{"x":1.234567890123456780,"valid":false}}
            """;
    private static final String OLD_FIELDS = """
            {"amount":12345678901234567890.120000,
             "pose":{"x":1.234567890123456780,"valid":false}}
            """;

    static Stream<Arguments> converters() {
        return Stream.of(
                Arguments.of(new DebeziumJsonConverter(), """
                        {"op":"u","before":%s,"after":%s,"source":{"db":"raw","table":"events",
                        "ts_ms":1700000000000}}
                        """.formatted(BEFORE, AFTER)),
                Arguments.of(new CanalJsonConverter(), """
                        {"type":"UPDATE","database":"raw","table":"events","es":1700000000000,
                        "data":[%s],"old":[%s]}
                        """.formatted(AFTER, OLD_FIELDS)),
                Arguments.of(new MaxwellJsonConverter(), """
                        {"database":"raw","table":"events","type":"update","ts":1700000000,
                        "data":%s,"old":%s}
                        """.formatted(AFTER, OLD_FIELDS)));
    }

    @ParameterizedTest
    @MethodSource("converters")
    void completeBeforeAndAfterKeepExactDecimalsAndNestedData(CdcRecordConverter converter, String payload) {
        var record = new SourceRecord("fixture", 0, 1, new byte[] {1},
                payload.getBytes(StandardCharsets.UTF_8), 0);
        CdcEnvelope event = converter.decode(record).envelopes().get(0);
        assertThat(event.operation()).isEqualTo(CdcOperation.UPDATE);
        assertImage(event.after().toMap(), "12345678901234567890.123400", "1.234567890123456789", true);
        assertImage(event.before().toMap(), "12345678901234567890.120000", "1.234567890123456780", false);
    }

    private static void assertImage(Map<String, Object> row, String amount, String x, boolean valid) {
        var weights = new LinkedHashMap<String, Object>();
        weights.put("front", new BigDecimal("1.234500"));
        weights.put("missing", null);
        assertThat(row.get("id")).isEqualTo(1);
        assertThat(row.get("amount")).isInstanceOf(BigDecimal.class);
        assertThat(row.get("amount").equals(new BigDecimal(amount))).isTrue();
        assertThat(row.get("wide")).isEqualTo(new BigDecimal("9223372036854775808"));
        assertThat(row.get("tags")).isEqualTo(Arrays.asList("camera", null, "lidar"));
        assertThat(row.get("weights")).isEqualTo(weights);
        assertThat(row.get("pose")).isEqualTo(Map.of("x", new BigDecimal(x), "valid", valid));
    }
}
