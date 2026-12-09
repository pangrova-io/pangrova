package org.pangrova.streaming.format.canal;

import org.junit.jupiter.api.Test;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.source.SourceRecord;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class CanalFlatMessageTest {

    @Test
    void officialStringImagesRestoreExactNumericColumnsWithoutReinterpretingText() {
        List<CdcEnvelope> events = decode("""
                {"type":"UPDATE","database":"raw","table":"events","es":1700000000000,
                 "sqlType":{"id":-5,"amount":3,"unsigned_id":3,"reading":8,"code":12,"status":4,"note":12},
                 "mysqlType":{"id":"bigint","amount":"decimal(38,6)","unsigned_id":"bigint unsigned",
                 "reading":"double","code":"varchar(7)","status":"enum('1','2')","note":"varchar(32)"},
                 "data":[{"id":"2","amount":"12345678901234567890.123400","unsigned_id":"18446744073709551615",
                 "reading":"12.125","code":"000123","status":"1","note":null}],
                 "old":[{"amount":"12345678901234567890.120000","reading":"11.125","note":"original"}]}
                """);
        assertThat(events).hasSize(1);
        var event = events.get(0);
        assertThat(event.after().get("id")).isEqualTo(2L);
        assertThat(event.after().get("amount").equals(new BigDecimal("12345678901234567890.123400"))).isTrue();
        assertThat(event.before().get("amount").equals(new BigDecimal("12345678901234567890.120000"))).isTrue();
        assertThat(event.after().get("unsigned_id")).isEqualTo(new BigDecimal("18446744073709551615"));
        assertThat(event.after().get("reading")).isEqualTo(new BigDecimal("12.125"));
        assertThat(event.before().get("reading")).isEqualTo(new BigDecimal("11.125"));
        assertThat(event.after().get("code")).isEqualTo("000123");
        assertThat(event.before().get("code")).isEqualTo("000123");
        assertThat(event.after().get("status")).isEqualTo("1");
        assertThat(event.before().get("status")).isEqualTo("1");
        assertThat(event.after().get("note")).isNull();
        assertThat(event.before().get("note")).isEqualTo("original");
    }

    @Test
    void unsignedValuesAcrossOneMessageKeepEveryRowIncludingWhereCanalPromotesTheTypeByValue() {
        List<CdcEnvelope> events = decode("""
                {"type":"INSERT","database":"raw","table":"events","es":1700000000000,
                 "sqlType":{"id":-5,"code":12},"mysqlType":{"id":"bigint unsigned","code":"varchar(7)"},
                 "data":[{"id":"18446744073709551615","code":"000012"},{"id":"5","code":"000003"}]}
                """);
        assertThat(events).extracting(event -> event.after().get("id"))
                .containsExactly(new BigDecimal("18446744073709551615"), 5L);
        assertThat(events).extracting(event -> event.after().get("code")).containsExactly("000012", "000003");
    }

    @Test
    void explicitJdbcNumericMetadataAlsoWorksWithOptionalMysqlBinlogMetadata() {
        var event = decode("""
                {"type":"DELETE","database":"raw","table":"events","es":1700000000000,
                 "sqlType":{"id":4,"amount":3,"code":12},
                 "data":[{"id":"7","amount":"12.3400","code":"000123"}]}
                """).get(0);
        assertThat(event.before().get("id")).isEqualTo(7);
        assertThat(event.before().get("amount").equals(new BigDecimal("12.3400"))).isTrue();
        assertThat(event.before().get("code")).isEqualTo("000123");
    }

    private static List<CdcEnvelope> decode(String message) {
        return new CanalJsonConverter().decode(new SourceRecord("fixture", 0, 1, new byte[] {1},
                message.getBytes(StandardCharsets.UTF_8), 0)).envelopes();
    }
}
