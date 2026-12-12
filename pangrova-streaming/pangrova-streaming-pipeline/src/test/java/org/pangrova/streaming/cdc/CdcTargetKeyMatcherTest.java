package org.pangrova.streaming.cdc;

import org.junit.jupiter.api.Test;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.KeyField;
import org.pangrova.streaming.api.cdc.CdcDeclaredSourceEvidence.TransportKey;
import org.pangrova.streaming.api.cdc.CdcEnvelope;
import org.pangrova.streaming.api.cdc.CdcRow;
import org.pangrova.streaming.api.enums.CdcOperation;
import org.pangrova.streaming.api.enums.CdcSourceScalarType;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.primitive.VarcharType;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalInt;

import static org.assertj.core.api.Assertions.assertThat;

class CdcTargetKeyMatcherTest {
    private static final long WIDE_ID = 4_611_686_018_427_387_904L;
    private static final String DECLARATION = Sha256Digests.sha256Hex("fixture declaration");
    private static final String ENCODED = Sha256Digests.sha256Hex("fixture key");

    @Test
    void sourceAndBeforeAfterShareTheExactOrderedTargetKeyDomain() {
        var source = key(new KeyField("id", CdcSourceScalarType.INT64, false, WIDE_ID),
                new KeyField("ordinal", CdcSourceScalarType.INT32, false, 12),
                new KeyField("region", CdcSourceScalarType.STRING, false, "中文"));
        var target = List.of(new Column("region", PangrovaType.VARCHAR, OptionalInt.of(3), VarcharType.UNBOUNDED),
                new Column("id", PangrovaType.BIGINT, OptionalInt.of(1)),
                new Column("ordinal", PangrovaType.SMALLINT, OptionalInt.of(2)));
        var before = CdcRow.of(Map.of("id", new BigDecimal(Long.toString(WIDE_ID)), "ordinal", 12L,
                "region", "中文", "value", 1));
        var after = CdcRow.of(Map.of("id", (double) WIDE_ID, "ordinal", 12, "region", "中文", "value", 2));
        var observed = CdcTargetKeyMatcher.matchStableKey(source, envelope(CdcOperation.UPDATE, before, after), target)
                .orElseThrow();
        assertThat(observed.columnNames()).containsExactly("region", "id", "ordinal");
        assertThat(observed.toMap()).containsExactlyInAnyOrderEntriesOf(
                Map.of("id", WIDE_ID, "ordinal", (short) 12, "region", "中文"));
    }

    @Test
    void ordinaryInsertAndDeleteObserveTheSameTypedKey() {
        var key = key(new KeyField("id", CdcSourceScalarType.INT32, false, 1));
        var target = List.of(new Column("id", PangrovaType.BIGINT, OptionalInt.of(7)));
        var image = CdcRow.of(Map.of("id", 1, "value", "old"));
        var insert = CdcTargetKeyMatcher.matchStableKey(key, envelope(CdcOperation.INSERT, null, image), target);
        var delete = CdcTargetKeyMatcher.matchStableKey(key, envelope(CdcOperation.DELETE, image, null), target);
        assertThat(insert).contains(CdcRow.of(Map.of("id", 1L)));
        assertThat(delete).isEqualTo(insert);
    }

    @Test
    void keyChangesOrUnsupportedTargetDeclarationsHaveNoObservation() {
        var key = key(new KeyField("id", CdcSourceScalarType.INT64, false, 1L));
        var target = List.of(new Column("id", PangrovaType.BIGINT));
        var old = CdcRow.of(Map.of("id", 1L));
        var changed = CdcRow.of(Map.of("id", 2L));
        assertThat(CdcTargetKeyMatcher.matchStableKey(key, envelope(CdcOperation.UPDATE, old, changed), target))
                .isEmpty();
        assertThat(CdcTargetKeyMatcher.matchStableKey(key, envelope(CdcOperation.INSERT, null, old),
                List.of(new Column("id", PangrovaType.DOUBLE)))).isEmpty();

        var text = key(new KeyField("name", CdcSourceScalarType.STRING, false, "Alice"));
        var textRow = CdcRow.of(Map.of("name", "Alice"));
        assertThat(CdcTargetKeyMatcher.matchStableKey(text, envelope(CdcOperation.INSERT, null, textRow),
                List.of(new Column("name", PangrovaType.VARCHAR, OptionalInt.of(2), new VarcharType(8)))))
                .isEmpty();
    }

    private static TransportKey key(KeyField... fields) {
        return new TransportKey(Optional.of("fixture.Key"), DECLARATION, ENCODED, List.of(fields));
    }

    private static CdcEnvelope envelope(CdcOperation operation, CdcRow before, CdcRow after) {
        return new CdcEnvelope(operation, "raw.events", before, after, Optional.empty(), 1, Map.of());
    }
}
