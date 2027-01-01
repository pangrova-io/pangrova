package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Checks framework representations for detached columnar values, including nested nulls. */
class IcebergValueCoercionTest {

    @Test
    void unknownAcceptsOnlyNull() {
        assertThat(IcebergValueCoercion.coerceValue(null, Types.UnknownType.get(), "future")).isNull();
        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> IcebergValueCoercion.coerceValue("unexpected", Types.UnknownType.get(), "future"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("only NULL");
    }

    @Test
    void unknownIsAbsentFromPhysicalParquetSchema() {
        var schema = new org.apache.iceberg.Schema(
                Types.NestedField.required(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "future", Types.UnknownType.get()),
                Types.NestedField.optional(3, "value", Types.StringType.get()));
        var physical = IcebergValueCoercion.sanitizeSchemaForParquet(schema);
        assertThat(physical.columns()).extracting(Types.NestedField::name)
                .containsExactly("id", "value");
        assertThat(physical.findField(3).fieldId()).isEqualTo(3);
    }

    @Test
    void binaryBytesBecomeBufferWhileFixedBytesRemainArray() {
        byte[] bytes = {0, 1, -1};

        assertThat(IcebergValueCoercion.coerceValue(bytes, Types.BinaryType.get(), "raw"))
                .isEqualTo(ByteBuffer.wrap(bytes));
        assertThat(IcebergValueCoercion.coerceValue(bytes, Types.FixedType.ofLength(3), "digest")).isSameAs(bytes);
        assertThat(IcebergValueCoercion.coerceValue(null, Types.BinaryType.get(), "raw")).isNull();
    }

    @Test
    void timeAndMicroTimestampUseExactSdkPrecisionWithoutChangingNanoType() {
        var clock = java.time.LocalTime.of(23, 59, 59, 123_456_000);
        assertThat(IcebergValueCoercion.coerceValue(clock, Types.TimeType.get(), "clock")).isEqualTo(clock);
        assertThat(IcebergValueCoercion.coerceValue("23:59:59.123456", Types.TimeType.get(), "clock"))
                .isEqualTo(clock);
        var subMicro = clock.plusNanos(1);
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(subMicro, Types.TimeType.get(), "clock"))
                .isInstanceOf(ArithmeticException.class).hasMessageContaining("explicit precision conversion");
        var local = java.time.LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999_999_000);
        assertThat(IcebergValueCoercion.coerceValue(local, Types.TimestampType.withoutZone(), "at"))
                .isEqualTo(local);
        var nano = local.plusNanos(1);
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(nano, Types.TimestampType.withoutZone(), "at"))
                .isInstanceOf(ArithmeticException.class).hasMessageContaining("explicit precision conversion");
        assertThat(IcebergValueCoercion.coerceValue(nano, Types.TimestampNanoType.withoutZone(), "at"))
                .isEqualTo(nano);
        var offset = nano.atOffset(java.time.ZoneOffset.ofHours(8));
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(offset, Types.TimestampType.withZone(), "at"))
                .isInstanceOf(ArithmeticException.class).hasMessageContaining("explicit precision conversion");
        assertThat(IcebergValueCoercion.coerceValue(offset, Types.TimestampNanoType.withZone(), "at"))
                .isEqualTo(offset.withOffsetSameInstant(java.time.ZoneOffset.UTC));
    }

    @Test
    void declaredZonedTimestampsPreserveInstantWhileNaiveTimestampsKeepWallTime() {
        var wall = java.time.LocalDateTime.of(2026, 12, 9, 4, 5, 6, 123_456_000);
        var offset = wall.atOffset(java.time.ZoneOffset.ofHours(8));
        var utc = offset.withOffsetSameInstant(java.time.ZoneOffset.UTC);
        assertThat(IcebergValueCoercion.coerceValue(offset, Types.TimestampType.withZone(), "at")).isEqualTo(utc);
        assertThat(IcebergValueCoercion.coerceValue(utc.toLocalDateTime(), Types.TimestampType.withZone(), "at")).isEqualTo(utc);
        assertThat(IcebergValueCoercion.coerceValue(offset, Types.TimestampType.withoutZone(), "local_at")).isEqualTo(wall);
        assertThat(IcebergValueCoercion.coerceValue(wall, Types.TimestampType.withoutZone(), "local_at")).isEqualTo(wall);
    }

    @Test
    void exactIntegersBecomeSdkDecimalsWithoutChangingDeclaredDecimalPolicy() {
        var type = Types.DecimalType.of(24, 2);
        for (Object integral : List.of((byte) 42, (short) 42, 42, 42L, java.math.BigInteger.valueOf(42))) {
            assertThat(IcebergValueCoercion.coerceValue(integral, type, "amount"))
                    .isEqualTo(new BigDecimal("42.00"));
        }
        assertThat(IcebergValueCoercion.coerceValue(Long.MIN_VALUE, type, "amount"))
                .isEqualTo(new BigDecimal("-9223372036854775808.00"));
        assertThat(IcebergValueCoercion.coerceValue(new java.math.BigInteger("18446744073709551615"), type, "amount"))
                .isEqualTo(new BigDecimal("18446744073709551615.00"));
        assertThat(IcebergValueCoercion.coerceValue(0.5d, type, "amount")).isEqualTo(new BigDecimal("0.50"));
        assertThat(IcebergValueCoercion.coerceValue(0x1.0p62, type, "amount"))
                .isEqualTo(new BigDecimal("4611686018427387904.00"));
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(0.1d, type, "amount"))
                .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                .hasMessageContaining("amount");
        var fraction = new BigDecimal("0.125");
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(fraction, type, "amount"))
                .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                .hasMessageContaining("amount").hasMessageContaining("DECIMAL(24,2)");
    }

    @Test
    void wideFixedPointAdapterUsesTheActualSdkDecimalType() {
        var type = Types.DecimalType.of(30, 8);
        var source = new BigDecimal("12345678901234567890.12345678");
        var actual = (BigDecimal) IcebergValueCoercion.coerceValue(source, type, "amount");
        assertThat(actual.equals(source)).isTrue();
        assertThat(IcebergValueCoercion.coerceValue(null, type, "amount")).isNull();
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(new BigDecimal("0.000000001"), type, "amount"))
                .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                .hasMessageContaining("DECIMAL(30,8)");
    }

    @Test
    void nestedListsOfStructsCoerceValuesAndPreserveNullElements() {
        Types.StructType item = Types.StructType.of(
                Types.NestedField.optional(2, "quantity", Types.LongType.get()),
                Types.NestedField.optional(3, "label", Types.StringType.get()),
                Types.NestedField.optional(4, "payload", Types.BinaryType.get()));
        Types.ListType type = Types.ListType.ofOptional(1, item);
        List<?> input = Arrays.asList(Map.of("quantity", -7, "label", "café", "payload", new byte[] {1}), null);

        List<?> result = (List<?>) IcebergValueCoercion.coerceValue(input, type, "line_items");

        assertThat(result).hasSize(2);
        GenericRecord first = (GenericRecord) result.get(0);
        assertThat(first.getField("quantity")).isEqualTo(-7L);
        assertThat(first.getField("label")).isEqualTo("café");
        assertThat(first.getField("payload")).isEqualTo(ByteBuffer.wrap(new byte[] {1}));
        assertThat(result.get(1)).isNull();
        assertThat((List<?>) IcebergValueCoercion.coerceValue(List.of(), type, "line_items")).isEmpty();
    }

    @Test
    void mapKeysAndNestedDecimalValuesAreCoercedWithoutLosingNulls() {
        Types.MapType type = Types.MapType.ofOptional(1, 2, Types.LongType.get(),
                Types.ListType.ofOptional(3, Types.DecimalType.of(8, 2)));
        Map<Integer, Object> input = new LinkedHashMap<>();
        input.put(-7, Arrays.asList(new BigDecimal("1.2"), null));
        input.put(9, null);

        Map<?, ?> result = (Map<?, ?>) IcebergValueCoercion.coerceValue(input, type, "line_items");

        assertThat(result).hasSize(2);
        assertThat(result.containsKey(-7L)).isTrue();
        List<?> amounts = (List<?>) result.get(-7L);
        assertThat(amounts.get(0)).isEqualTo(new BigDecimal("1.20"));
        assertThat(amounts.get(1)).isNull();
        assertThat(result.containsKey(9L)).isTrue();
        assertThat(result.get(9L)).isNull();
        assertThat((Map<?, ?>) IcebergValueCoercion.coerceValue(Map.of(), type, "amounts")).isEmpty();
    }

    @Test
    void mapKeyNarrowingCannotSilentlyOverwriteAnEntryWithNullValue() {
        var type = Types.MapType.ofOptional(1, 2, Types.FloatType.get(), Types.StringType.get());
        Map<Double, String> input = new LinkedHashMap<>();
        input.put(16_777_216d, null);
        input.put(16_777_217d, "distinct");
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(input, type, "weights"))
                .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                .hasMessageContaining("Distinct source MAP keys").hasMessageContaining("weights");
        input.remove(16_777_217d);
        input.put(16_777_218d, "distinct");
        Map<?, ?> converted = (Map<?, ?>) IcebergValueCoercion.coerceValue(input, type, "weights");
        assertThat(converted).hasSize(2);
        assertThat(converted.get(16_777_216f)).isNull();
        assertThat(converted.get(16_777_218f)).isEqualTo("distinct");
    }

    @Test
    void namedAndPositionalStructsTreatAbsentFieldsAsNull() {
        Types.StructType type = Types.StructType.of(
                Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "label", Types.StringType.get()));

        for (Object input : List.of(Map.of("id", -7), List.of(-7))) {
            GenericRecord record = (GenericRecord) IcebergValueCoercion.coerceValue(input, type, "line_items");
            assertThat(record.getField("id")).isEqualTo(-7L);
            assertThat(record.getField("label")).isNull();
        }
    }

    @Test
    void missingNamedPrimitiveFieldUsesSdkDefaultButPresentNullAndPositionsKeepTheirMeaning() {
        var field = Types.NestedField.optional("label").withId(2).ofType(Types.StringType.get())
                .withInitialDefault("initial").withWriteDefault("ready").build();
        var type = Types.StructType.of(Types.NestedField.required(1, "id", Types.LongType.get()), field);

        var absent = (GenericRecord) IcebergValueCoercion.coerceValue(Map.of("id", 7), type, "profile");
        assertThat(absent.getField("id")).isEqualTo(7L);
        assertThat(absent.getField("label")).isEqualTo("ready");
        var input = new LinkedHashMap<String, Object>();
        input.put("id", 7);
        input.put("label", null);
        var explicit = (GenericRecord) IcebergValueCoercion.coerceValue(input, type, "profile");
        assertThat(explicit.getField("label")).isNull();
        input.put("label", "actual");
        var provided = (GenericRecord) IcebergValueCoercion.coerceValue(input, type, "profile");
        assertThat(provided.getField("label")).isEqualTo("actual");
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(Map.of("label", "actual"), type, "profile"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IcebergValueCoercion.coerceValue(Map.of("id", 7, "extra", 3), type, "profile"))
                .isInstanceOf(IllegalArgumentException.class);

        var list = Types.ListType.ofOptional(3, type);
        var nested = (List<?>) IcebergValueCoercion.coerceValue(Arrays.asList(Map.of("id", 7), null),
                list, "profiles");
        assertThat(((GenericRecord) nested.get(0)).getField("label")).isEqualTo("ready");
        assertThat(nested.get(1)).isNull();
        var positional = (GenericRecord) IcebergValueCoercion.coerceValue(List.of(7), type, "profile");
        assertThat(positional.getField("label")).isNull();
    }

    /** A nested refusal must reach the operator as the column path, not a bare element type. */
    @Test
    void aNestedValueBeyondItsDeclaredTypeNamesItsColumnPath() {
        Types.ListType type = Types.ListType.ofOptional(1, Types.LongType.get());

        org.assertj.core.api.Assertions.assertThatThrownBy(
                () -> IcebergValueCoercion.coerceValue(List.of(new BigDecimal("1.5")), type, "quantities"))
                .isInstanceOf(org.pangrova.connector.api.exception.ConnectorException.class)
                .hasMessageContaining("quantities[]")
                .hasMessageContaining("1.5");
    }
}
