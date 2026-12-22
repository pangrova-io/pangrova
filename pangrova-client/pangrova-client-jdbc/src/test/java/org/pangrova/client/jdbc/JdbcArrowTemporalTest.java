package org.pangrova.client.jdbc;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DateMilliVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.TimeMicroVector;
import org.apache.arrow.vector.TimeMilliVector;
import org.apache.arrow.vector.TimeNanoVector;
import org.apache.arrow.vector.TimeSecVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.transport.client.ArrowBatchDecoder;
import org.pangrova.transport.client.exception.TransportException;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcArrowTemporalTest {
    private static final Instant PRE_EPOCH = Instant.parse("1969-12-31T23:59:59.999999999Z");
    private static final Instant AFTER_GAP = Instant.parse("2024-03-10T07:00:00.123456789Z");
    private static final LocalTime FRACTIONAL = LocalTime.parse("12:34:56.789123456");
    private static final ZoneId NEW_YORK = ZoneId.of("America/New_York");
    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");

    /**
     * The width of the text this driver renders for one temporal value: an ISO date is ten characters, a time
     * is eight, a timestamp is nineteen, and a fractional part adds a separator plus its digits. A zoned
     * timestamp appends a six character UTC offset.
     */
    private static int expectedTextWidth(int sqlType, int scale) {
        int fraction = scale > 0 ? 1 + scale : 0;
        return switch (sqlType) {
            case Types.DATE -> 10;
            case Types.TIME -> 8 + fraction;
            case Types.TIMESTAMP -> 19 + fraction;
            case Types.TIMESTAMP_WITH_TIMEZONE -> 25 + fraction;
            default -> 0;
        };
    }

    @Test
    void allActualArrowTemporalUnitsPreserveValueTypeScaleAndInstantSemantics() throws Exception {
        List<TemporalColumn> columns = temporalColumns();
        var batch = ArrowBatchDecoder.decode(encode(columns, true));
        try (var rows = ResultSetTestFixtures.fromBatch(batch)) {
            var metadata = rows.getMetaData();
            assertThat(metadata.getColumnCount()).isEqualTo(columns.size());
            for (int index = 0; index < columns.size(); index++) {
                var column = columns.get(index);
                int jdbc = index + 1;
                assertThat(metadata.getColumnType(jdbc)).isEqualTo(column.sqlType());
                assertThat(metadata.getColumnClassName(jdbc)).isEqualTo(column.first().getClass().getName());
                assertThat(metadata.getScale(jdbc)).isEqualTo(column.scale());
                assertThat(metadata.getPrecision(jdbc)).isEqualTo(column.scale());
                assertThat(metadata.getColumnDisplaySize(jdbc))
                        .isEqualTo(expectedTextWidth(column.sqlType(), column.scale()));
            }
            assertThat(rows.next()).isTrue();
            verifyRow(rows, columns, false);
            assertThat(rows.next()).isTrue();
            verifyRow(rows, columns, true);
            verifyLegacyConversions(rows);
            assertThat(rows.next()).isTrue();
            assertThat(rows.getDate("date_day")).isNull();
            assertThat(rows.wasNull()).isTrue();
            assertThat(rows.getTime("time_SECOND")).isNull();
            assertThat(rows.getTimestamp("ts_MICROSECOND_utc")).isNull();
            assertThat(rows.getObject("ts_NANOSECOND_naive", LocalDateTime.class)).isNull();
            assertThat(rows.wasNull()).isTrue();
            assertThat(rows.next()).isFalse();
        }
    }

    private static void verifyRow(ResultSet rows, List<TemporalColumn> columns, boolean second) throws SQLException {
        for (int index = 0; index < columns.size(); index++) {
            Object expected = second ? columns.get(index).second() : columns.get(index).first();
            int jdbc = index + 1;
            assertThat(rows.getObject(jdbc)).isEqualTo(expected);
            assertThat(rows.getObject(jdbc, expected.getClass())).isEqualTo(expected);
            assertThat(rows.wasNull()).isFalse();
            if (expected instanceof OffsetDateTime aware) {
                assertThat(rows.getObject(jdbc, Instant.class)).isEqualTo(aware.toInstant());
                assertThat(rows.getTimestamp(jdbc, calendar(SHANGHAI)).toInstant()).isEqualTo(aware.toInstant());
            } else if (expected instanceof LocalDateTime) {
                assertThatThrownBy(() -> rows.getObject(jdbc, Instant.class))
                        .isInstanceOfSatisfying(SQLException.class,
                                failure -> assertThat(failure.getSQLState()).isEqualTo("22018"));
            }
        }
    }

    private static void verifyLegacyConversions(ResultSet rows) throws SQLException {
        var calendar = calendar(SHANGHAI);
        long originalCalendar = calendar.getTimeInMillis();
        var localDate = rows.getObject("date_milli", LocalDate.class);
        assertThat(rows.getDate("date_milli", calendar).getTime())
                .isEqualTo(localDate.atStartOfDay(SHANGHAI).toInstant().toEpochMilli());
        assertThat(rows.getObject("date_day", java.sql.Date.class).getTime())
                .isEqualTo(localDate.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli());
        var time = rows.getObject("time_MILLISECOND", LocalTime.class);
        assertThat(rows.getTime("time_MILLISECOND", calendar).getTime())
                .isEqualTo(LocalDate.ofEpochDay(0).atTime(time).atZone(SHANGHAI).toInstant().toEpochMilli());
        expectDatetime(() -> rows.getTime("time_MICROSECOND", calendar));
        expectDatetime(() -> rows.getTime("time_NANOSECOND"));
        var local = rows.getObject("ts_NANOSECOND_naive", LocalDateTime.class);
        assertThat(rows.getTimestamp("ts_NANOSECOND_naive", calendar).toInstant())
                .isEqualTo(local.atZone(SHANGHAI).toInstant());
        assertThat(rows.getTimestamp("ts_NANOSECOND_naive").toInstant())
                .isEqualTo(local.atZone(ZoneId.systemDefault()).toInstant());
        var aware = rows.getObject("ts_NANOSECOND_new_york", OffsetDateTime.class);
        assertThat(rows.getObject("ts_NANOSECOND_new_york", java.sql.Timestamp.class).toInstant())
                .isEqualTo(aware.toInstant());
        assertThat(calendar.getTimeInMillis()).isEqualTo(originalCalendar);
        assertThatThrownBy(() -> rows.getTimestamp("ts_NANOSECOND_naive", null))
                .isInstanceOfSatisfying(SQLException.class,
                        failure -> assertThat(failure.getSQLState()).isEqualTo("HY009"));
    }

    @Test
    void ambiguousAndNonexistentNaiveWallTimesRequireExactTypedReadInsteadOfGuessing() throws Exception {
        LocalDateTime gap = LocalDateTime.parse("2024-03-10T02:30:00");
        LocalDateTime overlap = LocalDateTime.parse("2024-11-03T01:30:00");
        var type = new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
        var column = new TemporalColumn(field("wall", type),
                count(gap.toInstant(ZoneOffset.UTC), TimeUnit.MICROSECOND),
                count(overlap.toInstant(ZoneOffset.UTC), TimeUnit.MICROSECOND), gap, overlap,
                Types.TIMESTAMP, 6);
        try (var rows = ResultSetTestFixtures.fromBatch(ArrowBatchDecoder.decode(encode(List.of(column), false)))) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getObject("wall", LocalDateTime.class)).isEqualTo(gap);
            expectDatetime(() -> rows.getTimestamp("wall", calendar(NEW_YORK)));
            assertThat(rows.next()).isTrue();
            assertThat(rows.getObject("wall", LocalDateTime.class)).isEqualTo(overlap);
            expectDatetime(() -> rows.getTimestamp("wall", calendar(NEW_YORK)));
            assertThat(rows.next()).isFalse();
        }
    }

    @Test
    void nestedActualArrowTemporalFieldsUseSameTypeAwareNormalization() throws Exception {
        var children = List.of(field("date", new ArrowType.Date(DateUnit.MILLISECOND)),
                field("time", new ArrowType.Time(TimeUnit.MILLISECOND, 32)),
                field("timestamp", new ArrowType.Timestamp(TimeUnit.NANOSECOND, "America/New_York")));
        var schema = new Schema(List.of(new Field("nested", FieldType.nullable(new ArrowType.Struct()), children)));
        byte[] bytes;
        try (var allocator = new RootAllocator(8L * 1024 * 1024);
             var root = VectorSchemaRoot.create(schema, allocator)) {
            root.allocateNew();
            var struct = (StructVector) root.getVector(0);
            struct.setIndexDefined(0);
            ((DateMilliVector) struct.getChild("date")).setSafe(0, -86_400_000L);
            ((TimeMilliVector) struct.getChild("time")).setSafe(0, 12_345);
            ((TimeStampVector) struct.getChild("timestamp")).setSafe(0, -1L);
            root.setRowCount(1);
            bytes = write(root);
        }
        assertThat(ArrowBatchDecoder.decode(bytes).rows().get(0)[0]).isEqualTo(Map.of(
                "date", LocalDate.ofEpochDay(-1),
                "time", LocalTime.parse("00:00:12.345"),
                "timestamp", PRE_EPOCH.atZone(NEW_YORK).toOffsetDateTime()));
    }

    @Test
    void ordinaryInconsistentDateOrTimeDoesNotBecomeGuessedValue() throws Exception {
        var date = new TemporalColumn(field("bad_date", new ArrowType.Date(DateUnit.MILLISECOND)),
                1L, 1L, LocalDate.ofEpochDay(0), LocalDate.ofEpochDay(0), Types.DATE, 0);
        assertThatThrownBy(() -> ArrowBatchDecoder.decode(encode(List.of(date), false)))
                .isInstanceOf(TransportException.class).hasMessageContaining("Invalid Arrow temporal value");
        var time = new TemporalColumn(field("bad_time", new ArrowType.Time(TimeUnit.SECOND, 32)),
                86_400L, 86_400L, LocalTime.MIDNIGHT, LocalTime.MIDNIGHT, Types.TIME, 0);
        assertThatThrownBy(() -> ArrowBatchDecoder.decode(encode(List.of(time), false)))
                .isInstanceOf(TransportException.class).hasMessageContaining("Invalid Arrow temporal value");
    }

    @Test
    void detachedStaticResultUsesSameExactTemporalGetters() throws Exception {
        var local = LocalDateTime.parse("2025-02-01T10:30:04.123456789");
        var aware = AFTER_GAP.atZone(NEW_YORK).toOffsetDateTime();
        try (var rows = new StaticResultSet(List.of("wall", "instant"), List.of(Types.TIMESTAMP,
                Types.TIMESTAMP_WITH_TIMEZONE), List.<Object[]>of(new Object[]{local, aware}))) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getObject("wall", LocalDateTime.class)).isEqualTo(local);
            assertThat(rows.getTimestamp("wall", calendar(SHANGHAI)).toInstant())
                    .isEqualTo(local.atZone(SHANGHAI).toInstant());
            assertThat(rows.getObject("instant", Instant.class)).isEqualTo(aware.toInstant());
            assertThat(rows.getTimestamp("instant", calendar(SHANGHAI)).toInstant()).isEqualTo(aware.toInstant());
        }
    }

    private static List<TemporalColumn> temporalColumns() {
        var columns = new ArrayList<TemporalColumn>();
        columns.add(new TemporalColumn(field("date_day", new ArrowType.Date(DateUnit.DAY)),
                -1L, 1L, LocalDate.ofEpochDay(-1), LocalDate.ofEpochDay(1), Types.DATE, 0));
        columns.add(new TemporalColumn(field("date_milli", new ArrowType.Date(DateUnit.MILLISECOND)),
                -86_400_000L, 86_400_000L, LocalDate.ofEpochDay(-1), LocalDate.ofEpochDay(1), Types.DATE, 0));
        for (TimeUnit unit : TimeUnit.values()) {
            int width = unit == TimeUnit.SECOND || unit == TimeUnit.MILLISECOND ? 32 : 64;
            long nanos = nanosPerUnit(unit);
            long count = FRACTIONAL.toNanoOfDay() / nanos;
            columns.add(new TemporalColumn(field("time_" + unit, new ArrowType.Time(unit, width)),
                    0, count, LocalTime.MIDNIGHT, LocalTime.ofNanoOfDay(count * nanos), Types.TIME, scale(unit)));
            addTimestamps(columns, unit);
        }
        Instant first = Instant.parse("2024-11-03T05:30:00Z");
        Instant second = Instant.parse("2024-11-03T06:30:00Z");
        columns.add(new TemporalColumn(field("dst_overlap", new ArrowType.Timestamp(TimeUnit.MICROSECOND,
                "America/New_York")), count(first, TimeUnit.MICROSECOND), count(second, TimeUnit.MICROSECOND),
                first.atZone(NEW_YORK).toOffsetDateTime(), second.atZone(NEW_YORK).toOffsetDateTime(),
                Types.TIMESTAMP_WITH_TIMEZONE, 6));
        return columns;
    }

    private static void addTimestamps(List<TemporalColumn> columns, TimeUnit unit) {
        Instant first = truncate(PRE_EPOCH, unit);
        Instant second = truncate(AFTER_GAP, unit);
        columns.add(new TemporalColumn(field("ts_" + unit + "_naive", new ArrowType.Timestamp(unit, null)),
                count(PRE_EPOCH, unit), count(AFTER_GAP, unit), LocalDateTime.ofInstant(first, ZoneOffset.UTC),
                LocalDateTime.ofInstant(second, ZoneOffset.UTC), Types.TIMESTAMP, scale(unit)));
        var zones = Map.of("utc", ZoneId.of("UTC"), "new_york", NEW_YORK, "fixed", ZoneOffset.ofHours(8));
        for (String label : List.of("utc", "new_york", "fixed")) {
            ZoneId zone = zones.get(label);
            columns.add(new TemporalColumn(field("ts_" + unit + "_" + label, new ArrowType.Timestamp(unit, zone.getId())),
                    count(PRE_EPOCH, unit), count(AFTER_GAP, unit), first.atZone(zone).toOffsetDateTime(),
                    second.atZone(zone).toOffsetDateTime(), Types.TIMESTAMP_WITH_TIMEZONE, scale(unit)));
        }
    }

    private static Instant truncate(Instant instant, TimeUnit unit) {
        long nanos = nanosPerUnit(unit);
        return Instant.ofEpochSecond(instant.getEpochSecond(), instant.getNano() / nanos * nanos);
    }

    private static long count(Instant instant, TimeUnit unit) {
        long nanos = nanosPerUnit(unit);
        return Math.addExact(Math.multiplyExact(instant.getEpochSecond(), 1_000_000_000L / nanos),
                instant.getNano() / nanos);
    }

    private static long nanosPerUnit(TimeUnit unit) {
        return switch (unit) {
            case SECOND -> 1_000_000_000L;
            case MILLISECOND -> 1_000_000L;
            case MICROSECOND -> 1_000L;
            case NANOSECOND -> 1L;
        };
    }

    private static int scale(TimeUnit unit) {
        return switch (unit) {
            case SECOND -> 0;
            case MILLISECOND -> 3;
            case MICROSECOND -> 6;
            case NANOSECOND -> 9;
        };
    }

    private static Calendar calendar(ZoneId zone) {
        return Calendar.getInstance(TimeZone.getTimeZone(zone));
    }

    private static void expectDatetime(org.assertj.core.api.ThrowableAssert.ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOfSatisfying(SQLException.class,
                failure -> assertThat(failure.getSQLState()).isEqualTo("22008"));
    }

    private static Field field(String name, ArrowType type) {
        return new Field(name, FieldType.nullable(type), null);
    }

    private static byte[] encode(List<TemporalColumn> columns, boolean nullRow) throws Exception {
        var schema = new Schema(columns.stream().map(TemporalColumn::field).toList());
        try (var allocator = new RootAllocator(16L * 1024 * 1024);
             var root = VectorSchemaRoot.create(schema, allocator)) {
            root.allocateNew();
            for (int index = 0; index < columns.size(); index++) {
                var column = columns.get(index);
                var vector = root.getVector(index);
                put(vector, 0, column.firstRaw());
                put(vector, 1, column.secondRaw());
                if (nullRow) vector.setNull(2);
            }
            root.setRowCount(nullRow ? 3 : 2);
            return write(root);
        }
    }

    private static void put(FieldVector vector, int row, long value) {
        if (vector instanceof DateDayVector day) {
            day.setSafe(row, Math.toIntExact(value));
        } else if (vector instanceof DateMilliVector milli) {
            milli.setSafe(row, value);
        } else if (vector instanceof TimeSecVector sec) {
            sec.setSafe(row, Math.toIntExact(value));
        } else if (vector instanceof TimeMilliVector milli) {
            milli.setSafe(row, Math.toIntExact(value));
        } else if (vector instanceof TimeMicroVector micro) {
            micro.setSafe(row, value);
        } else if (vector instanceof TimeNanoVector nano) {
            nano.setSafe(row, value);
        } else if (vector instanceof TimeStampVector timestamp) {
            timestamp.setSafe(row, value);
        } else {
            throw new IllegalArgumentException("Unexpected actual Arrow temporal vector");
        }
    }

    private static byte[] write(VectorSchemaRoot root) throws Exception {
        try (var output = new ByteArrayOutputStream();
             var writer = new ArrowStreamWriter(root, null, Channels.newChannel(output))) {
            writer.start();
            writer.writeBatch();
            writer.end();
            return output.toByteArray();
        }
    }

    private record TemporalColumn(Field field, long firstRaw, long secondRaw, Object first, Object second,
            int sqlType, int scale) {}
}
