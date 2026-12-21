package org.pangrova.client.jdbc;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Test;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.transport.client.exception.TransportException;
import org.pangrova.transport.client.security.ResultTransportSecurity;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Types;
import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcScalarValuesTest {
    private static final BigDecimal EXACT = new BigDecimal("1234567890123456789012345678901234.5678");
    private static final long WINDOW_BYTES = 4L * 1024 * 1024;

    @Test
    void actualMultiBatchFlightPreservesNumericDecimalBinaryAndNullValues() throws Exception {
        try (var allocator = new RootAllocator(16L * 1024 * 1024);
             var flight = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                     new Producer(allocator)).build().start();
             var fetcher = new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), WINDOW_BYTES)) {
            var endpoint = new ResultEndpoint("127.0.0.1", flight.getPort(), "scalar-result", "grpc");
            var completion = new Completion();
            byte[] detached;
            try (var rows = new PangrovaResultSet(fetcher.open(endpoint,
                    System.currentTimeMillis() + 15_000), null, completion)) {
                assertThat(rows.isBeforeFirst()).isTrue();
                assertThat(rows.isBeforeFirst()).isTrue();
                assertThat(rows.getRow()).isZero();
                assertThatThrownBy(() -> rows.getInt(1)).isInstanceOf(SQLException.class);
                assertThat(rows.next()).isTrue();
                assertThat(rows.isFirst()).isTrue();
                assertThat(rows.isBeforeFirst()).isFalse();
                detached = firstRow(rows);
                assertThat(rows.next()).isTrue();
                assertThat(rows.isLast()).isFalse();
                assertThat(rows.isLast()).isFalse();
                assertThat(rows.getRow()).isEqualTo(2);
                assertNullRow(rows);
                assertThat(rows.next()).isTrue();
                secondBatchFirstRow(rows);
                assertThat(rows.next()).isTrue();
                assertThat(rows.isLast()).isTrue();
                assertThat(rows.isAfterLast()).isFalse();
                assertThat(rows.isLast()).isTrue();
                assertThat(completion.finished).hasValue(1);
                expectRange(() -> rows.getFloat("double_value"));
                assertThat(rows.getDouble("double_value")).isEqualTo(Double.MAX_VALUE);
                assertThat(rows.getBoolean("text_value")).isFalse();
                assertThat(rows.next()).isFalse();
                assertThatThrownBy(() -> rows.getInt(1)).isInstanceOf(SQLException.class);
            }
            assertThat(detached).containsExactly(0, 123, (byte) 0xff);
            assertThat(completion.finished).hasValue(1);
            assertThat(completion.abandoned).hasValue(0);
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
    }

    private static byte[] firstRow(ResultSet rows) throws SQLException {
        assertThat(rows.getByte(1)).isEqualTo(Byte.MIN_VALUE);
        assertThat(rows.getShort("SHORT_VALUE")).isEqualTo(Short.MAX_VALUE);
        assertThat(rows.getInt(3)).isEqualTo(Integer.MIN_VALUE);
        assertThat(rows.getLong("long_value")).isEqualTo(Long.MAX_VALUE);
        assertThat(rows.getObject("double_value", Long.class)).isEqualTo(Long.MIN_VALUE);
        assertThat(rows.getFloat("float_value")).isEqualTo(1.25f);
        assertThat(rows.getObject("float_value", Float.class)).isEqualTo(1.25f);
        assertThat(rows.getBigDecimal("amount")).isEqualTo(EXACT);
        assertThat(rows.getObject("amount", BigDecimal.class)).isEqualTo(EXACT);
        assertThat(rows.getBigDecimal("amount", 4)).isEqualTo(EXACT);
        expectRange(() -> rows.getBigDecimal("amount", 3));
        expectRange(() -> rows.getByte("long_value"));
        expectRange(() -> rows.getInt("long_value"));
        assertThat(rows.getObject("text_value", Integer.class)).isOne();
        assertThat(rows.getBoolean("text_value")).isTrue();
        assertThat(rows.getObject("flag", Boolean.class)).isTrue();
        assertThat(rows.getString("binary_value")).isEqualTo("007bff");
        var copy = rows.getObject("binary_value", byte[].class);
        copy[0] = 42;
        byte[] detached = rows.getBytes("binary_value");
        assertThat(detached).containsExactly(0, 123, (byte) 0xff);
        assertThat(rows.wasNull()).isFalse();
        assertThatThrownBy(() -> rows.getObject("amount", LocalDate.class))
                .isInstanceOfSatisfying(SQLException.class, failure ->
                        assertThat(failure.getSQLState()).isEqualTo("22018"));
        assertThatThrownBy(() -> rows.getObject("amount", java.net.URL.class))
                .isInstanceOf(SQLFeatureNotSupportedException.class);
        assertThatThrownBy(() -> rows.getBytes("amount")).isInstanceOfSatisfying(SQLException.class,
                failure -> assertThat(failure.getSQLState()).isEqualTo("22018"));
        return detached;
    }

    private static void assertNullRow(ResultSet rows) throws SQLException {
        assertThat(rows.getByte("tiny_value")).isZero();
        assertThat(rows.wasNull()).isTrue();
        assertThat(rows.getShort("short_value")).isZero();
        assertThat(rows.getInt(3)).isZero();
        assertThat(rows.getLong(4)).isZero();
        assertThat(rows.getFloat(5)).isZero();
        assertThat(rows.getDouble(6)).isZero();
        assertThat(rows.getBigDecimal("amount")).isNull();
        assertThat(rows.getBytes("binary_value")).isNull();
        assertThat(rows.getBoolean("flag")).isFalse();
        assertThat(rows.getObject("float_value", Float.class)).isNull();
        assertThat(rows.getObject("long_value", Long.class)).isNull();
        assertThat(rows.wasNull()).isTrue();
    }

    private static void secondBatchFirstRow(ResultSet rows) throws SQLException {
        assertThat(rows.getByte("tiny_value")).isEqualTo(Byte.MAX_VALUE);
        assertThat(rows.getShort("short_value")).isEqualTo(Short.MIN_VALUE);
        assertThat(rows.getLong("long_value")).isEqualTo(Long.MIN_VALUE);
        assertThat(rows.getFloat("float_value")).isEqualTo(Float.MAX_VALUE);
        expectRange(() -> rows.getLong("double_value"));
        expectRange(() -> rows.getInt("amount"));
        assertThat(rows.getBigDecimal("amount", 1)).isEqualTo(new BigDecimal("1.5"));
        assertThat(rows.getBytes("binary_value")).containsExactly(5);
        assertThat(rows.getObject("flag", Boolean.class)).isFalse();
        assertThatThrownBy(() -> rows.getBoolean("text_value")).isInstanceOfSatisfying(SQLException.class,
                failure -> assertThat(failure.getSQLState()).isEqualTo("22018"));
        assertThatThrownBy(() -> rows.getInt("text_value")).isInstanceOfSatisfying(SQLException.class,
                failure -> assertThat(failure.getSQLState()).isEqualTo("22018"));
        assertThat(rows.getString("text_value")).isEqualTo("not-a-number");
        assertThat(rows.wasNull()).isFalse();
    }

    @Test
    void detachedMetadataUsesSameConversionsAndProtectsBinaryCells() throws Exception {
        var names = List.of("COUNT", "AMOUNT", "BINARY", "FLAG", "EMPTY", "TINY", "INFINITY");
        var types = List.of(Types.BIGINT, Types.DECIMAL, Types.VARBINARY, Types.VARCHAR, Types.INTEGER,
                Types.VARCHAR, Types.DOUBLE);
        try (var rows = new StaticResultSet(names, types, List.<Object[]>of(
                new Object[]{32768L, new BigDecimal("42.00"), new byte[]{3, 5}, "0", null,
                        "1E-400", Double.POSITIVE_INFINITY}))) {
            assertThat(rows.next()).isTrue();
            assertThat(rows.getLong("count")).isEqualTo(32768);
            expectRange(() -> rows.getShort("count"));
            expectRange(() -> rows.getByte("count"));
            assertThat(rows.getObject("amount", Integer.class)).isEqualTo(42);
            assertThat(rows.getBigDecimal(2)).isEqualTo(new BigDecimal("42.00"));
            assertThat(rows.getFloat(2)).isEqualTo(42f);
            assertThat(rows.getDouble(2)).isEqualTo(42d);
            expectRange(() -> rows.getBigDecimal(2, 39));
            expectRange(() -> rows.getDouble("tiny"));
            expectRange(() -> rows.getFloat("tiny"));
            assertThat(rows.getDouble("infinity")).isEqualTo(Double.POSITIVE_INFINITY);
            assertThat(rows.getFloat("infinity")).isEqualTo(Float.POSITIVE_INFINITY);
            expectRange(() -> rows.getBigDecimal("infinity"));
            byte[] bytes = rows.getBytes(3);
            bytes[0] = 42;
            assertThat(rows.getObject(3, byte[].class)).containsExactly(3, 5);
            assertThat(rows.getBoolean(4)).isFalse();
            assertThat(rows.getObject("empty", Integer.class)).isNull();
            assertThat(rows.wasNull()).isTrue();
            assertThat(rows.getByte("empty")).isZero();
            assertThat(rows.wasNull()).isTrue();
            assertThat(rows.getString("flag")).isEqualTo("0");
            assertThat(rows.wasNull()).isFalse();
            assertThat(rows.next()).isFalse();
        }
    }

    private static void expectRange(org.assertj.core.api.ThrowableAssert.ThrowingCallable call) {
        assertThatThrownBy(call).isInstanceOfSatisfying(SQLException.class,
                failure -> assertThat(failure.getSQLState()).isEqualTo("22003"));
    }

    private static final class Completion implements PangrovaResultSet.Completion {
        private final AtomicInteger finished = new AtomicInteger();
        private final AtomicInteger abandoned = new AtomicInteger();

        @Override public void finish() { finished.incrementAndGet(); }
        @Override public void abandon() { abandoned.incrementAndGet(); }
        @Override public SQLException translate(TransportException failure) { return new SQLException(failure); }
    }

    private static final class Producer extends NoOpFlightProducer {
        private final RootAllocator allocator;

        Producer(RootAllocator allocator) { this.allocator = allocator; }

        @Override
        public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
            try (var root = VectorSchemaRoot.of(new TinyIntVector("tiny_value", allocator),
                    new SmallIntVector("short_value", allocator), new IntVector("int_value", allocator),
                    new BigIntVector("long_value", allocator), new Float4Vector("float_value", allocator),
                    new Float8Vector("double_value", allocator), new DecimalVector("amount", allocator, 38, 4),
                    new VarBinaryVector("binary_value", allocator), new BitVector("flag", allocator),
                    new VarCharVector("text_value", allocator))) {
                root.allocateNew();
                listener.start(root);
                write(root, 0, new Values(Byte.MIN_VALUE, Short.MAX_VALUE, Integer.MIN_VALUE, Long.MAX_VALUE,
                        1.25f, (double) Long.MIN_VALUE, EXACT, new byte[]{0, 123, (byte) 0xff}, true, "1"));
                root.getFieldVectors().forEach(vector -> vector.setNull(1));
                root.setRowCount(2);
                listener.putNext();
                write(root, 0, new Values(Byte.MAX_VALUE, Short.MIN_VALUE, Integer.MAX_VALUE, Long.MIN_VALUE,
                        Float.MAX_VALUE, Math.scalb(1d, 63), new BigDecimal("1.5000"), new byte[]{5},
                        false, "not-a-number"));
                write(root, 1, new Values((byte) 0, (short) 0, 0, 0L, 0f, Double.MAX_VALUE,
                        new BigDecimal("0.0000"), new byte[0], false, "0"));
                root.setRowCount(2);
                listener.putNext();
                listener.completed();
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }

        private static void write(VectorSchemaRoot root, int row, Values value) {
            ((TinyIntVector) root.getVector(0)).setSafe(row, value.tiny());
            ((SmallIntVector) root.getVector(1)).setSafe(row, value.small());
            ((IntVector) root.getVector(2)).setSafe(row, value.integer());
            ((BigIntVector) root.getVector(3)).setSafe(row, value.big());
            ((Float4Vector) root.getVector(4)).setSafe(row, value.floating());
            ((Float8Vector) root.getVector(5)).setSafe(row, value.doubleValue());
            ((DecimalVector) root.getVector(6)).setSafe(row, value.amount());
            ((VarBinaryVector) root.getVector(7)).setSafe(row, value.binary());
            ((BitVector) root.getVector(8)).setSafe(row, value.flag() ? 1 : 0);
            ((VarCharVector) root.getVector(9)).setSafe(row, value.text().getBytes(StandardCharsets.UTF_8));
        }
    }

    private record Values(byte tiny, short small, int integer, long big, float floating, double doubleValue,
            BigDecimal amount, byte[] binary, boolean flag, String text) {}
}
