/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.pangrova.client.jdbc;

import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.transport.client.exception.TransportException;
import org.pangrova.transport.client.security.ResultTransportSecurity;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.FixedSizeListVector;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class PangrovaResultSetArrayTest {
    @Test
    void ordinaryNestedTrainingArraysRemainTypedAndOwnedAfterFlightCompletion() throws Exception {
        try (var allocator = new RootAllocator();
                var server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new TrainingProducer(allocator)).build().start();
                var fetcher = new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), 8 * 1024 * 1024)) {
            var endpoint = new ResultEndpoint("127.0.0.1", server.getPort(), "training-arrays", "grpc");
            var finishes = new AtomicInteger();
            java.sql.Array media;
            java.sql.Array nested;
            try (var result = new PangrovaResultSet(fetcher.open(endpoint, System.currentTimeMillis() + 30_000),
                    null, new PangrovaResultSet.Completion() {
                        @Override public void finish() { finishes.incrementAndGet(); }
                        @Override public void abandon() {}
                        @Override public SQLException translate(TransportException failure) {
                            return new SQLException(failure);
                        }
                    })) {
                var metadata = result.getMetaData();
                for (int column = 1; column <= 3; column++) {
                    assertThat(metadata.getColumnType(column)).isEqualTo(Types.ARRAY);
                    assertThat(metadata.getColumnClassName(column)).isEqualTo(List.class.getName());
                }
                assertThat(metadata.getColumnTypeName(1)).isEqualTo("ARRAY(VARBINARY)");
                assertThat(metadata.getColumnTypeName(2)).isEqualTo("ARRAY(ARRAY(BIGINT))");
                assertThat(metadata.getColumnTypeName(3)).isEqualTo("ARRAY(INTEGER)");
                assertThat(result.next()).isTrue();
                media = result.getArray(1);
                assertThat(media.getBaseType()).isEqualTo(Types.VARBINARY);
                assertThat(media.getBaseTypeName()).isEqualTo("VARBINARY");
                Object[] original = (Object[]) media.getArray();
                assertThat((byte[]) original[0]).containsExactly(1, 2, 3);
                assertThat(original[1]).isNull();
                assertThat((byte[]) original[2]).containsExactly(4, 5);
                ((byte[]) original[0])[0] = 99;
                assertThat((byte[]) ((Object[]) media.getArray(1, 1))[0]).containsExactly(1, 2, 3);
                nested = result.getArray("episodes");
                assertThat(nested.getBaseType()).isEqualTo(Types.ARRAY);
                assertThat(nested.getBaseTypeName()).isEqualTo("ARRAY(BIGINT)");
                Object[] episode = (Object[]) nested.getArray();
                assertThat((Object[]) episode[0]).containsExactly(10L, null, 20L);
                assertThat(episode[1]).isNull();
                ((Object[]) episode[0])[0] = 99L;
                assertThat((Object[]) ((Object[]) nested.getArray())[0]).containsExactly(10L, null, 20L);
                var fixed = result.getArray("coordinates");
                assertThat(fixed.getBaseType()).isEqualTo(Types.INTEGER);
                assertThat((Object[]) fixed.getArray()).containsExactly(7, 8);
                fixed.free();
                assertThat(result.next()).isTrue();
                var empty = result.getArray(1);
                assertThat((Object[]) empty.getArray()).isEmpty();
                empty.free();
                assertThat(result.getArray(3)).isNull();
                assertThat(result.wasNull()).isTrue();
                assertThat(result.next()).isTrue();
                assertThat(result.getArray(1)).isNull();
                assertThat(result.wasNull()).isTrue();
                assertThat(result.next()).isFalse();
            }
            assertThat(finishes.get()).isOne();
            assertThat((byte[]) ((Object[]) media.getArray())[0]).containsExactly(1, 2, 3);
            assertThat((Object[]) ((Object[]) nested.getArray())[0]).containsExactly(10L, null, 20L);
            media.free();
            nested.free();
        }
    }

    private static final class TrainingProducer extends NoOpFlightProducer {
        private final RootAllocator allocator;

        TrainingProducer(RootAllocator allocator) {
            this.allocator = allocator;
        }

        @Override
        public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
            var payload = new Field("item", FieldType.nullable(new ArrowType.Binary()), List.of());
            var media = new Field("media", FieldType.nullable(new ArrowType.LargeList()), List.of(payload));
            var token = new Field("item", FieldType.nullable(new ArrowType.Int(64, true)), List.of());
            var sequence = new Field("item", FieldType.nullable(new ArrowType.List()), List.of(token));
            var episodes = new Field("episodes", FieldType.nullable(new ArrowType.List()), List.of(sequence));
            var coordinate = new Field("item", FieldType.nullable(new ArrowType.Int(32, true)), List.of());
            var coordinates = new Field("coordinates", FieldType.nullable(new ArrowType.FixedSizeList(2)),
                    List.of(coordinate));
            try (var root = VectorSchemaRoot.create(new Schema(List.of(media, episodes, coordinates)), allocator)) {
                root.allocateNew();
                listener.start(root);
                var blobs = (LargeListVector) root.getVector(0);
                var bytes = (VarBinaryVector) blobs.getDataVector();
                int first = Math.toIntExact(blobs.startNewValue(0));
                bytes.setSafe(first, new byte[] {1, 2, 3});
                bytes.setNull(first + 1);
                bytes.setSafe(first + 2, new byte[] {4, 5});
                blobs.endValue(0, 3);
                blobs.startNewValue(1);
                blobs.endValue(1, 0);
                blobs.setNull(2);
                var outer = (ListVector) root.getVector(1);
                var inner = (ListVector) outer.getDataVector();
                var tokens = (BigIntVector) inner.getDataVector();
                int entry = outer.startNewValue(0);
                first = inner.startNewValue(entry);
                tokens.setSafe(first, 10);
                tokens.setNull(first + 1);
                tokens.setSafe(first + 2, 20);
                inner.endValue(entry, 3);
                inner.setNull(entry + 1);
                outer.endValue(0, 2);
                outer.startNewValue(1);
                outer.endValue(1, 0);
                outer.setNull(2);
                var fixed = (FixedSizeListVector) root.getVector(2);
                var values = (IntVector) fixed.getDataVector();
                first = fixed.startNewValue(0);
                values.setSafe(first, 7);
                values.setSafe(first + 1, 8);
                fixed.setNull(1);
                first = fixed.startNewValue(2);
                values.setSafe(first, 9);
                values.setSafe(first + 1, 10);
                root.setRowCount(3);
                listener.putNext();
                listener.completed();
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }
    }
}
