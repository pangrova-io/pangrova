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

import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.transport.client.security.ResultTransportSecurity;
import org.pangrova.transport.client.exception.TransportException;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.Types;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class PangrovaResultSetDictionaryTest {
    @Test
    void readsLogicalValuesFromLiveArrowDictionaryCursor() throws Exception {
        try (var allocator = new RootAllocator();
                var server = FlightServer.builder(allocator, Location.forGrpcInsecure("127.0.0.1", 0),
                        new LabelsProducer(allocator)).build().start();
                var fetcher = new FlightResultFetcher(ResultTransportSecurity.systemTrust(false), 8 * 1024 * 1024)) {
            var endpoint = new ResultEndpoint("127.0.0.1", server.getPort(), "labels", "grpc");
            var finishes = new AtomicInteger();
            var abandons = new AtomicInteger();
            try (var result = new PangrovaResultSet(fetcher.open(endpoint, System.currentTimeMillis() + 30_000),
                    null, new PangrovaResultSet.Completion() {
                        @Override public void finish() { finishes.incrementAndGet(); }
                        @Override public void abandon() { abandons.incrementAndGet(); }
                        @Override public SQLException translate(TransportException failure) {
                            return new SQLException(failure);
                        }
                    })) {
                var metadata = result.getMetaData();
                assertThat(metadata.getColumnType(1)).isEqualTo(Types.VARCHAR);
                assertThat(metadata.getColumnClassName(1)).isEqualTo(String.class.getName());
                assertThat(metadata.getColumnType(2)).isEqualTo(Types.ARRAY);
                assertThat(metadata.getColumnTypeName(2)).isEqualTo("ARRAY(VARCHAR)");
                assertThat(metadata.getColumnClassName(2)).isEqualTo(List.class.getName());
                assertThat(result.next()).isTrue();
                assertThat(result.getString("label")).isEqualTo("湖");
                assertThat(result.wasNull()).isFalse();
                assertThat(result.getObject(2)).isEqualTo(Arrays.asList("river", null, "湖"));
                var array = result.getArray("items");
                assertThat(array.getBaseType()).isEqualTo(Types.VARCHAR);
                assertThat(array.getBaseTypeName()).isEqualTo("VARCHAR");
                assertThat((Object[]) array.getArray()).containsExactly("river", null, "湖");
                ((Object[]) array.getArray())[0] = "changed";
                assertThat((Object[]) array.getArray(2, 2)).containsExactly(null, "湖");
                try (var cells = array.getResultSet(2, 2)) {
                    assertThat(cells.next()).isTrue();
                    assertThat(cells.getLong("INDEX")).isEqualTo(2);
                    assertThat(cells.getString("VALUE")).isNull();
                    assertThat(cells.wasNull()).isTrue();
                    assertThat(cells.next()).isTrue();
                    assertThat(cells.getLong(1)).isEqualTo(3);
                    assertThat(cells.getString(2)).isEqualTo("湖");
                    assertThat(cells.next()).isFalse();
                }
                array.free();
                assertThat(result.next()).isTrue();
                assertThat(result.getString(1)).isNull();
                assertThat(result.wasNull()).isTrue();
                assertThat(result.getObject(2)).isEqualTo(List.of("river"));
                assertThat(result.next()).isFalse();
            }
            assertThat(finishes.get()).isOne();
            assertThat(abandons.get()).isZero();
        }
    }

    private static final class LabelsProducer extends NoOpFlightProducer {
        private final RootAllocator allocator;

        LabelsProducer(RootAllocator allocator) {
            this.allocator = allocator;
        }

        @Override
        public void getStream(CallContext context, Ticket ticket, ServerStreamListener listener) {
            var encoding = new DictionaryEncoding(19, false, new ArrowType.Int(32, true));
            var label = new Field("label", new FieldType(true, encoding.getIndexType(), encoding, null), List.of());
            var item = new Field("item", label.getFieldType(), List.of());
            var items = new Field("items", FieldType.nullable(new ArrowType.List()), List.of(item));
            var labels = new VarCharVector("labels", allocator);
            try (var provider = new DictionaryProvider.MapDictionaryProvider(new Dictionary(labels, encoding));
                    var root = VectorSchemaRoot.create(new Schema(List.of(label, items)), allocator)) {
                labels.allocateNew();
                labels.setSafe(0, "湖".getBytes(StandardCharsets.UTF_8));
                labels.setSafe(1, "river".getBytes(StandardCharsets.UTF_8));
                labels.setValueCount(2);
                root.allocateNew();
                listener.start(root, provider, new IpcOption());
                var first = (IntVector) root.getVector("label");
                first.setSafe(0, 0);
                first.setNull(1);
                var lists = (ListVector) root.getVector("items");
                var values = (IntVector) lists.getDataVector();
                int start = lists.startNewValue(0);
                values.setSafe(start, 1);
                values.setNull(start + 1);
                values.setSafe(start + 2, 0);
                lists.endValue(0, 3);
                start = lists.startNewValue(1);
                values.setSafe(start, 1);
                lists.endValue(1, 1);
                root.setRowCount(2);
                listener.putNext();
                listener.completed();
            } catch (RuntimeException failure) {
                listener.error(failure);
            }
        }
    }
}
