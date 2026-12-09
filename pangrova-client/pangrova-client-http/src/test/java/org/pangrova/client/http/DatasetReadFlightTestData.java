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
package org.pangrova.client.http;

import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamReader;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.transport.client.ArrowBatchDecoder;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Genuine ordinary data produced or consumed by the local Dataset Flight fixtures. */
final class DatasetReadFlightTestData {
    private DatasetReadFlightTestData() {}

    static void assertIpcPayload(byte[] bytes, int pages, List<String> columns) throws IOException {
        try (var allocator = new RootAllocator(16L * 1024 * 1024);
                var reader = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
            var values = new ArrayList<Long>();
            var payloads = new ArrayList<byte[]>();
            while (reader.loadNextBatch()) {
                var root = reader.getVectorSchemaRoot();
                var ids = (BigIntVector) root.getVector(0);
                var binary = (VarBinaryVector) root.getVector(1);
                for (int row = 0; row < root.getRowCount(); row++) {
                    values.add(ids.get(row));
                    payloads.add(binary.get(row));
                }
            }
            assertThat(reader.getVectorSchemaRoot().getSchema().getFields())
                    .extracting(org.apache.arrow.vector.types.pojo.Field::getName).containsExactlyElementsOf(columns);
            assertThat(values).hasSize(pages * 3);
            for (int offset = 0; offset < values.size(); offset += 3) {
                assertThat(values.subList(offset, offset + 3)).containsExactly(41L, 42L, 43L);
                assertThat(payloads.get(offset)).containsExactly(1);
                assertThat(payloads.get(offset + 1)).isNull();
                assertThat(payloads.get(offset + 2)).containsExactly(3);
            }
        }
    }

    static void assertDictionaryIpcPayload(byte[] bytes, int pages, List<String> columns) throws IOException {
        try (var allocator = new RootAllocator(16L * 1024 * 1024);
                var reader = new ArrowStreamReader(new ByteArrayInputStream(bytes), allocator)) {
            var schema = reader.getVectorSchemaRoot().getSchema();
            assertThat(schema.getCustomMetadata()).containsEntry("dataset.schema", "fixture");
            assertThat(schema.getFields().get(1).getMetadata()).containsEntry("logical.media", "bytes");
            assertThat(schema.getFields().get(1).getDictionary().getId()).isEqualTo(1);
            assertThat(schema.getFields()).extracting(Field::getName).containsExactlyElementsOf(columns);
        }
        var decoded = ArrowBatchDecoder.decode(bytes);
        assertThat(decoded.rows()).hasSize(pages * 3);
        for (int index = 0; index < decoded.rows().size(); index++) {
            int number = index % 3;
            Object[] row = decoded.rows().get(index);
            assertThat(row[0]).isEqualTo(41L + number);
            if (number == 1) assertThat(row[1]).isNull();
            else assertThat((byte[]) row[1]).containsExactly((byte) (number + 1));
        }
    }

    static void produceDictionary(RootAllocator allocator, int rows,
            FlightProducer.ServerStreamListener listener, int page, Runnable markSent) {
        var encoding = new DictionaryEncoding(page, false, new ArrowType.Int(32, true));
        var id = new Field("id", FieldType.nullable(new ArrowType.Int(64, true)), List.of());
        var payload = new Field("payload", new FieldType(true, encoding.getIndexType(), encoding,
                Map.of("logical.media", "bytes")), List.of());
        var schema = new Schema(List.of(id, payload), Map.of("dataset.schema", "fixture"));
        var values = new VarBinaryVector("payload-dictionary", allocator);
        try (var provider = new DictionaryProvider.MapDictionaryProvider(new Dictionary(values, encoding));
                var root = VectorSchemaRoot.create(schema, allocator)) {
            values.allocateNew();
            values.setSafe(0, new byte[] {1});
            values.setSafe(1, new byte[] {3});
            values.setValueCount(2);
            root.allocateNew();
            listener.start(root, provider, new IpcOption());
            var ids = (BigIntVector) root.getVector(0);
            var indexes = (IntVector) root.getVector(1);
            for (int row = 0; row < rows; row++) {
                ids.setSafe(row, 41L + row);
                if (row == 1) indexes.setNull(row);
                else indexes.setSafe(row, row / 2);
            }
            root.setRowCount(rows);
            listener.putNext();
            markSent.run();
            listener.completed();
        } catch (RuntimeException failure) {
            listener.error(failure);
        }
    }

}
