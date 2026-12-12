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
package org.pangrova.transport.client.ipc;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.pangrova.transport.client.ArrowBatchDecoder;

import java.io.ByteArrayOutputStream;
import java.nio.channels.Channels;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ArrowIpcSequenceNestedDictionaryTest {
    @Test
    void sequenceRetainsDictionariesInsideDictionaryValuesAcrossPages() throws Exception {
        var output = new ByteArrayOutputStream();
        var channel = Channels.newChannel(output);
        try (var allocator = new RootAllocator(8L * 1024 * 1024); channel) {
            int finishedBytes;
            try (var writer = new ArrowIpcSequenceWriter(allocator, channel)) {
                writePage(writer, allocator, 13, 14, "湖", "warehouse");
                writePage(writer, allocator, 21, 22, "river", "harbor");
                writer.finish();
                finishedBytes = output.size();
            }
            assertThat(output.size()).isEqualTo(finishedBytes);
            assertThat(channel.isOpen()).isTrue();
            assertThat(allocator.getAllocatedMemory()).isZero();
        }
        assertThat(channel.isOpen()).isFalse();
        var rows = ArrowBatchDecoder.decode(output.toByteArray()).rows();
        assertThat(rows).hasSize(4);
        assertThat(rows.get(0)).containsExactly(Map.of("label", "湖"));
        assertThat(rows.get(1)).containsExactly(Map.of("label", "warehouse"));
        assertThat(rows.get(2)).containsExactly(Map.of("label", "river"));
        assertThat(rows.get(3)).containsExactly(Map.of("label", "harbor"));
    }

    private static void writePage(ArrowIpcSequenceWriter writer, RootAllocator allocator,
            long outer, long inner, String first, String second) throws Exception {
        var indexType = new ArrowType.Int(32, true);
        var outerEncoding = new DictionaryEncoding(outer, false, indexType);
        var innerEncoding = new DictionaryEncoding(inner, false, indexType);
        var records = new Field("record", new FieldType(true, indexType, outerEncoding, null), List.of());
        var labels = new Field("label", new FieldType(true, indexType, innerEncoding, null), List.of());
        var value = new Field("record-values-" + outer, FieldType.nullable(ArrowType.Struct.INSTANCE),
                List.of(labels));
        var recordValues = (StructVector) value.createVector(allocator);
        var labelValues = new VarCharVector("label-values-" + inner, allocator);
        try (var dictionaries = new DictionaryProvider.MapDictionaryProvider(
                    new Dictionary(labelValues, innerEncoding), new Dictionary(recordValues, outerEncoding));
                var root = VectorSchemaRoot.create(new Schema(List.of(records)), allocator)) {
            labelValues.allocateNew();
            labelValues.setSafe(0, first.getBytes(StandardCharsets.UTF_8));
            labelValues.setSafe(1, second.getBytes(StandardCharsets.UTF_8));
            labelValues.setValueCount(2);
            recordValues.allocateNew();
            var labelIndexes = recordValues.getChild("label", IntVector.class);
            var rowIndexes = (IntVector) root.getVector(0);
            root.allocateNew();
            for (int row = 0; row < 2; row++) {
                recordValues.setIndexDefined(row);
                labelIndexes.setSafe(row, row);
                rowIndexes.setSafe(row, row);
            }
            recordValues.setValueCount(2);
            root.setRowCount(2);
            writer.write(root, dictionaries);
        }
    }
}
