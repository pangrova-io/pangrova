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
package org.pangrova.transport.client;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.ArrowStreamWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ArrowBatchDecoderDictionaryTest {
    @Test
    void nestedDictionaryCellsResolveLogicalLabelsInListsStructsAndMaps() throws Exception {
        var encoding = new DictionaryEncoding(17, false, new ArrowType.Int(32, true));
        var list = new Field("items", FieldType.nullable(new ArrowType.List()),
                List.of(index("item", true, encoding)));
        var struct = new Field("record", FieldType.nullable(new ArrowType.Struct()),
                List.of(index("label", true, encoding)));
        var entries = new Field("entries", FieldType.notNullable(new ArrowType.Struct()),
                List.of(index("key", false, encoding), index("value", true, encoding)));
        var map = new Field("attributes", FieldType.nullable(new ArrowType.Map(false)), List.of(entries));
        var output = new ByteArrayOutputStream();
        try (var allocator = new RootAllocator();
                var root = VectorSchemaRoot.create(new Schema(List.of(list, struct, map)), allocator)) {
            var labels = new VarCharVector("labels", allocator);
            try (var dictionaries = new DictionaryProvider.MapDictionaryProvider(new Dictionary(labels, encoding));
                    var writer = new ArrowStreamWriter(root, dictionaries, output)) {
                labels.allocateNew();
                labels.setSafe(0, "湖".getBytes(StandardCharsets.UTF_8));
                labels.setSafe(1, "river".getBytes(StandardCharsets.UTF_8));
                labels.setValueCount(2);
                root.allocateNew();
                var items = (ListVector) root.getVector("items");
                var record = (StructVector) root.getVector("record");
                var attributes = (MapVector) root.getVector("attributes");
                var pairs = (StructVector) attributes.getDataVector();
                int start = items.startNewValue(0);
                var indexes = (IntVector) items.getDataVector();
                indexes.setSafe(start, 1);
                indexes.setNull(start + 1);
                indexes.setSafe(start + 2, 0);
                items.endValue(0, 3);
                items.setNull(1);
                record.setIndexDefined(0);
                record.getChild("label", IntVector.class).setSafe(0, 0);
                record.setNull(1);
                int entry = attributes.startNewValue(0);
                pairs.setIndexDefined(entry);
                pairs.getChild("key", IntVector.class).setSafe(entry, 0);
                pairs.getChild("value", IntVector.class).setSafe(entry, 1);
                attributes.endValue(0, 1);
                attributes.setNull(1);
                root.setRowCount(2);
                writer.start();
                writer.writeBatch();
                writer.end();
            }
        }
        var result = ArrowBatchDecoder.decode(output.toByteArray());
        assertThat(result.rows().get(0)).containsExactly(
                Arrays.asList("river", null, "湖"), Map.of("label", "湖"), Map.of("湖", "river"));
        assertThat(result.rows().get(1)).containsExactly(null, null, null);
    }

    private static Field index(String name, boolean nullable, DictionaryEncoding encoding) {
        return new Field(name, new FieldType(nullable, encoding.getIndexType(), encoding, null), List.of());
    }
}
