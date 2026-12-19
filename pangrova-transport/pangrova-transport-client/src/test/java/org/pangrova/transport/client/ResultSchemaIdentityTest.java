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
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ResultSchemaIdentityTest {
    @Test
    void independentlyEncodedNestedSchemasHaveTheSameLogicalIdentityAfterRelease() {
        var tableMetadata = Map.of("dataset.kind", "labels", "unit", "samples");
        var elementMetadata = Map.of("locale", "zh", "source", "observed");
        var directElement = new Field("item", new FieldType(true, ArrowType.Utf8.INSTANCE, null, elementMetadata),
                List.of());
        var direct = new Schema(List.of(list(directElement)), tableMetadata);
        ResultSchemaIdentity expected;
        try (var empty = new DictionaryProvider.MapDictionaryProvider()) {
            expected = ResultSchemaIdentity.capture(direct, empty);
        }
        ResultSchemaIdentity encoded;
        try (var allocator = new RootAllocator()) {
            var encoding = new DictionaryEncoding(42, false, new ArrowType.Int(16, true));
            var child = new Field("item", new FieldType(true, encoding.getIndexType(), encoding, elementMetadata),
                    List.of());
            var dictionary = new VarCharVector("logical-labels", allocator);
            try (var provider = new DictionaryProvider.MapDictionaryProvider(new Dictionary(dictionary, encoding))) {
                encoded = ResultSchemaIdentity.capture(new Schema(List.of(list(child)), tableMetadata), provider);
            }
        }
        assertThat(encoded).isEqualTo(expected).hasSameHashCodeAs(expected);
        assertThat(ArrowBatchDecoder.buildColumns(encoded.logical()))
                .isEqualTo(ArrowBatchDecoder.buildColumns(expected.logical()));
    }

    private static Field list(Field element) {
        return new Field("labels", new FieldType(true, ArrowType.List.INSTANCE, null, Map.of("shape", "sequence")),
                List.of(element));
    }
}
