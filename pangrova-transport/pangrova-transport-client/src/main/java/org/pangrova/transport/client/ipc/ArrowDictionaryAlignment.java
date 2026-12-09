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

import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.pangrova.transport.client.exception.TransportServerException;

import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Matches page-local dictionary IDs to the immutable first stream's physical layout. */
final class ArrowDictionaryAlignment {
    private final DictionaryProvider target;
    private final DictionaryProvider source;
    private final Map<Long, Long> identifiers = new LinkedHashMap<>();
    private final Set<Long> sourceIdentifiers = new HashSet<>();

    private ArrowDictionaryAlignment(DictionaryProvider target, DictionaryProvider source) {
        this.target = target;
        this.source = source;
    }

    static Map<Long, Long> between(Schema targetSchema, DictionaryProvider target,
            Schema sourceSchema, DictionaryProvider source) {
        if (target.getDictionaryIds().isEmpty() && source.getDictionaryIds().isEmpty()) {
            if (!targetSchema.equals(sourceSchema)) {
                throw mismatch();
            }
            return Map.of();
        }
        var alignment = new ArrowDictionaryAlignment(target, source);
        if (!targetSchema.getCustomMetadata().equals(sourceSchema.getCustomMetadata())) {
            throw mismatch();
        }
        alignment.children(targetSchema.getFields(), sourceSchema.getFields());
        if (!alignment.identifiers.keySet().equals(target.getDictionaryIds())
                || !alignment.sourceIdentifiers.equals(source.getDictionaryIds())) {
            throw mismatch();
        }
        return alignment.identifiers;
    }

    private void children(List<Field> targetFields, List<Field> sourceFields) {
        if (targetFields.size() != sourceFields.size()) {
            throw mismatch();
        }
        for (int i = 0; i < targetFields.size(); i++) {
            field(targetFields.get(i), sourceFields.get(i), true);
        }
    }

    private void field(Field expected, Field actual, boolean matchName) {
        if ((matchName && !expected.getName().equals(actual.getName()))
                || !expected.getType().equals(actual.getType()) || expected.isNullable() != actual.isNullable()
                || !expected.getMetadata().equals(actual.getMetadata())) {
            throw mismatch();
        }
        var expectedEncoding = expected.getDictionary();
        var actualEncoding = actual.getDictionary();
        if (expectedEncoding == null) {
            if (actualEncoding != null) {
                throw mismatch();
            }
        } else {
            if (actualEncoding == null || expectedEncoding.isOrdered() != actualEncoding.isOrdered()
                    || !expectedEncoding.getIndexType().equals(actualEncoding.getIndexType())) {
                throw mismatch();
            }
            dictionary(expectedEncoding.getId(), actualEncoding.getId());
        }
        children(expected.getChildren(), actual.getChildren());
    }

    private void dictionary(long targetId, long sourceId) {
        Long prior = identifiers.putIfAbsent(targetId, sourceId);
        if (prior != null) {
            if (prior != sourceId) {
                throw mismatch();
            }
            return;
        }
        if (!sourceIdentifiers.add(sourceId)) {
            throw mismatch();
        }
        var expected = target.lookup(targetId);
        var actual = source.lookup(sourceId);
        if (expected == null || actual == null
                || expected.getEncoding().isOrdered() != actual.getEncoding().isOrdered()
                || !expected.getEncoding().getIndexType().equals(actual.getEncoding().getIndexType())) {
            throw mismatch();
        }
        // Dictionary value vector names are local to their producer; only
        // child names and physical/logical field declarations are retained.
        field(expected.getVector().getField(), actual.getVector().getField(), false);
    }

    private static TransportServerException mismatch() {
        return new TransportServerException("TRANSPORT_RESULT_SCHEMA_MISMATCH",
                "Arrow IPC sequence differs from the original schema or dictionary encoding", -1, null);
    }
}
