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

import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.DictionaryUtility;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;

/**
 * Immutable logical result schema used to compare independently opened pages.
 * This is descriptive metadata, not a read receipt or storage authority.
 * Arrow types remain internal to the transport implementation.
 */
public final class ResultSchemaIdentity {
    private static final String RESULT_ORDINAL = "pangrova:result:ordinal";
    private final Schema logical;

    private ResultSchemaIdentity(Schema logical) {
        this.logical = logical;
    }

    static ResultSchemaIdentity capture(Schema schema, DictionaryProvider dictionaries) {
        var used = new HashSet<Long>();
        List<Field> fields = schema.getFields().stream()
                .map(field -> withoutDictionaryEncoding(DictionaryUtility.toMessageFormat(field, dictionaries, used)))
                .toList();
        return new ResultSchemaIdentity(new Schema(fields, schema.getCustomMetadata()));
    }

    private static Field withoutDictionaryEncoding(Field field) {
        List<Field> children = field.getChildren().stream()
                .map(ResultSchemaIdentity::withoutDictionaryEncoding).toList();
        if (field.getDictionary() == null && children.equals(field.getChildren())) {
            return field;
        }
        // Dictionary IDs and integer index widths are per-stream physical details;
        // the declared value type, field order, nullability and metadata are logical.
        return new Field(field.getName(),
                new FieldType(field.isNullable(), field.getType(), null, field.getMetadata()), children);
    }

    /** Removes one named leading internal field while retaining exact remaining type, order and metadata. */
    public ResultSchemaIdentity withoutLeadingField(String field) {
        var fields = logical.getFields();
        if (fields.size() < 2 || !fields.get(0).getName().equals(field)) {
            throw new IllegalArgumentException("Result schema lacks the original leading internal field");
        }
        return new ResultSchemaIdentity(new Schema(fields.subList(1, fields.size()), logical.getCustomMetadata()));
    }

    /** Verifies physical stream order before projecting out its locator and wire-only metadata. */
    public ResultSchemaIdentity projectOrderedResultWithoutLeadingField(String locator) {
        return new ResultSchemaIdentity(projectOrderedSchema(logical, locator));
    }

    /** Preserve physical dictionary encoding when projecting a borrowed Arrow IPC batch. */
    static Schema projectOrderedSchema(Schema original, String locator) {
        var fields = original.getFields();
        if (fields.size() < 2 || !fields.get(0).getName().equals(locator)) {
            throw new IllegalArgumentException("Ordered result lacks its original leading field");
        }
        var application = new ArrayList<Field>(fields.size() - 1);
        for (int index = 0; index < fields.size(); index++) {
            var field = fields.get(index);
            var metadata = new HashMap<>(field.getMetadata());
            if (!Integer.toString(index).equals(metadata.remove(RESULT_ORDINAL))) {
                throw new IllegalArgumentException("Ordered result has invalid transport ordinals");
            }
            if (index > 0) {
                application.add(new Field(field.getName(),
                        new FieldType(field.isNullable(), field.getType(), field.getDictionary(), metadata),
                        field.getChildren()));
            }
        }
        return new Schema(application, original.getCustomMetadata());
    }

    Schema logical() {
        return logical;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof ResultSchemaIdentity identity && logical.equals(identity.logical);
    }

    @Override
    public int hashCode() {
        return logical.hashCode();
    }
}
