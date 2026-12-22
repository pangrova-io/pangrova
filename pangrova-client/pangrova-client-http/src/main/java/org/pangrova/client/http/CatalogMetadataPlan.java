package org.pangrova.client.http;

import org.pangrova.common.client.enums.ClientFailureCode;
import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.transport.client.schema.ColumnDescriptor;
import org.pangrova.transport.client.ResultCursor;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Predicate;

/** One native metadata statement, declared schema authority, and detached row projection. */
record CatalogMetadataPlan<T>(String sql, Schema schema, BiFunction<ResultCursor, List<ColumnDescriptor>, T> decoder,
        Predicate<T> filter) {
    CatalogMetadataPlan {
        Objects.requireNonNull(sql, "Metadata statement");
        Objects.requireNonNull(schema, "Metadata schema authority");
        Objects.requireNonNull(decoder, "Metadata row decoder");
        Objects.requireNonNull(filter, "Metadata row filter");
    }

    sealed interface Schema permits FixedSchema, ConnectorSchema {
        void validate(List<ColumnDescriptor> columns);
    }

    record FixedSchema(List<Field> fields) implements Schema {
        FixedSchema {
            fields = List.copyOf(fields);
        }

        @Override
        public void validate(List<ColumnDescriptor> columns) {
            if (columns.size() != fields.size()) throw invalid();
            for (int index = 0; index < fields.size(); index++) {
                var expected = fields.get(index);
                var actual = columns.get(index);
                if (!expected.name().equals(actual.name()) || expected.sqlType() != actual.sqlType()) throw invalid();
            }
        }
    }

    /** Connector native relations declare their own actual schema, not a fabricated cross-format one. */
    static final class ConnectorSchema implements Schema {
        static final ConnectorSchema INSTANCE = new ConnectorSchema();

        private ConnectorSchema() {}

        @Override
        public void validate(List<ColumnDescriptor> columns) {
            if (columns.isEmpty()) throw invalid();
            var names = new HashSet<String>();
            for (var column : columns) {
                if (column.name() == null || column.name().isEmpty() || !names.add(column.name())) throw invalid();
            }
        }
    }

    static PangrovaProtocolException invalid() {
        return new PangrovaProtocolException(ClientFailureCode.INVALID_CATALOG_METADATA_RESPONSE.code(),
                "Native catalog metadata differs from its expected schema or row contract", -1);
    }

    record Field(String name, int sqlType) {}
}
