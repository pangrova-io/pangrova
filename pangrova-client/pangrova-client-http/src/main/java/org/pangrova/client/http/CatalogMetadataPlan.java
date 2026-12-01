package org.pangrova.client.http;

import org.pangrova.common.client.exception.PangrovaProtocolException;
import org.pangrova.transport.client.ColumnDescriptor;
import org.pangrova.transport.client.ResultCursor;

import java.util.List;
import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;

/** One fixed native metadata statement, exact result schema, and typed row projection. */
record CatalogMetadataPlan<T>(String sql, List<Field> schema, Function<ResultCursor, T> decoder,
        Predicate<T> filter) {
    CatalogMetadataPlan {
        Objects.requireNonNull(sql, "Metadata statement");
        schema = List.copyOf(schema);
        Objects.requireNonNull(decoder, "Metadata row decoder");
        Objects.requireNonNull(filter, "Metadata row filter");
    }

    void validate(List<ColumnDescriptor> columns) {
        if (columns.size() != schema.size()) throw invalid();
        for (int index = 0; index < schema.size(); index++) {
            var expected = schema.get(index);
            var actual = columns.get(index);
            if (!expected.name().equals(actual.name()) || expected.sqlType() != actual.sqlType()) throw invalid();
        }
    }

    static PangrovaProtocolException invalid() {
        return new PangrovaProtocolException("INVALID_CATALOG_METADATA",
                "Native catalog metadata differs from its expected schema or row contract", -1);
    }

    record Field(String name, int sqlType) {}
}
