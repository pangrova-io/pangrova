package org.pangrova.query.api.lineage;

import org.pangrova.governance.api.enums.ColumnDerivationKind;
import org.pangrova.governance.api.lineage.ExternalMediaInputReadReceipt;
import org.pangrova.governance.api.lineage.SourceSnapshot;

import org.pangrova.common.api.annotation.Experimental;

import java.util.List;
import java.util.Objects;

/** Immutable logical dataset lineage captured from the authorized query plan. */
@Experimental
public record QueryLineageMetadata(List<Dataset> inputs, List<Dataset> outputs) {
    public QueryLineageMetadata {
        inputs = List.copyOf(inputs);
        outputs = List.copyOf(outputs);
        if (outputs.stream().anyMatch(output -> output.inputReadReceipt() != null)) {
            throw new IllegalArgumentException("Read receipts name inputs, never lineage outputs");
        }
    }

    public static QueryLineageMetadata empty() {
        return new QueryLineageMetadata(List.of(), List.of());
    }

    /**
     * One lineage dataset.
     *
     * @param sourceSnapshot exact source revision this dataset was read from, or null when the
     *                       producing boundary does not pin one
     */
    public record Dataset(String namespace, String name, List<Column> columns,
            SourceSnapshot sourceSnapshot, ExternalMediaInputReadReceipt inputReadReceipt) {
        public Dataset(String namespace, String name, List<Column> columns, SourceSnapshot sourceSnapshot) {
            this(namespace, name, columns, sourceSnapshot, null);
        }

        public Dataset {
            Objects.requireNonNull(namespace, "namespace");
            Objects.requireNonNull(name, "name");
            columns = List.copyOf(columns);
            if (inputReadReceipt != null) {
                inputReadReceipt.requireSnapshot(sourceSnapshot);
            }
        }
    }

    public record Column(String name, List<SourceColumn> sources, ColumnDerivationKind derivation) {
        public Column {
            Objects.requireNonNull(name, "name");
            sources = List.copyOf(sources);
            Objects.requireNonNull(derivation, "derivation");
        }
    }

    public record SourceColumn(String namespace, String dataset, String column) {
        public SourceColumn {
            Objects.requireNonNull(namespace, "namespace");
            Objects.requireNonNull(dataset, "dataset");
            Objects.requireNonNull(column, "column");
        }
    }
}
