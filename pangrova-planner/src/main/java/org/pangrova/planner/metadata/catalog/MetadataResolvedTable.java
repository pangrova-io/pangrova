package org.pangrova.planner.metadata.catalog;

import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorDerivedTableHandle;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Represents a table with typed columns resolved from ConnectorTableMetadata.
 * Provides schema metadata (column names and types) to Calcite's planning
 * infrastructure via {@link #getRowType}.
 *
 * <p>Retains the exact immutable connector declaration used for planning. It
 * exposes no data-reading interface; execution belongs to Native Workers.</p>
 */
public final class MetadataResolvedTable extends AbstractTable {

    private final ConnectorTableMetadata metadata;
    private final PlanningRelationAuthority relationAuthority;
    private final Supplier<ConnectorReadSelection> selectedBinding;
    private final Supplier<ConnectorReadSelection> verifiedBinding;
    private final Supplier<TableStatistics> costingStatistics;

    /** Exposes a supplied declaration without a query-bound statistics source. */
    public MetadataResolvedTable(ConnectorTableMetadata metadata) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.relationAuthority = null;
        this.selectedBinding = null;
        this.verifiedBinding = null;
        this.costingStatistics = () -> TableStatistics.UNKNOWN;
    }

    private MetadataResolvedTable(PlanningRelationAuthority relationAuthority,
            Supplier<ConnectorReadSelection> selectedBinding, Supplier<ConnectorReadSelection> verifiedBinding,
            Supplier<TableStatistics> costingStatistics) {
        this.metadata = null;
        this.relationAuthority = relationAuthority;
        this.selectedBinding = Objects.requireNonNull(selectedBinding, "binding");
        this.verifiedBinding = verifiedBinding;
        this.costingStatistics = costingStatistics;
    }

    /** Uses the authenticated binding as the only declaration for this table. */
    public static MetadataResolvedTable fromReadBinding(Supplier<ConnectorReadSelection> binding) {
        return new MetadataResolvedTable(null, binding, binding, () -> binding.get().statistics());
    }

    static MetadataResolvedTable fromReadBinding(PlanningReadBindingResolver bindings,
            PlanningRelationAuthority relation, ConnectorReadDiscovery discovery) {
        var table = relation.display();
        return new MetadataResolvedTable(relation, () -> bindings.selectedRead(table, discovery),
                () -> bindings.resolve(table, discovery)
                        .orElseThrow(() -> new IllegalStateException("Selected table disappeared")),
                () -> bindings.statistics(table));
    }

    /** Preserves the authenticated metadata leaf for a derived scan of that same declared relation. */
    public java.util.Optional<MetadataResolvedTable> derivedMetadataInput(ConnectorReadSelection input) {
        if (relationAuthority == null || relationAuthority.relation().metadataKind().isEmpty()) {
            return java.util.Optional.empty();
        }
        var leaf = input.declaration().metadata().table();
        var display = relationAuthority.display();
        if (!display.schema().equals(leaf.schema()) || !display.table().equals(leaf.table())) {
            return java.util.Optional.empty();
        }
        Supplier<ConnectorReadSelection> verify = () -> {
            var owner = verifiedBinding.get();
            if (!(owner.handle() instanceof ConnectorDerivedTableHandle derived)
                    || derived.derivedQuery().inputs().stream().noneMatch(member -> input.equals(member.binding()))) {
                throw new IllegalStateException("Derived metadata input differs from its authenticated owner");
            }
            return input;
        };
        return java.util.Optional.of(new MetadataResolvedTable(relationAuthority, () -> input, verify,
                input::statistics));
    }

    /** Query-local typed provenance; observing it performs no connector I/O. */
    public java.util.Optional<PlanningRelationAuthority> relationAuthority() {
        return java.util.Optional.ofNullable(relationAuthority);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory) {
        return org.pangrova.planner.type.ConnectorColumnTypeMapper.rowType(declaration().typedColumns(),
                typeFactory);
    }

    @Override
    public org.apache.calcite.schema.Statistic getStatistic() {
        long rows = selectedBinding == null ? -1 : selectedBinding.get().statistics().rowCount();
        return rows < 0 ? org.apache.calcite.schema.Statistics.UNKNOWN
                : org.apache.calcite.schema.Statistics.of((double) rows, java.util.List.of());
    }

    /** Work units observed by the compiler for its already selected snapshot. */
    public long selectedSourceWorkUnits() {
        return selectedBinding == null ? -1 : selectedBinding.get().statistics().sourceWorkUnits();
    }

    /** Returns the immutable planning selection. Execution validates it before enumeration. */
    public java.util.Optional<ConnectorReadSelection> selectedReadBinding() {
        return selectedBinding == null ? java.util.Optional.empty() : java.util.Optional.of(selectedBinding.get());
    }

    /** Provides version-matched costing estimates for a direct column of the selected source. */
    public TableStatistics.ColumnStatistics selectedColumnStatistics(String column) {
        return costingStatistics.get().columnStats().getOrDefault(column, TableStatistics.ColumnStatistics.UNKNOWN);
    }

    private ConnectorTableMetadata declaration() {
        return selectedBinding == null ? metadata : selectedBinding.get().declaration().metadata();
    }

    @Override
    public <T> T unwrap(Class<T> type) {
        if (!type.isAssignableFrom(ConnectorTableMetadata.class)
                && !type.isAssignableFrom(ConnectorReadSelection.class)) {
            return super.unwrap(type);
        }
        ConnectorReadSelection selected = verifiedBinding == null ? null : verifiedBinding.get();
        var declaration = selected == null ? metadata : selected.declaration().metadata();
        if (type.isInstance(declaration)) return type.cast(declaration);
        if (type.isInstance(selected)) return type.cast(selected);
        return super.unwrap(type);
    }
}
