package org.pangrova.planner.metadata.catalog;

import org.pangrova.connector.api.metadata.ConnectorReadDiscovery;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorDerivedQuery;
import org.pangrova.connector.api.metadata.table.ConnectorDerivedTableHandle;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.impl.AbstractTable;
import org.apache.calcite.sql2rel.InitializerExpressionFactory;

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
    private final InitializerExpressionFactory columnInitializer = new MetadataColumnInitializer(this::declaration);

    /** Exposes a supplied declaration without a query-bound statistics source. */
    public MetadataResolvedTable(ConnectorTableMetadata metadata) {
        this.metadata = Objects.requireNonNull(metadata, "metadata");
        this.relationAuthority = null;
        this.selectedBinding = null;
        this.verifiedBinding = null;
        this.costingStatistics = () -> TableStatistics.UNKNOWN;
    }

    private MetadataResolvedTable(ConnectorTableMetadata definition, PlanningRelationAuthority relationAuthority,
            Supplier<ConnectorReadSelection> selectedBinding, Supplier<ConnectorReadSelection> verifiedBinding,
            Supplier<TableStatistics> costingStatistics) {
        this.metadata = definition;
        this.relationAuthority = relationAuthority;
        this.selectedBinding = Objects.requireNonNull(selectedBinding, "binding");
        this.verifiedBinding = verifiedBinding;
        this.costingStatistics = costingStatistics;
    }

    /** Uses the authenticated binding as the only declaration for this table. */
    public static MetadataResolvedTable fromReadBinding(Supplier<ConnectorReadSelection> binding) {
        return new MetadataResolvedTable(null, null, binding, binding, () -> binding.get().statistics());
    }

    static MetadataResolvedTable fromSelected(PlanningRelationAuthority authority,
            Supplier<ConnectorReadSelection> checked) {
        return new MetadataResolvedTable(null, authority, checked, checked, () -> checked.get().statistics());
    }

    static MetadataResolvedTable fromReadBinding(PlanningReadBindingResolver bindings,
            PlanningRelationAuthority relation, ConnectorReadDiscovery discovery) {
        return fromDiscovery(bindings, relation, discovery, null);
    }

    static MetadataResolvedTable fromDiscovery(PlanningReadBindingResolver bindings,
            PlanningRelationAuthority relation, ConnectorReadDiscovery discovery, ConnectorTableMetadata definition) {
        var table = relation.display();
        return new MetadataResolvedTable(definition, relation, () -> bindings.selectedRead(table, discovery),
                () -> bindings.resolve(table, discovery)
                        .orElseThrow(() -> new IllegalStateException("Selected table disappeared")),
                () -> bindings.statistics(table));
    }

    /** A frozen definition can select a typed metadata sibling on the same authenticated base. */
    public java.util.Optional<MetadataResolvedTable> derivedMetadataInput(ConnectorDerivedQuery.Input input) {
        if (relationAuthority == null) return java.util.Optional.empty();
        var binding = input.binding();
        var authority = relationAuthority.derivedMetadata(
                binding.declaration().metadata().table(), input.metadataKind());
        if (authority.isEmpty()) return java.util.Optional.empty();
        requireDerivedMember(selectedBinding.get(), input);
        Supplier<ConnectorReadSelection> verify = () -> {
            requireDerivedMember(verifiedBinding.get(), input);
            return binding;
        };
        return java.util.Optional.of(new MetadataResolvedTable(null, authority.orElseThrow(), () -> binding, verify,
                binding::statistics));
    }

    private static void requireDerivedMember(ConnectorReadSelection owner, ConnectorDerivedQuery.Input input) {
        if (!(owner.handle() instanceof ConnectorDerivedTableHandle derived)
                || !derived.derivedQuery().inputs().contains(input)) {
            throw new IllegalStateException("Derived metadata input differs from its authenticated owner");
        }
    }

    /** Query-local typed provenance; observing it performs no connector I/O. */
    public java.util.Optional<PlanningRelationAuthority> relationAuthority() {
        return java.util.Optional.ofNullable(relationAuthority);
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory typeFactory) {
        var columns = declaration().typedColumns();
        if (columns.stream().anyMatch(column -> ConnectorTableHandle.STABLE_ROW_ID
                .equalsIgnoreCase(column.name()))) {
            throw new IllegalArgumentException("A declared column cannot replace the internal stable row identity");
        }
        return org.pangrova.planner.type.ConnectorColumnTypeMapper.rowType(columns, typeFactory);
    }

    @Override
    public org.apache.calcite.schema.Statistic getStatistic() {
        long rows = metadata != null ? -1 : selectedBinding.get().statistics().rowCount();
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
        return metadata != null ? metadata : selectedBinding.get().declaration().metadata();
    }

    @Override
    public <T> T unwrap(Class<T> type) {
        if (type == InitializerExpressionFactory.class) {
            return type.cast(columnInitializer);
        }
        if (!type.isAssignableFrom(ConnectorTableMetadata.class)
                && !type.isAssignableFrom(ConnectorReadSelection.class)) {
            return super.unwrap(type);
        }
        if (type.isInstance(metadata)) return type.cast(metadata);
        ConnectorReadSelection selected = verifiedBinding == null ? null : verifiedBinding.get();
        var declaration = selected == null ? metadata : selected.declaration().metadata();
        if (type.isInstance(declaration)) return type.cast(declaration);
        if (type.isInstance(selected)) return type.cast(selected);
        return super.unwrap(type);
    }
}
