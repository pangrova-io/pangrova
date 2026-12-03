package org.pangrova.planner.analysis;

import java.util.List;

import com.google.common.collect.ImmutableList;
import org.apache.calcite.plan.RelOptTable;
import org.apache.calcite.prepare.RelOptTableImpl;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.logical.LogicalTableScan;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.Statistic;
import org.apache.calcite.schema.Statistics;
import org.apache.calcite.schema.TranslatableTable;
import org.apache.calcite.schema.impl.AbstractTable;
import org.pangrova.planner.type.ConnectorColumnTypeMapper;
import org.pangrova.planner.metadata.catalog.MetadataResolvedTable;
import org.pangrova.connector.api.metadata.table.ConnectorDerivedQuery;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;

/** A definition-local alias becomes an ordinary scan of its exact physical identity. */
final class DerivedQueryInputTable extends AbstractTable implements TranslatableTable {
    private final ConnectorReadSelection binding;
    private final ImmutableList<String> qualifiedName;
    private final MetadataResolvedTable metadataInput;

    DerivedQueryInputTable(ConnectorDerivedQuery.Input input, List<String> catalogPath, MetadataResolvedTable owner) {
        this.binding = input.binding();
        metadataInput = owner == null ? null : owner.derivedMetadataInput(input).orElse(null);
        var name = binding.declaration().metadata().table();
        qualifiedName = ImmutableList.<String>builder().addAll(catalogPath)
                .add(name.schema(), name.table()).build();
    }

    @Override
    public RelDataType getRowType(RelDataTypeFactory factory) {
        return ConnectorColumnTypeMapper.rowType(binding.declaration().metadata().typedColumns(), factory);
    }

    @Override
    public Statistic getStatistic() {
        long rows = binding.statistics().rowCount();
        return rows < 0 ? Statistics.UNKNOWN : Statistics.of((double) rows, List.of());
    }

    @Override
    public RelNode toRel(RelOptTable.ToRelContext context, RelOptTable alias) {
        var physical = RelOptTableImpl.create(alias.getRelOptSchema(),
                getRowType(context.getCluster().getTypeFactory()), this, qualifiedName);
        return LogicalTableScan.create(context.getCluster(), physical, List.of());
    }

    @Override
    public <T> T unwrap(Class<T> type) {
        if (metadataInput != null) {
            if (type == MetadataResolvedTable.class) return type.cast(metadataInput);
            if (type == ConnectorReadSelection.class || type == ConnectorTableMetadata.class) {
                return metadataInput.unwrap(type);
            }
        }
        if (type.isInstance(binding)) return type.cast(binding);
        if (type.isInstance(binding.declaration().metadata())) return type.cast(binding.declaration().metadata());
        return super.unwrap(type);
    }
}
