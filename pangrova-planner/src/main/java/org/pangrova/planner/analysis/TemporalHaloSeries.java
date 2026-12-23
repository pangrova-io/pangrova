package org.pangrova.planner.analysis;

import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelWriter;
import org.apache.calcite.rel.SingleRel;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.sql.type.SqlTypeName;

import java.util.List;

/** Internal observation fan-out, lowered to the original bounded Native lateral series. */
public final class TemporalHaloSeries extends SingleRel {
    private final boolean nearest;

    TemporalHaloSeries(RelNode input, boolean nearest) {
        this(input, input.getTraitSet(), nearest);
    }

    private TemporalHaloSeries(RelNode input, RelTraitSet traits, boolean nearest) {
        super(input.getCluster(), traits, input);
        this.nearest = nearest;
    }

    public boolean nearest() {
        return nearest;
    }

    @Override
    protected RelDataType deriveRowType() {
        return getCluster().getTypeFactory().builder().addAll(input.getRowType().getFieldList())
                .add("val", SqlTypeName.BIGINT).build();
    }

    @Override
    public RelWriter explainTerms(RelWriter writer) {
        return super.explainTerms(writer).item("nearest", nearest);
    }

    @Override
    public RelNode copy(RelTraitSet traits, List<RelNode> inputs) {
        return new TemporalHaloSeries(sole(inputs), traits, nearest);
    }
}
