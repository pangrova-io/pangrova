package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import io.substrait.proto.Expression;
import io.substrait.proto.ReadRel;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonEmptyLiteralPlanTest {
    @Test
    void onlyCompleteTypedSourceFreeZeroIsAnEmptyInsert() {
        var nonempty = TableFreeReadTaskContract.plan(7, "EXPR$0");
        var plan = nonempty.toBuilder();
        var read = plan.getRelationsBuilder(0).getRootBuilder().getInputBuilder().getReadBuilder();
        read.setVirtualTable(ReadRel.VirtualTable.getDefaultInstance());
        var zero = plan.build().toByteString();
        var target = List.of("id");
        assertThat(PaimonEmptyLiteralPlan.matches(zero, target)).isTrue();
        assertThat(PaimonEmptyLiteralPlan.matches(nonempty.toByteString(), target)).isFalse();
        assertThat(PaimonEmptyLiteralPlan.matches(zero, List.of("id", "value"))).isFalse();
        assertThat(PaimonEmptyLiteralPlan.matches(ByteString.copyFromUtf8("invalid"), target)).isFalse();
        read.setNamedTable(ReadRel.NamedTable.newBuilder().addNames("actual_input"));
        read.setFilter(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setBoolean(false)));
        assertThat(PaimonEmptyLiteralPlan.matches(plan.build().toByteString(), target)).isFalse();
        read.setVirtualTable(ReadRel.VirtualTable.getDefaultInstance());
        assertThat(PaimonEmptyLiteralPlan.matches(plan.build().toByteString(), target)).isFalse();
        read.clearFilter();
        read.getBaseSchemaBuilder().getStructBuilder().getTypesBuilder(0).getI32Builder().setTypeVariationReference(1);
        assertThat(PaimonEmptyLiteralPlan.matches(plan.build().toByteString(), target)).isFalse();
    }
}
