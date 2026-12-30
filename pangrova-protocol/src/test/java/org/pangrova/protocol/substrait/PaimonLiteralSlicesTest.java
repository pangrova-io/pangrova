package org.pangrova.protocol.substrait;

import com.google.protobuf.ByteString;
import io.substrait.proto.*;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PaimonLiteralSlicesTest {
    @Test void completeOriginalPreservesUnevenBoundariesAndRepeatedValuesAcrossUnionInputs(){
        var left=read(0,71);var right=read(71,196);
        var wire=encoded(Rel.newBuilder().setSet(SetRel.newBuilder().setOp(SetRel.SetOp.SET_OP_UNION_ALL)
                .addInputs(left).addInputs(right)).build());
        var original=InsertLiteralRows.decode(wire,List.of("id"));
        var pieces=PaimonLiteralSlices.split(wire,List.of("id"),3);
        assertThat(pieces).hasSize(3);
        var actual=new ArrayList<org.pangrova.types.value.TypedRow>();
        for(int i=0;i<pieces.size();i++){
            var rows=InsertLiteralRows.decode(pieces.get(i),List.of("id"));
            assertThat(rows).containsExactlyElementsOf(original.subList(196*i/3,196*(i+1)/3));
            actual.addAll(rows);
        }
        assertThat(actual).containsExactlyElementsOf(original);
        assertThat(original.stream().map(row->row.getLong("id")).distinct().count()).isEqualTo(13L);
        assertThat(PaimonLiteralSlices.split(wire,List.of("id"),1)).isEmpty();
        assertThat(PaimonLiteralSlices.split(encoded(read(0,127)),List.of("id"),16)).isEmpty();
    }

    private static ByteString encoded(Rel input){
        return Plan.newBuilder().addRelations(PlanRel.newBuilder().setRoot(RelRoot.newBuilder()
                .setInput(input).addNames("id"))).build().toByteString();
    }

    private static Rel read(int from,int to){
        var type=Type.newBuilder().setI64(Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED));
        var schema=NamedStruct.newBuilder().addNames("id").setStruct(Type.Struct.newBuilder().addTypes(type));
        var table=ReadRel.VirtualTable.newBuilder();
        for(int i=from;i<to;i++)table.addExpressions(Expression.Nested.Struct.newBuilder()
                .addFields(Expression.newBuilder().setLiteral(Expression.Literal.newBuilder().setI64(i%13))));
        return Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema).setVirtualTable(table)).build();
    }
}
