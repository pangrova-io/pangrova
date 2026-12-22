package org.pangrova.protocol.substrait;

import com.google.protobuf.Any;
import io.substrait.proto.ExtensionMultiRel;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.ReadRel;
import io.substrait.proto.Rel;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.RelationDetailEnvelope;
import org.pangrova.protocol.v2.TemporalMatchDetail;
import org.pangrova.protocol.v2.TemporalMatchKey;
import org.pangrova.protocol.v2.TemporalMatchMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class TemporalMatchContractTest {
    @Test
    void outerDescriptorDerivesLogicalOutputWithNullableObservationFields() {
        var join = relation(valid().setLeftOuter(true).build(), observations());
        var layout = SubstraitRelationLayout.describeTree(join).layout(join);
        assertThat(layout.outputSchema().getNamesList()).containsExactly(
                "episode", "frame_ns", "obs_episode", "obs_ns", "seq", "observation");
        for (int i = 0; i < 6; i++) {
            assertThat(layout.outputSchema().getStruct().getTypes(i).getI64().getNullability())
                    .isEqualTo(i < 2 ? Type.Nullability.NULLABILITY_REQUIRED : Type.Nullability.NULLABILITY_NULLABLE);
        }
        var inner = relation(valid().build(), observations());
        assertThat(SubstraitRelationLayout.describeTree(inner).layout(inner)
                .outputSchema().getStruct().getTypes(5).getI64().getNullability())
                .isEqualTo(Type.Nullability.NULLABILITY_REQUIRED);
    }

    @Test
    void missingExplicitToleranceUnknownModeAndBudgetOverflowAreNotImplicitDefaults() {
        assertInvalid(valid().clearToleranceNs().build(), "bounded matching parameters");
        assertInvalid(valid().setModeValue(99).build(), "bounded matching parameters");
        assertInvalid(valid().setMaxInputBytes(TemporalMatchContract.MAX_INPUT_BYTES + 1).build(),
                "bounded matching parameters");
        assertInvalid(valid().setToleranceNs(-1).build(), "bounded matching parameters");
    }

    @Test
    void repeatedOrdinalAndMissingOrOutOfRangeKeyAreRejected() {
        assertInvalid(valid().setObservationIdOrdinal(2).build(), "distinct direct BIGINT");
        assertInvalid(valid().setObservationIdOrdinal(100).build(), "distinct direct BIGINT");
        assertInvalid(valid().setGroupKeys(0, TemporalMatchKey.newBuilder().setReferenceOrdinal(0)).build(),
                "declare both key ordinals");
    }

    private static Rel relation(TemporalMatchDetail match, Rel observations) {
        return Rel.newBuilder().setExtensionMulti(ExtensionMultiRel.newBuilder()
                .addInputs(read("episode", "frame_ns")).addInputs(observations)
                .setDetail(Any.pack(RelationDetailEnvelope.newBuilder().setSchemaVersion(1)
                        .setTemporalMatch(match).build()))).build();
    }

    private static void assertInvalid(TemporalMatchDetail detail, String expected) {
        var relation = relation(detail, observations());
        assertThatThrownBy(() -> SubstraitRelationLayout.describeTree(relation)).hasMessageContaining(expected);
    }

    private static TemporalMatchDetail.Builder valid() {
        return TemporalMatchDetail.newBuilder().setPlanNodeId("asof-node")
                .addGroupKeys(TemporalMatchKey.newBuilder().setReferenceOrdinal(0).setObservationOrdinal(0))
                .setReferenceTimeOrdinal(1).setObservationTimeOrdinal(1)
                .setObservationSequenceOrdinal(2).setObservationIdOrdinal(3)
                .setMode(TemporalMatchMode.TEMPORAL_MATCH_MODE_AT_OR_BEFORE)
                .setToleranceNs(0)
                .setMaxInputRows(TemporalMatchContract.MAX_INPUT_ROWS)
                .setMaxInputBytes(TemporalMatchContract.MAX_INPUT_BYTES);
    }

    private static Rel observations() {
        return read("obs_episode", "obs_ns", "seq", "observation");
    }

    private static Rel read(String... names) {
        var schema = NamedStruct.newBuilder();
        var structure = Type.Struct.newBuilder();
        for (String name : names) {
            schema.addNames(name);
            structure.addTypes(Type.newBuilder().setI64(
                    Type.I64.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)));
        }
        structure.setNullability(Type.Nullability.NULLABILITY_REQUIRED);
        return Rel.newBuilder().setRead(ReadRel.newBuilder().setBaseSchema(schema.setStruct(structure))
                .setNamedTable(ReadRel.NamedTable.newBuilder().addNames("fixture"))).build();
    }
}
