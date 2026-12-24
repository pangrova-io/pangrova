package org.pangrova.protocol.type;

import com.google.protobuf.ByteString;
import io.substrait.proto.NamedStruct;
import io.substrait.proto.Type;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.capability.BuiltInCapabilityCatalog;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.protocol.v2.TabularOutputCohort;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TabularVectorSchemaContractTest {
    public static final org.pangrova.protocol.v2.LogicalType FIRST =
            VectorLogicalType.create(3, VectorLogicalType.FLOAT32, true, false);
    public static final org.pangrova.protocol.v2.LogicalType SECOND =
            VectorLogicalType.create(4, VectorLogicalType.FLOAT64, false, true);
    public static final NamedStruct SCHEMA = NamedStruct.newBuilder().addAllNames(List.of("id", "a", "b"))
            .setStruct(Type.Struct.newBuilder().setNullability(Type.Nullability.NULLABILITY_REQUIRED)
                    .addTypes(Type.newBuilder().setI64(Type.I64.newBuilder()
                            .setNullability(Type.Nullability.NULLABILITY_REQUIRED)))
                    .addTypes(FIRST.getSubstraitType()).addTypes(SECOND.getSubstraitType())).build();
    public static final List<ResultColumnLogicalType> TYPES = List.of(
            ResultColumnLogicalType.newBuilder().setColumnIndex(1).setLogicalType(FIRST).build(),
            ResultColumnLogicalType.newBuilder().setColumnIndex(2).setLogicalType(SECOND).build());

    @Test
    public void bindsCanonicalTypesAndRejectsOrdinalPrecisionAndNullabilityErrors() {
        var expected = TabularVectorSchemaContract.commitment(SCHEMA, TYPES);
        assertThat(java.util.HexFormat.of().formatHex(expected.toByteArray()))
                .isEqualTo("58019d021968a8aead59587f5fb45e1cd80eedc7efdb7140bad4e82432f70c25");
        assertThat(TabularVectorSchemaContract.commitment(SCHEMA, List.of())).isEqualTo(ByteString.EMPTY);
        assertThat(TabularVectorSchemaContract.commitment(SCHEMA, List.of(TYPES.get(0).toBuilder()
                .setLogicalType(VectorLogicalType.create(5, VectorLogicalType.FLOAT32, true, false)).build(),
                TYPES.get(1)))).isNotEqualTo(expected);
        for (var invalid : List.of(List.of(TYPES.get(1), TYPES.get(0)),
                List.of(TYPES.get(0), TYPES.get(0)),
                List.of(TYPES.get(0).toBuilder().setColumnIndex(0).build()),
                List.of(TYPES.get(0).toBuilder().setColumnIndex(-1).build()),
                List.of(TYPES.get(0).toBuilder().setLogicalType(VectorLogicalType.create(
                        3, VectorLogicalType.FLOAT64, true, false)).build()),
                List.of(TYPES.get(0).toBuilder().setLogicalType(VectorLogicalType.create(
                        3, VectorLogicalType.FLOAT32, false, false)).build()),
                List.of(TYPES.get(0).toBuilder().setLogicalType(VectorLogicalType.create(
                        3, VectorLogicalType.FLOAT32, true, true)).build()),
                List.of(TYPES.get(0).toBuilder().setLogicalType(FIRST.toBuilder()
                        .setCanonicalSql("VECTOR(999)").build()).build()))) {
            assertThatThrownBy(() -> TabularVectorSchemaContract.commitment(SCHEMA, invalid))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    public void mapsOnlyTypedColumnsToExactReorderedProjectionAndRequiresOwnRole() {
        var projected = TabularVectorSchemaContract.project(SCHEMA, TYPES, List.of("b", "id", "a"));
        assertThat(projected).containsExactly(TYPES.get(1).toBuilder().setColumnIndex(0).build(),
                TYPES.get(0).toBuilder().setColumnIndex(2).build());
        assertThat(TabularVectorSchemaContract.project(SCHEMA, TYPES, List.of("id"))).isEmpty();
        assertThatThrownBy(() -> TabularVectorSchemaContract.project(SCHEMA, TYPES, List.of("a", "a")))
                .isInstanceOf(IllegalArgumentException.class);
        var target = ArtifactWriteBinding.newBuilder().setTabularOutputSchema(SCHEMA)
                .setTabularOutputCohort(TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)
                .addAllTabularOutputLogicalTypes(TYPES).build();
        var typed = OperatorBinding.newBuilder().setCapability(BuiltInCapabilityCatalog.tabularExportTypedVectorPlanRef())
                .setOutputArtifact(target).build();
        TabularVectorSchemaContract.requireSinkRole(typed);
        assertThatThrownBy(() -> TabularVectorSchemaContract.requireSinkRole(typed.toBuilder()
                .setCapability(BuiltInCapabilityCatalog.tabularExportPlanRef()).build()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> TabularVectorSchemaContract.requireSinkRole(typed.toBuilder()
                .setOutputArtifact(target.toBuilder().clearTabularOutputLogicalTypes()).build()))
                .isInstanceOf(IllegalArgumentException.class);
        TabularVectorSchemaContract.requireSinkRole(typed.toBuilder()
                .setCapability(BuiltInCapabilityCatalog.tabularExportPlanRef())
                .setOutputArtifact(target.toBuilder().clearTabularOutputLogicalTypes()).build());
    }
}
