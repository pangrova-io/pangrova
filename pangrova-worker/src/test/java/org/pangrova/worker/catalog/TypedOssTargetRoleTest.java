package org.pangrova.worker.catalog;

import org.junit.jupiter.api.Test;
import org.pangrova.protocol.v2.ArtifactStorageAuthority;
import org.pangrova.protocol.v2.ArtifactWriteBinding;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.DataSplit;
import org.pangrova.protocol.v2.ExactObjectRevisionRef;
import org.pangrova.protocol.v2.OperatorBinding;
import org.pangrova.protocol.v2.ResultColumnLogicalType;
import org.pangrova.protocol.v2.TabularOutputCohort;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TrainingReadDetail;

import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class TypedOssTargetRoleTest {
    @Test
    void signedRoleOnlyAcceptsTypedOrderedExportAndTypedResultNotOrdinaryStorage() {
        var role = new TypedOssTargetRole("worker-1", "a".repeat(64), Set.of("iceberg"));
        var source = CatalogExecutionBinding.newBuilder().setCatalogName("source").setConnectorProvider("iceberg");
        var target = CatalogExecutionBinding.newBuilder().setCatalogName("target").setConnectorProvider("iceberg");
        var authority = ArtifactStorageAuthority.newBuilder().setCatalog(target)
                .setExactRevisionProvider(ExactObjectRevisionRef.Provider.PROVIDER_OSS)
                .setRootUri("oss://target/warehouse/export").build();
        var logical = ResultColumnLogicalType.newBuilder().setColumnIndex(0)
                .setLogicalType(org.pangrova.protocol.type.VectorLogicalType.create(3)).build();
        var schema = io.substrait.proto.NamedStruct.newBuilder().addNames("embedding")
                .setStruct(io.substrait.proto.Type.Struct.newBuilder()
                        .setNullability(io.substrait.proto.Type.Nullability.NULLABILITY_REQUIRED)
                        .addTypes(logical.getLogicalType().getSubstraitType())).build();
        var output = ArtifactWriteBinding.newBuilder().setArtifactType("TABULAR_EXPORT")
                .setStorageAuthority(authority).setTabularOutputSchema(schema)
                .setTabularOutputCohort(TabularOutputCohort.TABULAR_OUTPUT_COHORT_ORDERED_CHUNKS_V1)
                .addTabularOutputLogicalTypes(logical).build();
        var split = DataSplit.newBuilder().setCatalog(source).setSourceId("source.raw.docs")
                .setOpaqueLocation("s3://original/warehouse/docs.parquet").build();
        var task = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_BACKGROUND_EXPORT).addSplits(split)
                .addOperatorBindings(OperatorBinding.newBuilder().setOutputArtifact(output)).build();
        assertThat(role.permits(task, Optional.empty())).isTrue();
        assertThat(role.permits(task.toBuilder().setSplits(0, split.toBuilder()
                .setOpaqueLocation("oss://wrong/warehouse/docs.parquet")).build(), Optional.empty())).isFalse();
        assertThat(role.permits(task.toBuilder().setSplits(0, split.toBuilder().setCatalog(target)).build(),
                Optional.empty())).isFalse();
        assertThat(role.permits(task.toBuilder().addSplits(split.toBuilder().setSourceId("source.raw.other")).build(),
                Optional.empty())).isFalse();
        assertThat(role.permits(task.toBuilder().setOperatorBindings(0, OperatorBinding.newBuilder()
                .setOutputArtifact(output.toBuilder().clearTabularOutputLogicalTypes())).build(),
                Optional.empty())).isFalse();
        assertThat(role.permits(task.toBuilder().setTaskKind(TaskKind.TASK_KIND_READ).build(),
                Optional.empty())).isFalse();
        var read = TrainingReadDetail.newBuilder().setStorageAuthority(authority).addSourceLogicalTypes(logical).build();
        var direct = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ).build();
        assertThat(role.permits(direct, Optional.of(read))).isTrue();
        assertThat(role.permits(direct, Optional.of(read.toBuilder().clearSourceLogicalTypes().build()))).isFalse();
    }
}
