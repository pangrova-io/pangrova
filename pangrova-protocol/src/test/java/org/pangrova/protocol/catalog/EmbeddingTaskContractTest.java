package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.junit.jupiter.api.Test;
import org.pangrova.protocol.http.TaskSubmission;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.type.VectorLogicalType;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

final class EmbeddingTaskContractTest {
    private static final String MODEL = "catalog_model";
    private static final ByteString DIGEST = ByteString.copyFromUtf8("a".repeat(32));

    @Test
    void embeddingPurposeCannotBeReinterpretedAsAnotherTask() throws Exception {
        var read = TaskRequest.newBuilder().setTaskKind(TaskKind.TASK_KIND_READ).build();
        var selection = EmbeddingTaskContract.selection(MODEL, DIGEST);
        var wire = TaskSubmission.parseFrom(SubmitTaskRequest.from(read).encode(selection));
        assertThat(wire.getEmbeddingApproval()).isEqualTo(selection);
        assertThat(wire.getTableFreeApproval()).isEmpty();
        assertThat(SubmitTaskRequest.decode(wire.toByteArray()).taskApproval()).isEqualTo(selection);
        assertThatThrownBy(() -> SubmitTaskRequest.decode(wire.toBuilder().setTableFreeApproval(DIGEST)
                .build().toByteArray())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SubmitTaskRequest.decode(wire.toBuilder().clearEmbeddingApproval()
                .setTableFreeApproval(selection).build().toByteArray())).isInstanceOf(IllegalArgumentException.class);
        var lance = SubmitTaskRequest.EXTERNAL_LANCE_READ_PREFIX.concat(DIGEST);
        assertThatThrownBy(() -> SubmitTaskRequest.decode(wire.toBuilder().setExternalLanceReadApproval(lance)
                .build().toByteArray())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SubmitTaskRequest.decode(wire.toBuilder().setEmbeddingApproval(lance)
                .build().toByteArray())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SubmitTaskRequest.decode(wire.toBuilder().clearEmbeddingApproval()
                .setExternalLanceReadApproval(selection).build().toByteArray())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SubmitTaskRequest.decode(wire.toBuilder().setEmbeddingApproval(DIGEST)
                .build().toByteArray())).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> SubmitTaskRequest.from(read.toBuilder().setTaskKind(TaskKind.TASK_KIND_WRITE)
                .build()).encode(selection)).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void modelNameAndDigestAreBothRequiredAndTheOpaqueApprovalIsInsufficient() {
        assertThatThrownBy(() -> EmbeddingTaskContract.selection("*", DIGEST))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> EmbeddingTaskContract.selection(MODEL, ByteString.copyFrom(new byte[32])))
                .isInstanceOf(IllegalArgumentException.class);
        var approval = EmbeddingTaskContract.selection(MODEL, DIGEST).concat(DIGEST);
        var plan = EmbeddingTaskContract.plan(MODEL, "private text", "result",
                VectorLogicalType.create(384).getSubstraitType());
        var unbound = TaskRequest.newBuilder().setSubstraitPlan(plan.toByteString()).build();
        assertThatThrownBy(() -> EmbeddingTaskContract.require(unbound, approval))
                .isInstanceOf(IllegalArgumentException.class);
        var extra = plan.toBuilder().addRelations(plan.getRelations(0)).build();
        assertThatThrownBy(() -> EmbeddingTaskContract.require(
                unbound.toBuilder().setSubstraitPlan(extra.toByteString()).build(), approval))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
