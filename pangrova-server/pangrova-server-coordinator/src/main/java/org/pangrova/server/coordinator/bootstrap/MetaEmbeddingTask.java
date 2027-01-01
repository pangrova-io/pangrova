package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.ai.api.embedding.EmbeddingModelBindingIdentity;
import org.pangrova.ai.control.model.EmbeddingModelExecutionAdmission;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.metastore.client.EmbeddingAuthorityClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.EmbeddingTaskContract;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.scheduler.placement.ExactModelResolver;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.regex.Pattern;

/** Selects an exact model revision for a sealed call. Worker admission reads the current grant and row again. */
final class MetaEmbeddingTask {
    private static final Pattern QUERY = Pattern.compile(
            "SELECT +AI_EMBED *\\( *'([A-Za-z_][A-Za-z_0-9]{0,127})' *, *'((?:[^']|''){1,512})' *\\)"
                    + "(?: +AS +([A-Za-z_][A-Za-z_0-9]{0,63}))?", Pattern.CASE_INSENSITIVE);

    private MetaEmbeddingTask() {}

    static ByteString select(CoordinatorMetaRuntime runtime, WorkerInfo worker, TaskRequest task,
            Instant deadline, MetaCallDeadline workflow) {
        if (task.getSplitsCount() != 0 || task.getOperatorBindingsCount() != 1
                || !task.getOperatorBindings(0).hasModel()) return ByteString.EMPTY;
        var operator = task.getOperatorBindings(0);
        var binding = operator.getModel();
        var name = binding.getModel().getId();
        var security = task.getSecurity();
        var rows = runtime.embeddingAuthority().read(security.getTenantId(), security.getPrincipal(),
                Optional.of(name), false, deadline, workflow).orElseThrow(MetaEmbeddingTask::denied);
        if (rows.size() != 1) throw denied();
        var row = rows.get(0);
        var descriptor = MetaEmbeddingRegistry.decode(row).descriptor();
        var active = ExactModelResolver.resolve(List.of(worker.capabilityInventory()), name, operator.getCapability());
        EmbeddingModelExecutionAdmission.requireCompatible(descriptor, active);
        if (!active.getModel().equals(binding.getModel())
                || !binding.getBindingContractSha256().equals(ByteString.copyFrom(
                        EmbeddingModelBindingIdentity.sha256(descriptor)))
                || descriptor.dimension() != org.pangrova.protocol.type.VectorLogicalType
                        .requireDimension(binding.getOutputType())) {
            throw denied();
        }
        return EmbeddingTaskContract.selection(name, EmbeddingAuthorityClient.digest(row));
    }

    static void requireOriginal(String sql, TaskRequest task, TaskAdmissionSealRequest seal) {
        var clause = QUERY.matcher(sql);
        if (!clause.matches()) throw denied();
        String column = clause.group(3) == null ? "EXPR$0" : clause.group(3);
        if (!EmbeddingTaskContract.require(task, clause.group(1), clause.group(2).replace("''", "'"), column)
                .equals(seal)) {
            throw denied();
        }
    }

    private static SecurityException denied() {
        return new SecurityException("Embedding invocation requires its original query and current model");
    }
}
