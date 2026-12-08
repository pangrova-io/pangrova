package org.pangrova.coordinator.query.execution.dispatch;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.metadata.NativeOriginalInputLimits;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.query.api.session.QuerySession;

import java.util.Objects;

/** An internal server-authored first write with one exact target and bounded original producer grant. */
@Internal
public record OriginalInputInsertAdmission(String executionId, String tenantId,
        QualifiedTableName target, NativeOriginalInputLimits limits) {
    public OriginalInputInsertAdmission {
        if (executionId == null || executionId.isBlank() || tenantId == null || tenantId.isBlank()) {
            throw new IllegalArgumentException("Original input admission requires its exact query and tenant");
        }
        Objects.requireNonNull(target);
        Objects.requireNonNull(limits);
    }

    /** Reconfirm the protected plan's ordinary target after query/tenant admission. */
    public void require(QuerySession session, QualifiedTableName actual, String writeMode,
            java.util.List<String> partitions) {
        if (!executionId.equals(session.queryId()) || !tenantId.equals(session.tenantId())
                || !target.equals(actual) || !"INSERT".equals(writeMode) || !partitions.isEmpty()
                || session.internalMaterializationExecution() || session.stageImportWrite().isPresent()) {
            throw new IllegalArgumentException("Original input requires its admitted plain INSERT");
        }
    }
}
