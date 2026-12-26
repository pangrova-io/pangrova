package org.pangrova.protocol.task.admission;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.execution.identity.WorkerExecutionIdentity;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.protocol.v2.ArtifactBinding;
import org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;

/** Bind a private witness read to the original enrolled Worker, principal and exact grant. */
@Internal
public final class GeneratedInputWitnessAdmission {
    private GeneratedInputWitnessAdmission() {}

    /** Verify the actual original task supplied by its separately enrolled Worker role. */
    public static GeneratedInputWitnessReadDetail requireOriginal(TaskRequest task,
            String tenant, String principal, WorkerExecutionIdentity worker, ArtifactBinding original) {
        CanonicalTaskRequests.validateForAdmission(task);
        var detail = GeneratedInputWitnessReadContract.directLeaf(task.getSubstraitPlan())
                .orElseThrow(() -> new IllegalArgumentException("Missing original generated input proof leaf"));
        if (!sameOwner(task, tenant, principal, worker) || !directReadOnly(task)
                || !noOtherInputs(task) || !exactGrant(task, detail) || !detail.getArtifact().equals(original)) {
            throw new IllegalArgumentException(
                    "Generated input proof task differs from its original owner, direct read or budget");
        }
        return detail;
    }

    private static boolean sameOwner(TaskRequest task, String tenant, String principal,
            WorkerExecutionIdentity worker) {
        var attempt = task.getAttempt();
        return tenant != null && !tenant.isBlank() && tenant.equals(task.getSecurity().getTenantId())
                && principal != null && !principal.isBlank() && principal.equals(task.getSecurity().getPrincipal())
                && worker.toProto().equals(attempt.getWorkerExecutionIdentity())
                && attempt.getFencingToken() > 0 && attempt.getStageId() == 0 && attempt.getPartitionId() == 0;
    }

    private static boolean directReadOnly(TaskRequest task) {
        var options = task.getExecutionOptions();
        return task.getTaskKind() == TaskKind.TASK_KIND_READ && options.getDirectResultOutput()
                && task.getUnknownFields().asMap().isEmpty() && options.getUnknownFields().asMap().isEmpty()
                && !options.hasWrite() && !options.hasShuffle() && options.getSessionPropertiesMap().isEmpty()
                && !task.hasCdcIngest() && !task.hasFunctionRequirements() && !task.hasCopySourceStagingCommandSha256()
                && !task.hasCompactionStage() && !task.hasLanceOssTensorSnapshot();
    }

    private static boolean noOtherInputs(TaskRequest task) {
        return task.getBuildKeyOrdinalsCount() == 0 && task.getSchemaDescriptorsCount() == 0
                && task.getSplitsCount() == 0 && task.getOperatorBindingsCount() == 0
                && task.getExchangeInputsCount() == 0 && task.getInitialRuntimeFiltersCount() == 0
                && task.getResultColumnTypesCount() == 0;
    }

    private static boolean exactGrant(TaskRequest task, GeneratedInputWitnessReadDetail detail) {
        var grant = task.getResourceGrant();
        return grant.getObjectStoreReadBytes() == detail.getObjectReadBytes()
                && grant.getFillKeys() == detail.getRowCount() && grant.getObjectStoreWriteBytes() == 0
                && grant.getProviderConcurrency() == 0 && grant.getProviderAttempts() == 0
                && grant.getProviderItems() == 0 && grant.getProviderRequestBytes() == 0
                && grant.getProviderResponseBytes() == 0 && grant.getMediaBytes() == 0
                && grant.getShuffleSendBytes() == 0 && grant.getShuffleReceiveBytes() == 0;
    }
}
