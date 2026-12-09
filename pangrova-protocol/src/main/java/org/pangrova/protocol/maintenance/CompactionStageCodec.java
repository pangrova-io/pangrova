package org.pangrova.protocol.maintenance;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.CompactionStageAdmission;
import org.pangrova.protocol.v2.CompactionStageBudget;
import org.pangrova.protocol.v2.CompactionStageGroup;
import org.pangrova.protocol.v2.CompactionStageReceipt;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.TaskReport;
import org.pangrova.protocol.v2.TaskReportOrigin;
import org.pangrova.protocol.v2.TaskState;
import org.pangrova.protocol.v2.CompletionState;
import org.pangrova.protocol.v2.ExecutionDrainState;
import org.pangrova.protocol.v2.CoverageReport;

import java.util.Objects;
import java.util.OptionalInt;
import java.util.UUID;

/** Canonical, format-neutral transport for one already admitted compaction group. */
@Experimental
public final class CompactionStageCodec {

    /** Shared inclusive bound for immutable compaction admission and live preflight. */
    public static final int MAX_CANONICAL_REQUEST_BYTES =
            org.pangrova.common.maintenance.constants.CompactionControlLimits.MAX_CANONICAL_STAGE_BYTES;

    private CompactionStageCodec() {}

    /** Exact metadata-only input; catalog authority is resolved by the actual Worker. */
    public record Work(CatalogExecutionBinding catalog, String schemaName, String tableName,
            long pageOrdinal, CompactionStage.Attempt attempt) {
        public Work {
            Objects.requireNonNull(catalog, "catalog");
            validateCatalog(catalog);
            requireName(schemaName);
            requireName(tableName);
            Objects.requireNonNull(attempt, "attempt");
            long groupOrdinal = attempt.group().ordinal();
            if (pageOrdinal < 0 || groupOrdinal < pageOrdinal
                    || groupOrdinal - pageOrdinal >= attempt.plan().budget().maxGroupsPerPage()) {
                throw new IllegalArgumentException("Invalid compaction page/group ordinal");
            }
        }
    }

    /** Encodes an exact domain attempt without serializing connector SDK objects or secrets. */
    public static CompactionStageAdmission encode(Work work) {
        var attempt = work.attempt();
        var plan = attempt.plan();
        var run = plan.run();
        var table = plan.table();
        var group = attempt.group();
        var budget = plan.budget();
        var scope = group.scope();
        var groupWire = CompactionStageGroup.newBuilder().setOrdinal(group.ordinal())
                .setLayoutFingerprint(scope.layoutFingerprint()).setPartitionFingerprint(scope.partitionFingerprint())
                .setInputInventorySha256(group.inputInventorySha256()).setInputReference(group.inputReference())
                .setInputFiles(group.inputFiles()).setInputBytes(group.inputBytes())
                .setWorkingSetBytes(group.workingSetBytes());
        scope.bucket().ifPresent(groupWire::setBucket);
        return CompactionStageAdmission.newBuilder().setCatalog(work.catalog())
                .setSchemaName(work.schemaName()).setTableName(work.tableName())
                .setTableId(run.tableId().toString()).setRunId(run.runId().toString())
                .setMaintenanceHolder(run.holder()).setMaintenanceEpoch(run.epoch())
                .setFormat(table.format()).setFormatTableUuid(table.formatTableUuid())
                .setTableLocation(table.location()).setSchemaFingerprint(table.schemaFingerprint())
                .setSourceVersion(plan.source().token()).setPlanFingerprint(plan.fingerprint())
                .setAdmissionSha256(plan.identity().admissionSha256()).setPageOrdinal(work.pageOrdinal())
                .setBudget(CompactionStageBudget.newBuilder().setMaxGroupsPerPage(budget.maxGroupsPerPage())
                        .setMaxReferenceBytesPerPage(budget.maxReferenceBytesPerPage())
                        .setMaxInputFilesPerGroup(budget.maxInputFilesPerGroup())
                        .setMaxInputBytesPerGroup(budget.maxInputBytesPerGroup())
                        .setMaxWorkingSetBytesPerGroup(budget.maxWorkingSetBytesPerGroup())
                        .setMaxOutputFilesPerGroup(budget.maxOutputFilesPerGroup())
                        .setMaxOutputBytesPerGroup(budget.maxOutputBytesPerGroup()))
                .setGroup(groupWire).setGroupAttemptId(attempt.attemptId().toString()).build();
    }

    /** Reconstructs the domain models and independently checks their admission identity. */
    public static Work decode(CompactionStageAdmission admission) {
        if (!admission.hasCatalog() || !admission.hasBudget() || !admission.hasGroup()
                || !admission.getUnknownFields().asMap().isEmpty()
                || !admission.getBudget().getUnknownFields().asMap().isEmpty()
                || !admission.getGroup().getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Incomplete compaction stage admission");
        }
        var run = new ConnectorMaintenanceRun(uuid(admission.getTableId()), uuid(admission.getRunId()),
                admission.getMaintenanceHolder(), admission.getMaintenanceEpoch(), admission.getSourceVersion());
        var table = new TableIdentity(admission.getFormat(), admission.getFormatTableUuid(),
                admission.getTableLocation(), admission.getSchemaFingerprint());
        var b = admission.getBudget();
        var plan = new CompactionPlan(run, table, new TableVersionToken(admission.getFormat(),
                admission.getSourceVersion()), admission.getPlanFingerprint(),
                new CompactionPlan.Budget(b.getMaxGroupsPerPage(), b.getMaxReferenceBytesPerPage(),
                        b.getMaxInputFilesPerGroup(), b.getMaxInputBytesPerGroup(), b.getMaxWorkingSetBytesPerGroup(),
                        b.getMaxOutputFilesPerGroup(), b.getMaxOutputBytesPerGroup()));
        if (!plan.identity().admissionSha256().equals(admission.getAdmissionSha256())) {
            throw new IllegalArgumentException("Compaction stage differs from its canonical admitted plan");
        }
        var g = admission.getGroup();
        var scope = new CompactionPlan.Scope(g.getLayoutFingerprint(), g.getPartitionFingerprint(),
                g.hasBucket() ? OptionalInt.of(g.getBucket()) : OptionalInt.empty());
        var group = new CompactionPlan.Group(g.getOrdinal(), scope, g.getInputInventorySha256(),
                g.getInputReference(), g.getInputFiles(), g.getInputBytes(), g.getWorkingSetBytes());
        return new Work(admission.getCatalog(), admission.getSchemaName(), admission.getTableName(),
                admission.getPageOrdinal(),
                new CompactionStage.Attempt(plan, group, uuid(admission.getGroupAttemptId())));
    }

    /** Ensures a stage-only task is distinct from relational, CDC, or publication work. */
    public static Work decodeTask(TaskRequest request) {
        if (request.getTaskKind() != TaskKind.TASK_KIND_COMPACT_STAGE || !request.hasCompactionStage()
                || !request.getUnknownFields().asMap().isEmpty()
                || !request.hasAttempt() || !request.getAttempt().hasWorkerExecutionIdentity()
                || !request.getSubstraitPlan().isEmpty()
                || request.hasSubstraitPlanChecksum() || request.getSplitsCount() != 0
                || request.getOperatorBindingsCount() != 0 || request.getExchangeInputsCount() != 0
                || request.getInitialRuntimeFiltersCount() != 0 || request.hasExecutionOptions()
                || request.getSchemaDescriptorsCount() != 0 || request.getResultColumnTypesCount() != 0
                || request.hasFunctionRequirements() || request.getBuildKeyOrdinalsCount() != 0
                || request.hasCdcIngest() || request.hasCopySourceStagingCommandSha256()) {
            throw new IllegalArgumentException("Compaction stage requires its exclusive maintenance task payload");
        }
        var work = decode(request.getCompactionStage());
        if (!request.getAttempt().getQueryOrJobId().equals(work.attempt().plan().run().runId().toString())) {
            throw new IllegalArgumentException("Compaction stage execution differs from its maintenance run");
        }
        var grant = request.getResourceGrant();
        var group = work.attempt().group();
        if (grant.getJvmHeapBytes() < group.workingSetBytes()
                || grant.getObjectStoreReadBytes() < group.inputBytes()
                || grant.getObjectStoreWriteBytes() < work.attempt().plan().budget().maxOutputBytesPerGroup()) {
            throw new IllegalArgumentException("Compaction resource grant does not cover its admitted work");
        }
        return work;
    }

    /** Encodes immutable staged inventory, not actual Worker drain or publication evidence. */
    public static CompactionStageReceipt encodeReceipt(CompactionStage.Receipt receipt) {
        var identity = receipt.identity();
        return CompactionStageReceipt.newBuilder().setTableId(identity.plan().tableId().toString())
                .setRunId(identity.plan().runId().toString()).setAdmissionSha256(identity.plan().admissionSha256())
                .setGroupOrdinal(identity.ordinal()).setGroupAttemptId(identity.attemptId().toString())
                .setInputInventorySha256(identity.inputInventorySha256())
                .setOutputInventorySha256(receipt.outputInventorySha256())
                .setReceiptReference(receipt.receiptReference())
                .setOutputFiles(receipt.outputFiles()).setOutputBytes(receipt.outputBytes()).build();
    }

    /** Decodes a receipt only against the original exact work; scope is never inferred from its output. */
    public static CompactionStage.Receipt decodeReceipt(Work work, CompactionStageReceipt wire) {
        var identity = work.attempt().identity();
        if (!wire.getUnknownFields().asMap().isEmpty()
                || !identity.plan().tableId().toString().equals(wire.getTableId())
                || !identity.plan().runId().toString().equals(wire.getRunId())
                || !identity.plan().admissionSha256().equals(wire.getAdmissionSha256())
                || identity.ordinal() != wire.getGroupOrdinal()
                || !identity.attemptId().toString().equals(wire.getGroupAttemptId())
                || !identity.inputInventorySha256().equals(wire.getInputInventorySha256())) {
            throw new IllegalArgumentException("Compaction receipt differs from the original group attempt");
        }
        var receipt = new CompactionStage.Receipt(identity, wire.getOutputInventorySha256(),
                wire.getReceiptReference(), wire.getOutputFiles(), wire.getOutputBytes());
        var budget = work.attempt().plan().budget();
        if (receipt.outputFiles() > budget.maxOutputFilesPerGroup()
                || receipt.outputBytes() > budget.maxOutputBytesPerGroup()) {
            throw new IllegalArgumentException("Compaction receipt exceeds its admitted output budget");
        }
        return receipt;
    }

    /** Builds stage-success evidence only; the independent task-drain path remains responsible for physical exit. */
    public static TaskReport stageReport(TaskRequest request, CompactionStage.Receipt receipt) {
        var report = TaskReport.newBuilder().setAttempt(request.getAttempt())
                .setState(TaskState.TASK_STATE_FINISHED)
                .setReportOrigin(TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED)
                .setCoverage(CoverageReport.newBuilder()
                        .setCompletionState(CompletionState.COMPLETION_STATE_COMPLETE)
                        .setExpectedWorkUnits(1).setCompletedWorkUnits(1).setCoverageRatio(1.0))
                .setCompactionStageReceipt(encodeReceipt(receipt)).build();
        requireStageReport(request, report);
        return report;
    }

    /** A stage success is only meaningful against its exact issued request and admitted budget. */
    public static CompactionStage.Receipt requireStageReport(TaskRequest request, TaskReport report) {
        if (request == null || report == null) {
            throw new IllegalArgumentException("Compaction stage requires its original request and report");
        }
        var work = decodeTask(request);
        if (!report.hasAttempt() || !report.getAttempt().equals(request.getAttempt())
                || !report.getUnknownFields().asMap().isEmpty() || !report.hasCompactionStageReceipt()
                || report.getState() != TaskState.TASK_STATE_FINISHED
                || report.getReportOrigin() != TaskReportOrigin.TASK_REPORT_ORIGIN_WORKER_EXECUTED
                || report.getExecutionDrainState() != ExecutionDrainState.EXECUTION_DRAIN_STATE_UNSPECIFIED
                || report.hasError() || report.hasUsage() || report.hasArtifactWork() || report.hasApproximation()
                || report.hasNativeTaskStats() || report.hasNativeObjectReads() || report.hasNativeResultDelivery()
                || report.hasCdcEventTime() || report.hasOutputManifestChecksum()
                || !report.getWinningAttemptId().isEmpty() || !report.getCoverage().equals(
                        CoverageReport.newBuilder().setCompletionState(CompletionState.COMPLETION_STATE_COMPLETE)
                            .setExpectedWorkUnits(1).setCompletedWorkUnits(1).setCoverageRatio(1.0).build())) {
            throw new IllegalArgumentException("Compaction output is not an exact stage-only report");
        }
        return decodeReceipt(work, report.getCompactionStageReceipt());
    }

    private static UUID uuid(String value) {
        UUID result = UUID.fromString(value);
        if (!result.toString().equals(value)) {
            throw new IllegalArgumentException("Compaction identity is not a canonical UUID");
        }
        return result;
    }

    private static void validateCatalog(CatalogExecutionBinding catalog) {
        requireName(catalog.getCatalogName());
        requireName(catalog.getConnectorProvider());
        requireName(catalog.getCatalogIncarnationId());
        var checksum = catalog.getConfigurationFingerprint();
        if (catalog.getCatalogRevision() <= 0 || !catalog.hasConfigurationFingerprint()
                || checksum.getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || checksum.getDigest().size() != 32 || !checksum.getUnknownFields().asMap().isEmpty()
                || !catalog.getUnknownFields().asMap().isEmpty()) {
            throw new IllegalArgumentException("Compaction needs an exact catalog deployment identity");
        }
    }

    private static void requireName(String value) {
        if (value == null || value.isBlank() || value.length() > 1024) {
            throw new IllegalArgumentException("Invalid compaction catalog/table identifier");
        }
    }
}
