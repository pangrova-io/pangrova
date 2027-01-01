package org.pangrova.coordinator.query.task;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteCommitFingerprint;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.task.TaskPhysicalWriteInventory;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.protocol.catalog.CanonicalTaskAdmissionSeals;
import org.pangrova.protocol.catalog.OriginalArrowInputReceiptCodec;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.Partition;
import org.pangrova.protocol.rest.task.TaskStatusReport;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;
import org.pangrova.protocol.write.NativeWriteMetadataReceipts;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;

import com.google.protobuf.InvalidProtocolBufferException;

import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;

/**
 * Exact original source producer evidence for the typed Meta source owner.
 * Caller must already be the original selected query/task owner. This
 * package-private verifier does not dispatch, write a second journal, sign
 * a subject, grant provider access or treat a public DTO as authority.
 */
final class OriginalSourceTaskEvidence {
    private static final long MAX_ROWS = 4096;
    private static final long MAX_BYTES = 256L * 1024 * 1024;
    private static final int MAX_FRAME_BYTES = 16 * 1024 * 1024;

    private OriginalSourceTaskEvidence() {}

    static String eagerInsertReceipt(WriteAuthorizationReceipt receipt, QualifiedTableName target) {
        return eagerInsertReceipt(receipt, target, null);
    }

    static String eagerInsertReceipt(WriteAuthorizationReceipt receipt, QualifiedTableName target, LanceWriteBinding original) {
        var selected = original == null || !original.getOriginalInputAllocation().hasRetainedMedia() ? null
                : original.getOriginalInputAllocation().getRetainedMedia();
        if (selected != null) org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(selected, original);
        var file = original == null || !original.getOriginalInputAllocation().hasRetainedFile() ? null
                : original.getOriginalInputAllocation().getRetainedFile();
        if (file != null) {
            org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.requireRetainedFile(
                    original, file.getExecutionId(), original.getBaseSnapshot().getTenantId());
        }
        var exact = DeferredAuthorizationScopeCodec.decodeWriteReceipt(receipt.authorizationScope());
        var scope = DeferredAuthorizationScopeCodec.decode(exact.authorizationScope());
        var definition = scope.definitionSnapshot().orElseThrow();
        if (!exact.equals(receipt) || !definition.declaration().table().equals(target)
                || definition.declaration().hasGeneratedColumns() || !definition.models().isEmpty()
                || definition.synchronousWrite().isPresent() || scope.originalRealtimeCreate().isPresent()
                || scope.permissions().size() != (selected == null && file == null ? 1 : 2)) {
            throw new IllegalArgumentException("Typed source requires its exact eager original INSERT authority");
        }
        var inserts = scope.permissions().stream().filter(p -> p.privilege() == Privilege.INSERT).toList();
        if (inserts.size() != 1) throw new IllegalArgumentException("Missing single original INSERT");
        if (selected != null || file != null) {
            var reads = scope.permissions().stream().filter(p -> p.privilege() == Privilege.SELECT).toList();
            if (reads.size() != 1) throw new IllegalArgumentException("Missing original media SELECT");
            var source = file == null ? target : new QualifiedTableName(file.getSourceSnapshot().getCatalog().getCatalogName(),
                    file.getSourceSchema(), file.getSourceTable());
            if (file != null && source.equals(target)) throw new SecurityException("FILE source aliases its target");
            org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.requireOriginalMediaRead(
                    source, file == null ? selected.getDestinationColumn() : file.getSourceColumn(), reads.get(0));
        }
        var permission = inserts.get(0);
        if (!permission.table().equals(target) || permission.privilege() != Privilege.INSERT
                || permission.readMode() != AuthorizedReadMode.NONE || !permission.columns().isEmpty()
                || !permission.observedPolicy().equals(DeferredAuthorizationScope.PolicySnapshot.empty())) {
            throw new IllegalArgumentException("Typed source cannot borrow a different or retained-read authority");
        }
        return DeferredAuthorizationScopeCodec.sha256(scope);
    }

    static LanceWriteBinding logicalInput(byte[] bytes, String queryId, String tenant,
            QualifiedTableName target, long expectedVersion) {
        return logicalInput(bytes, queryId, tenant, target, expectedVersion, null);
    }

    static LanceWriteBinding logicalInput(byte[] bytes, String queryId, String tenant,
            QualifiedTableName target, long expectedVersion, org.pangrova.connector.api.metadata.SourceTableState empty) {
        if (bytes.length == 0 || bytes.length > MAX_FRAME_BYTES || expectedVersion < 0 || (expectedVersion == 0) != (empty != null) || queryId.isBlank()) {
            throw new IllegalArgumentException("Original source write binding exceeds its exact append scope");
        }
        try {
            var write = WriteOutputBinding.parseFrom(bytes);
            var source = write.getLance();
            var allocation = source.getOriginalInputAllocation();
            if (!Arrays.equals(bytes, write.toByteArray()) || !write.hasLance()
                    || !write.getUnknownFields().asMap().isEmpty() || !source.getUnknownFields().asMap().isEmpty()
                    || source.hasOriginalInputTask() || source.hasOrdinaryFile()
                    || source.getOrdinaryFileVectorsCount() != 0
                    || empty == null && (source.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND
                        || !source.getBaseSnapshot().getTenantId().equals(tenant) || source.getBaseSnapshot().getClosureProfileValue() != 2)
                    || empty != null && (empty.version() != 0 || empty.revision() != 1 || empty.rows() != 0
                        || !empty.key().tenant().equals(tenant) || !empty.key().table().schema().equals(target.schema())
                        || !empty.key().table().table().equals(target.table()) || !empty.datasetUri().equals(source.getDatasetUri())
                        || !java.util.Arrays.equals(empty.schemaSha256(),source.getSchemaFenceSha256().getDigest().toByteArray())
                        || source.getOperation() != LanceWriteOperation.LANCE_WRITE_OPERATION_CREATE || source.hasBaseSnapshot())
                    || source.getExpectedReadVersion() != expectedVersion
                    || source.getWriteId().isBlank()
                    || !source.getCatalog().getCatalogName().equals(target.catalog())
                    || empty != null && (allocation.hasRetainedMedia() || allocation.hasRetainedFile())) {
                throw new IllegalArgumentException("Typed source requires its original eager P2 append allocation");
            }
            if (allocation.hasRetainedFile()) {
                org.pangrova.protocol.catalog.OriginalArrowInputAllocationCodec.requireRetainedFile(source, queryId, tenant);
            }
            if (allocation.hasRetainedMedia()) {
                var retained = allocation.getRetainedMedia();
                if (!retained.getExecutionId().equals(queryId)
                        || !org.pangrova.connector.api.index.SnapshotPinOwner.forOriginalRetainedMedia(queryId)
                                .id().equals(retained.getSourceHoldId())) {
                    throw new IllegalArgumentException("Retained allocation belongs to another source reader");
                }
                org.pangrova.protocol.catalog.NativeLanceBlobCodec.requireOriginalInput(retained, source);
            }
            OriginalArrowInputTaskPlan.requireUnissuedAllocation(source);
            return source;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original source write binding", malformed);
        }
    }

    static Issued issued(TaskRequest task, TaskStateEvent selected, LanceWriteBinding original) {
        var seal = CanonicalTaskAdmissionSeals.create(task);
        var attempt = task.getAttempt();
        var owner = attempt.getExecutionOwner();
        var issued = OriginalArrowInputTaskPlan.require(task);
        var projected = TaskPhysicalWriteInventory.projectNative(task);
        var reopened = OriginalArrowInputTaskPlan.reopen(original, issued);
        var actual = selected.issuance();
        if (!reopened.equals(task.getExecutionOptions().getWrite().getOutputBinding().getLance())
                || actual == null || !selected.state().equals("SCHEDULED") || selected.reportSequence() != 0
                || selected.workerId() == null || !selected.queryId().equals(attempt.getQueryOrJobId())
                || !selected.taskId().equals(attempt.getTaskId()) || selected.stageId() != attempt.getStageId()
                || !attempt.hasWorkerExecutionIdentity()
                || !owner.getOwnerId().equals(selected.context().coordinatorId())
                || !owner.getOwnerIncarnation().equals(actual.ownerIncarnation())
                || owner.getFencingToken() != actual.fencingToken()
                || !Arrays.equals(seal.toByteArray(), actual.admissionSeal())
                || !projected.equals(actual.physicalWrite())) {
            throw new IllegalArgumentException("Original source task differs from its selected physical issuance");
        }
        return new Issued(task, selected);
    }

    static Completed completed(Issued issuance, TaskStateEvent selectedTerminal, TaskStatusReport report,
            byte[] fragmentBytes) {
        var task = issuance.task;
        var attempt = task.getAttempt();
        var owner = attempt.getExecutionOwner();
        var reportAuthority = selectedTerminal.reportAuthority();
        if (!selectedTerminal.state().equals("FINISHED") || selectedTerminal.reportSequence() <= 0
                || reportAuthority == null || !selectedTerminal.queryId().equals(attempt.getQueryOrJobId())
                || !selectedTerminal.taskId().equals(attempt.getTaskId())
                || selectedTerminal.stageId() != attempt.getStageId()
                || !issuance.selected.workerId().equals(selectedTerminal.workerId())
                || !owner.getOwnerId().equals(selectedTerminal.context().coordinatorId())
                || !owner.getOwnerIncarnation().equals(reportAuthority.ownerIncarnation())
                || owner.getFencingToken() != reportAuthority.fencingToken()
                || !attempt.equals(report.reportedAttempt()) || !report.state().equals("FINISHED")
                || !report.taskType().equals("WRITE") || !report.workerId().equals(selectedTerminal.workerId())
                || report.reportSequence() != selectedTerminal.reportSequence()
                || report.canonicalStatus() == null || !Arrays.equals(report.canonicalTaskReport(),
                        report.canonicalStatus().toByteArray())) {
            throw new IllegalArgumentException("Original source receipt has no exact selected terminal attempt");
        }
        NativeWriteMetadataReceipts.require(task, report.canonicalStatus(), fragmentBytes);
        var fragment = OriginalArrowInputReceiptCodec.require(task, fragmentBytes);
        return new Completed(task, selectedTerminal.reportSequence(), fragment, fragmentBytes);
    }

    static Election elect(WriteCommitEntry entry, QualifiedTableName target,
            List<Partition> selectedPlan, List<Completed> selectedCompleted) {
        return elect(entry, target, selectedPlan, selectedCompleted, null);
    }

    static Election elect(WriteCommitEntry entry, QualifiedTableName target,
            List<Partition> selectedPlan, List<Completed> selectedCompleted,
            org.pangrova.connector.api.metadata.SourceTableState empty) {
        if (entry.state() != WriteCommitState.PENDING || entry.publication() != null
                || !entry.writeMode().equals("INSERT") || entry.copyFile() != null || entry.cdcSource() != null
                || entry.ownerId() == null || entry.executionFencingToken() <= 0
                || !entry.catalogName().equals(target.catalog())
                || !entry.tableName().equals(target.schema() + "." + target.table())
                || selectedPlan.isEmpty() || selectedPlan.size() > Partition.MAX_COUNT
                || selectedCompleted.size() != selectedPlan.size()) {
            throw new IllegalArgumentException("Typed source requires the complete original eager PENDING write");
        }
        var original = logicalInput(entry.writeOutputBinding(), entry.queryId(), entry.tenantId(),
                target, entry.baseSnapshotId(), empty);
        String authority = eagerInsertReceipt(entry.authorizationReceipt(), target, original);
        String allocation = Sha256Digests.sha256Hex(original.getOriginalInputAllocation().toByteArray());
        var ordered = selectedCompleted.stream().sorted(Comparator.comparing(Completed::partition)).toList();
        var expected = selectedPlan.stream().sorted().toList();
        Partition.requireRoster(expected);
        var raw = entry.fragments().stream().map(Sha256Digests::sha256Hex).sorted().toList();
        var selected = ordered.stream().map(Completed::fragmentSha256).sorted().toList();
        if (!expected.equals(ordered.stream().map(Completed::partition).toList())
                || !raw.equals(selected)) {
            throw new IllegalArgumentException(
                    "Original commit journal differs from its exact elected partition roster");
        }
        var objects = new HashSet<String>();
        var locations = new HashSet<String>();
        var tasks = new HashSet<String>();
        long rows = 0;
        long bytes = 0;
        for (var winner : ordered) {
            var attempt = winner.fragment.getTaskAttempt();
            var owner = attempt.getExecutionOwner();
            var actualRequest = winner.originalRequest();
            var actualWrite = actualRequest.getExecutionOptions().getWrite();
            if (!actualRequest.getSecurity().getTenantId().equals(entry.tenantId())
                    || !actualRequest.getSecurity().getPrincipal().equals(entry.principal())
                    || !actualWrite.getTargetTable().equals(target.toString())
                    || !actualWrite.getWriteMode().equals(entry.writeMode())) {
                throw new IllegalArgumentException(
                        "Elected original Worker differs from the authenticated write target");
            }
            if (!tasks.add(attempt.getTaskId()) || !attempt.getQueryOrJobId().equals(entry.queryId())
                    || !owner.getOwnerId().equals(entry.ownerId())
                    || !owner.getOwnerIncarnation().equals(entry.ownerIncarnation())
                    || owner.getFencingToken() != entry.executionFencingToken()
                    || !winner.fragment.equals(OriginalArrowInputReceiptCodec.reopen(original, winner.originalBytes))) {
                throw new IllegalArgumentException("Original elected attempt differs from the current write owner");
            }
            for (var object : winner.fragment.getObjectsList()) {
                if (!objects.add(object.getObjectId()) || !locations.add(object.getOpaqueUri())) {
                    throw new IllegalArgumentException("Original elected object roster is not unique");
                }
            }
            rows = Math.addExact(rows, winner.fragment.getRowsWritten());
            bytes = Math.addExact(bytes, winner.fragment.getInputBytes());
        }
        if (rows <= 0 || rows > Math.min(MAX_ROWS, original.getOriginalInputAllocation().getMaximumRows())
                || bytes <= 0
                || bytes > Math.min(MAX_BYTES, original.getOriginalInputAllocation().getMaximumTotalBytes())
                || objects.size() > original.getOriginalInputAllocation().getMaximumObjects()) {
            throw new IllegalArgumentException("Original elected cohort exceeds its admitted allocation");
        }
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(entry.queryId(),
                entry.tenantId(), entry.catalogName(), entry.tableName(), "INSERT", entry.baseSnapshotId(),
                entry.writeOutputBinding(), entry.principal(), entry.authorizationReceipt(), null), entry.fragments());
        if (!fingerprint.equals(entry.commitFingerprint()) || !fingerprint.equals(entry.idempotencyKey())) {
            throw new IllegalArgumentException("Original v4 commit fingerprint differs from the elected write");
        }
        return new Election(fingerprint, authority, cohortDigest(allocation, ordered), fragmentsDigest(selected), rows);
    }

    private static String cohortDigest(String allocation, List<Completed> ordered) {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.write("PANGROVA-META-ORIGINAL-ELECTED-COHORT-V17\0".getBytes(StandardCharsets.UTF_8));
            out.write(HexFormat.of().parseHex(allocation));
            out.writeInt(ordered.size());
            for (var winner : ordered) {
                var fragment = winner.fragment;
                var attempt = fragment.getTaskAttempt();
                out.writeInt(attempt.getStageId());
                out.writeInt(attempt.getPartitionId());
                out.write(Sha256Digests.sha256().digest(attempt.toByteArray()));
                out.write(Sha256Digests.sha256().digest(fragment.getIssuedTask().toByteArray()));
                out.write(HexFormat.of().parseHex(winner.fragmentSha256()));
                out.writeLong(fragment.getRowsWritten());
                out.writeLong(fragment.getInputBytes());
                out.writeInt(fragment.getObjectsCount());
            }
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot hash immutable original elected cohort", impossible);
        }
    }

    private static String fragmentsDigest(List<String> selected) {
        try (var bytes = new ByteArrayOutputStream(); var out = new DataOutputStream(bytes)) {
            out.write("PANGROVA-META-ORIGINAL-ELECTED-FRAGMENTS-V17\0".getBytes(StandardCharsets.UTF_8));
            out.writeInt(selected.size());
            for (var hash : selected) out.write(HexFormat.of().parseHex(hash));
            return Sha256Digests.sha256Hex(bytes.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException("Cannot hash immutable original fragment roster", impossible);
        }
    }

    static final class Issued {
        private final TaskRequest task;
        private final TaskStateEvent selected;

        private Issued(TaskRequest task, TaskStateEvent selected) {
            this.task = task;
            this.selected = selected;
        }
    }

    static Completed released(TaskRequest task, TaskStatusReport report, byte[] fragmentBytes) {
        var attempt = task.getAttempt();
        if (!attempt.hasWorkerExecutionIdentity() || !attempt.equals(report.reportedAttempt())
                || !attempt.getTaskId().equals(report.taskId()) || !attempt.getQueryOrJobId().equals(report.queryId())
                || attempt.getStageId() != report.stageId() || attempt.getPartitionId() != report.partitionId()
                || report.workerId() == null || report.workerId().isBlank() || report.reportSequence() <= 0
                || !"FINISHED".equals(report.state()) || !"WRITE".equals(report.taskType())
                || report.canonicalStatus() == null || report.terminalEvidence() == null
                || !Arrays.equals(report.canonicalTaskReport(), report.canonicalStatus().toByteArray())) {
            throw new SecurityException("Missing exact original Worker release and sequence");
        }
        NativeWriteMetadataReceipts.require(task, report.canonicalStatus(), fragmentBytes);
        return new Completed(task, report.reportSequence(), OriginalArrowInputReceiptCodec.require(task, fragmentBytes),
                fragmentBytes);
    }

    static final class Completed {
        private final TaskRequest task;
        private final long reportSequence;
        private final LanceOriginalArrowInputFragment fragment;
        private final byte[] originalBytes;

        private Completed(TaskRequest task, long reportSequence, LanceOriginalArrowInputFragment fragment,
                byte[] originalBytes) {
            this.task = task;
            this.reportSequence = reportSequence;
            this.fragment = fragment;
            this.originalBytes = originalBytes.clone();
        }
        Partition partition() {
            var attempt = fragment.getTaskAttempt();
            return Partition.from(attempt);
        }
        String fragmentSha256() { return Sha256Digests.sha256Hex(originalBytes); }
        long reportSequence() { return reportSequence; }
        TaskRequest originalRequest() { return task; }
    }

    record Election(String fingerprint, String authorizationReceiptSha256, String electedCohortSha256,
            String electedFragmentsSha256, long rows) {}
}
