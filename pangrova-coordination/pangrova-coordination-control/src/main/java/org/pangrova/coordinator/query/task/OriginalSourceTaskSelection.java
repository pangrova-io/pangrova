package org.pangrova.coordinator.query.task;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.coordinator.query.task.write.NativeWriteCommitTracker;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan;
import org.pangrova.protocol.catalog.OriginalArrowInputTaskPlan.Partition;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.TaskKind;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Real Coordinator evidence for one original SourceAuthority task selection.
 * The exact unissued write binding, eager INSERT authority receipt and
 * complete issued partition roster are taken from the original write tracker
 * and issued task identity index; no record is synthesized from the request.
 */
public final class OriginalSourceTaskSelection {
    private final byte[] originalWriteBinding;
    private final byte[] authorizationReceiptSha256;
    private final List<Partition> partitions;

    /** Creates the exact admitted original source selection evidence. */
    public OriginalSourceTaskSelection(byte[] originalWriteBinding, byte[] authorizationReceiptSha256,
            List<Partition> partitions) {
        this.originalWriteBinding = Objects.requireNonNull(originalWriteBinding, "originalWriteBinding").clone();
        this.authorizationReceiptSha256 =
                Objects.requireNonNull(authorizationReceiptSha256, "authorizationReceiptSha256").clone();
        this.partitions = List.copyOf(Objects.requireNonNull(partitions, "partitions"));
    }

    public byte[] originalWriteBinding() { return originalWriteBinding.clone(); }

    public byte[] authorizationReceiptSha256() { return authorizationReceiptSha256.clone(); }

    public List<Partition> partitions() { return partitions; }

    /**
     * Resolves the original selection only for an exact bound original-input
     * write task whose write context, target, authority and issued roster all
     * agree. Any missing or differing fact fails closed.
     */
    public static OriginalSourceTaskSelection resolve(SubmitTaskRequest request,
            NativeWriteCommitTracker writeTracker, CoordinatorTaskTracker taskTracker) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(writeTracker, "writeTracker");
        Objects.requireNonNull(taskTracker, "taskTracker");
        TaskRequest task = request.taskRequest();
        var attempt = task.getAttempt();
        String executionId = attempt.getQueryOrJobId();
        if (task.getTaskKind() != TaskKind.TASK_KIND_WRITE
                || !task.getExecutionOptions().hasWrite()
                || !"INSERT".equals(task.getExecutionOptions().getWrite().getWriteMode())) {
            throw new IllegalArgumentException(
                    "Original SourceAuthority task selection requires an original eager INSERT write task");
        }
        var issued = OriginalArrowInputTaskPlan.require(task);
        var write = task.getExecutionOptions().getWrite();
        var bound = write.getOutputBinding().getLance();
        var allocation = bound.getOriginalInputAllocation();
        var target = target(write.getTargetTable());
        String tenant = task.getSecurity().getTenantId();
        String principal = task.getSecurity().getPrincipal();
        if (tenant.isBlank() || principal.isBlank()) {
            throw new IllegalArgumentException("Original source task lacks its authenticated subject");
        }
        var state = writeTracker.peekWriteState(executionId);
        if (state == null) {
            throw new IllegalStateException(
                    "Original source task has no registered original write context: " + executionId);
        }
        var session = state.session();
        if (!state.catalogName().equals(target.catalog())
                || !session.getUser().equals(principal)
                || !tenant.equals(session.getProperties().get("tenant_id"))
                || !"INSERT".equals(state.allocationIntent().sqlWriteMode())
                || !state.allocationIntent().staticPartitions().isEmpty()) {
            throw new IllegalArgumentException(
                    "Original source task subject or target differs from its admitted write context");
        }
        byte[] bindingBytes = state.writeOutputBinding();
        WriteOutputBinding binding;
        try {
            binding = WriteOutputBinding.parseFrom(bindingBytes);
        } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed original source write binding", malformed);
        }
        if (!binding.hasLance()) throw new IllegalArgumentException("Original source task is not a Lance binding");
        long baseVersion = binding.getLance().getExpectedReadVersion();
        org.pangrova.connector.api.metadata.SourceTableState empty = null;
        if (baseVersion == 0) {
            var approved = writeTracker.managedApproval(executionId, state);
            if (!(approved instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobGenesisApproval genesis)
                    || genesis.requireCurrent() != genesis || !genesis.receipt().equals(state.authorizationReceipt())) {
                throw new SecurityException("No original empty-source approval for this exact Native task");
            }
            empty = genesis.source();
        } else if (writeTracker.managedInserts().isPresent()) {
            // A foreground typed Blob task may only use the receipt its own live reservation issued.
            var approval = writeTracker.managedApproval(executionId, state);
            if (approval instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobExtentApproval blob
                    && (!(blob instanceof org.pangrova.coordinator.query.task.write.ManagedInsertAuthority.BlobAppendApproval append)
                    || append.originalParent().version() != baseVersion || !blob.receipt().equals(state.authorizationReceipt()))) {
                throw new SecurityException("Source task receipt differs from its original managed Blob approval");
            }
        }
        LanceWriteBinding original = OriginalSourceTaskEvidence.logicalInput(
                bindingBytes, executionId, tenant, target, baseVersion, empty);
        if (baseVersion > 0 && !"V2".equals(SourceSnapshotCodec.decodeCurrentExtent(original.getBaseSnapshot(), original.getCatalog()).namingScheme())) {
            throw new IllegalArgumentException("Original source task registration requires V2 naming");
        }
        if (!OriginalArrowInputTaskPlan.reopen(original, issued).equals(bound)) {
            throw new IllegalArgumentException(
                    "Original source task differs from its exact original write binding allocation");
        }
        String authority = OriginalSourceTaskEvidence.eagerInsertReceipt(
                state.authorizationReceipt(), target, original);
        byte[] authorizationReceiptSha256 = HexFormat.of().parseHex(authority);
        List<Partition> partitions = partitions(executionId, task, allocation, target, tenant,
                principal, taskTracker);
        return new OriginalSourceTaskSelection(bindingBytes, authorizationReceiptSha256, partitions);
    }

    /** One locally retained original terminal; the server independently closes the same partition and frame. */
    public static final class Released {
        private final OriginalSourceTaskEvidence.Completed terminal;
        private final com.google.protobuf.ByteString report;
        private final String worker;

        private Released(TaskRequest task, org.pangrova.protocol.rest.task.TaskStatusReport original, byte[] fragment) {
            this.terminal = OriginalSourceTaskEvidence.released(task, original, fragment);
            this.report = original.terminalEvidence().bytes();
            this.worker = original.workerId();
        }

        public boolean same(Released other) {
            return terminal.originalRequest().equals(other.terminal.originalRequest())
                    && terminal.reportSequence() == other.terminal.reportSequence()
                    && terminal.fragmentSha256().equals(other.terminal.fragmentSha256())
                    && worker.equals(other.worker) && report.equals(other.report);
        }

        public String worker() { return worker; }
        public TaskRequest request() { return terminal.originalRequest(); }
    }

    public record Elected(String fingerprint, String authorizationSha256, String cohortSha256,
                          String fragmentsSha256, long rows) {}

    public static Released released(TaskRequest task, org.pangrova.protocol.rest.task.TaskStatusReport report,
            byte[] fragment) {
        return new Released(task, report, fragment);
    }

    public static Elected electGenesis(org.pangrova.connector.api.metadata.SourceTableState empty,
            org.pangrova.persistence.query.api.commit.WriteCommitEntry original, QualifiedTableName target,
            List<Partition> roster, List<Released> releases) {
        Objects.requireNonNull(empty, "original empty declaration");
        var elected = OriginalSourceTaskEvidence.elect(original, target, roster,
                releases.stream().map(r -> r.terminal).toList(), empty);
        return new Elected(elected.fingerprint(), elected.authorizationReceiptSha256(),
                elected.electedCohortSha256(), elected.electedFragmentsSha256(), elected.rows());
    }

    /** The original exact positive P2 parent has already been selected; re-elect only the real released winners. */
    public static Elected electAppend(org.pangrova.connector.api.metadata.SourceTableState parent,
            org.pangrova.persistence.query.api.commit.WriteCommitEntry original,QualifiedTableName target,List<Partition> roster,List<Released> releases) {
        if (parent.version()<=0 || parent.version()!=original.baseSnapshotId()) throw new SecurityException("Original APPEND parent changed");
        var elected=OriginalSourceTaskEvidence.elect(original,target,roster,releases.stream().map(r->r.terminal).toList());
        return new Elected(elected.fingerprint(),elected.authorizationReceiptSha256(),elected.electedCohortSha256(),elected.electedFragmentsSha256(),elected.rows());
    }

    private static QualifiedTableName target(String value) {
        String[] parts = value.split("\\.", -1);
        if (parts.length != 3 || parts[0].isBlank() || parts[1].isBlank() || parts[2].isBlank()) {
            throw new IllegalArgumentException("Original source task target must be catalog.schema.table");
        }
        return new QualifiedTableName(parts[0], parts[1], parts[2]);
    }

    private static List<Partition> partitions(String executionId, TaskRequest current,
            org.pangrova.protocol.v2.OriginalArrowInputAllocation allocation, QualifiedTableName target,
            String tenant, String principal, CoordinatorTaskTracker taskTracker) {
        var attempt = current.getAttempt();
        var owner = attempt.getExecutionOwner();
        Map<Partition, String> roster = new TreeMap<>();
        for (SubmitTaskRequest registered : taskTracker.getQueryTaskRequests(executionId)) {
            TaskRequest task = registered.taskRequest();
            if (task.getTaskKind() != TaskKind.TASK_KIND_WRITE) continue;
            var write = task.getExecutionOptions().getWrite();
            var bound = write.getOutputBinding().getLance();
            OriginalArrowInputTaskPlan.require(task);
            if (!bound.getOriginalInputAllocation().equals(allocation)
                    || !write.getTargetTable().equals(target.toString())
                    || !"INSERT".equals(write.getWriteMode())
                    || !task.getSecurity().getTenantId().equals(tenant)
                    || !task.getSecurity().getPrincipal().equals(principal)
                    || !task.getAttempt().getQueryOrJobId().equals(executionId)
                    || !task.getAttempt().getExecutionOwner().equals(owner)
                    || task.getAttempt().getControlEpoch() != attempt.getControlEpoch()) {
                throw new IllegalArgumentException(
                        "Original source query contains a different issued write task");
            }
            Partition key = Partition.from(task.getAttempt());
            String previous = roster.putIfAbsent(key, task.getAttempt().getTaskId());
            if (previous != null && !previous.equals(task.getAttempt().getTaskId())) {
                throw new IllegalArgumentException(
                        "Original source query has conflicting issued attempts for one partition");
            }
        }
        Partition selected = Partition.from(attempt);
        if (!roster.containsKey(selected)) {
            throw new IllegalStateException(
                    "Original source task is absent from its issued partition roster");
        }
        return new ArrayList<>(roster.keySet());
    }
}
