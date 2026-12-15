package org.pangrova.connector.iceberg.write;

import org.apache.iceberg.ContentFileParser;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.util.SnapshotUtil;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.iceberg.handle.IcebergTableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.MaintenanceStageObjectAuthority;
import org.pangrova.protocol.maintenance.CompactionStageCodec;
import org.pangrova.protocol.maintenance.CompactionWorkerResources.NativeSortResources;
import org.pangrova.protocol.catalog.CanonicalTaskRequests;
import org.pangrova.protocol.v2.TaskRequest;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Bridges the distributed compaction SPI to the existing Iceberg bounded planner and per-group
 * data stage. The owner supplies a leased table view per operation; this bridge never opens its
 * own catalog or FileIO authority. Planning is metadata-only; staging reads the admitted input
 * files and writes the compacted outputs without committing or deleting source data.
 *
 * <p>The input reference is the bounded encoded metadata from
 * {@link IcebergCompactionGroupCodec}; the receipt reference is newline-delimited
 * {@link ContentFileParser} JSON of the produced data files, owned by the Worker commit.</p>
 */
@Internal
public final class IcebergCompactionMaintenance implements CompactionMaintenance {
    private static final String FORMAT = "ICEBERG";
    private static final String TOKEN_SEP = "|";

    private final Supplier<Table> tableSupplier;
    private final IcebergCompactionDataStage.Limits limits;
    private final IcebergCompactionGroupPlanner.Window window;
    private final Runnable discardUnsubmitted;
    private final IcebergCompactionOrder order;
    private final boolean planDeletes;

    /** Creates maintenance operations using the supplied table view and stage limits. */
    public IcebergCompactionMaintenance(Supplier<Table> table, IcebergCompactionDataStage.Limits limits,
            IcebergCompactionGroupPlanner.Window window, Runnable discardUnsubmitted) {
        this(table, limits, window, discardUnsubmitted, IcebergCompactionOrder.UNSORTED);
    }

    /** The ordinary connector and its retained planner use the same official table policy. */
    public static IcebergCompactionMaintenance configuredOrdinary(Table selected, Supplier<Table> table,
            Runnable discardUnsubmitted) {
        return new IcebergCompactionMaintenance(table, configuredLimits(selected), configuredWindow(),
                discardUnsubmitted);
    }

    /** Metadata-only original retained planning, including the actual official sorted policy where present. */
    public static IcebergCompactionMaintenance configuredRetainedPlanning(Table selected) {
        var order = selected.sortOrder().isSorted() ? IcebergCompactionOrder.sorted(selected)
                : IcebergCompactionOrder.UNSORTED;
        return new IcebergCompactionMaintenance(() -> selected, configuredLimits(selected), configuredWindow(),
                () -> {}, order);
    }

    /** Explicit private format planning only; no default deployment qualification is installed here. */
    public static IcebergCompactionMaintenance configuredRetainedDeleteAwarePlanning(Table selected) {
        IcebergCompactionOrder.UNSORTED.requireTable(selected);
        return new IcebergCompactionMaintenance(() -> selected, configuredLimits(selected), configuredWindow(),
                () -> {}, IcebergCompactionOrder.UNSORTED, true);
    }

    private static IcebergCompactionDataStage.Limits configuredLimits(Table table) {
        return new IcebergCompactionDataStage.Limits(IcebergCompactionExecutor.MAX_COMPACTION_SOURCE_FILES,
                Long.MAX_VALUE, IcebergCompactionExecutor.MAX_COMPACTION_SOURCE_FILES, Long.MAX_VALUE,
                IcebergCompactionExecutor.configuredTarget(table));
    }

    private static IcebergCompactionGroupPlanner.Window configuredWindow() {
        return new IcebergCompactionGroupPlanner.Window(64, 1024, 8L * 1024 * 1024);
    }

    // Independently verifies the actual SDK metadata layout before an installed,
    // scoped Native sorting owner can qualify sorted physical execution.
    static IcebergCompactionMaintenance sortedMetadataPreview(Supplier<Table> table,
            IcebergCompactionDataStage.Limits limits, IcebergCompactionGroupPlanner.Window window) {
        return forSortedWorker(table, limits, window, () -> {});
    }

    /**
     * Internal format owner for the original sorted planning and physical stage
     * contract. It does not install a provider or qualify any catalog deployment.
     * The trusted Worker retains the exact FileIO and actual stage ownership.
     */
    public static IcebergCompactionMaintenance forSortedWorker(Supplier<Table> table,
            IcebergCompactionDataStage.Limits limits, IcebergCompactionGroupPlanner.Window window,
            Runnable discardUnsubmitted) {
        return new IcebergCompactionMaintenance(table, limits, window, discardUnsubmitted,
                IcebergCompactionOrder.sorted(Objects.requireNonNull(table.get())));
    }

    private IcebergCompactionMaintenance(Supplier<Table> table, IcebergCompactionDataStage.Limits limits,
            IcebergCompactionGroupPlanner.Window window, Runnable discardUnsubmitted, IcebergCompactionOrder order) {
        this(table, limits, window, discardUnsubmitted, order, false);
    }

    private IcebergCompactionMaintenance(Supplier<Table> table, IcebergCompactionDataStage.Limits limits,
            IcebergCompactionGroupPlanner.Window window, Runnable discardUnsubmitted, IcebergCompactionOrder order,
            boolean planDeletes) {
        this.tableSupplier = Objects.requireNonNull(table, "table supplier");
        this.limits = Objects.requireNonNull(limits, "stage limits");
        this.window = Objects.requireNonNull(window, "planning window");
        this.discardUnsubmitted = Objects.requireNonNull(discardUnsubmitted, "draft cleanup");
        this.order = Objects.requireNonNull(order, "compaction order");
        this.planDeletes = planDeletes;
    }

    @Override
    public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity admittedTable,
            CompactionPlan.Budget budget, Runnable requireAuthority) {
        requireAuthority.run();
        var table = readTable();
        var metadata = metadata(table);
        var identity = liveIdentity(metadata);
        var source = IcebergTableIdentity.currentVersion(metadata);
        requireMatchingIdentity(admittedTable, identity);
        requireMatchingVersion(run, source);
        if (metadata.currentSnapshot() == null) {
            throw new IllegalStateException("Iceberg table has no current snapshot");
        }
        // Establish that the configured SDK policy can honor the exact
        // Worker resource admission before issuing any physical group.
        var snapshot = metadata.currentSnapshot().snapshotId();
        var fingerprint = planFingerprint(table, identity, snapshot, budget);
        return new CompactionPlan(run, admittedTable, source, fingerprint, budget);
    }

    @Override
    public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
        requireAuthority.run();
        var plan = cursor.plan();
        var table = readTable();
        var identity = liveIdentity(metadata(table));
        if (!identity.equals(plan.table())) {
            throw new IllegalStateException("Iceberg table identity differs from the admitted plan");
        }
        var snapshot = requireSnapshot(plan, table);
        if (cursor.ordinal() > 0 && parseContinuationToken(plan.fingerprint(), cursor.token().orElseThrow())
                != cursor.ordinal()) {
            throw new IllegalArgumentException("Iceberg cursor differs from its original plan position");
        }
        var result = new ArrayList<CompactionPlanPage>(1);
        planGroups(table, snapshot, cursor, page -> {
            result.add(page);
            return false;
        }, requireAuthority);
        return result.get(0);
    }

    @Override
    public Optional<PlanPageSource> planPages(CompactionPlan plan, Runnable requireAuthority) {
        return Optional.of(visitor -> visitOriginalPages(plan, visitor, requireAuthority));
    }

    private void visitOriginalPages(CompactionPlan plan, Consumer<CompactionPlanPage> visitor,
            Runnable requireAuthority) {
        try (var cursor = openPlanCursor(plan, requireAuthority).orElseThrow()) {
            while (true) {
                var page = cursor.next(requireAuthority);
                visitor.accept(page);
                requireAuthority.run();
                if (page.next().isEmpty()) return;
            }
        }
    }

    @Override
    public Optional<PlanPageCursor> openPlanCursor(CompactionPlan plan, Runnable checkpoint) {
        checkpoint.run();
        var table = readTable();
        requireIdentity(plan, table);
        long snapshot = requireSnapshot(plan, table);
        try {
            return Optional.of(new OriginalPlanCursor(table, snapshot, plan, checkpoint));
        } catch (IOException failure) {
            throw new UncheckedIOException("Cannot open original Iceberg metadata traversal", failure);
        }
    }

    /** Owns one SDK-ordered group traversal and at most two completed lookahead pages. */
    private final class OriginalPlanCursor implements PlanPageCursor {
        private final Table table;
        private final CompactionPlan plan;
        private final ArrayDeque<CompactionPlanPage> ready = new ArrayDeque<>(2);
        private final PageGroups pages;
        private IcebergCompactionGroupPlanner.GroupCursor groups;
        private boolean finished;

        OriginalPlanCursor(Table table, long snapshot, CompactionPlan plan, Runnable checkpoint) throws IOException {
            this.table = table;
            this.plan = plan;
            var admitted = limits.forAdmission(plan.budget());
            pages = new PageGroups(table, CompactionPlanPage.Cursor.start(plan), page -> {
                if (ready.size() == 2) {
                    throw new IllegalStateException("Iceberg metadata lookahead exceeded its page window");
                }
                ready.addLast(page);
                return true;
            }, admitted.targetFileBytes(), order);
            groups = IcebergCompactionGroupPlanner.openCursor(table, snapshot, admitted, window,
                    maxGroupWireBytes(plan.budget()), checkpoint, order, planDeletes);
        }

        @Override
        public CompactionPlanPage next(Runnable checkpoint) {
            if (groups == null || finished && ready.isEmpty()) {
                throw new IllegalStateException("Original Iceberg metadata traversal is complete");
            }
            try {
                while (ready.isEmpty()) {
                    checkpoint.run();
                    var group = groups.next(checkpoint);
                    if (group.isPresent()) {
                        pages.accept(group.orElseThrow());
                    } else {
                        pages.finish();
                        requireSnapshot(plan, table);
                        finished = true;
                    }
                }
                checkpoint.run();
                return ready.removeFirst();
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot advance original Iceberg metadata traversal", failure);
            }
        }

        @Override
        public void close() {
            if (groups == null) return;
            try {
                groups.close();
                groups = null;
                ready.clear();
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot close original Iceberg metadata traversal", failure);
            }
        }
    }

    @Override
    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
        requirePhysicalExecution();
        var prepared = prepareStage(attempt);
        try (var stage = prepared.stage()) {
            if (prepared.deleteAware()) {
                var result = stage.executeDeleteAware(requireActive);
                return receiptForDelete(attempt, result, prepared.spec());
            }
            var result = stage.execute(requireActive);
            return receiptFor(attempt, result, prepared.spec());
        } catch (IOException failure) {
            throw new UncheckedIOException("Iceberg compaction stage failed", failure);
        }
    }

    /**
     * Opens the sorted format stage for the canonical, already host-admitted request.
     * The original Worker lease must retain the returned owner until its actual Native
     * child has joined, including after failures. This operation does not install a
     * Worker provider, confer physical storage authority, or change the ordinary
     * unsorted SPI stage/publication qualification.
     */
    public SortedStage openSortedStage(TaskRequest request, CompactionStageCodec.Work work, Runnable requireActive) {
        if (!order.sorted()) throw new IllegalStateException("Iceberg stage requires its original sorted policy");
        CanonicalTaskRequests.validateForAdmission(request);
        if (!CompactionStageCodec.decodeTask(request).equals(work)) {
            throw new IllegalArgumentException("Iceberg sorted stage requires the exact original task");
        }
        requireActive.run();
        var prepared = prepareStage(work.attempt());
        return new SortedStage(request, work.attempt(), prepared, order);
    }

    private record PreparedStage(IcebergCompactionDataStage stage, PartitionSpec spec, boolean deleteAware) {}

    private record OriginalStageInput(Table table, long snapshot, List<FileScanTask> tasks,
            IcebergCompactionDataStage.Limits limits, boolean deleteAware, List<IcebergDeleteTaskProof> proofs) {}

    /** Original SDK owner supplies a scoped exact range budget; the format never gives itself permission. */
    public interface ReadScope extends AutoCloseable {
        @Override void close();
    }

    @FunctionalInterface
    public interface GroupReads {
        ReadScope open(List<CatalogObjectMembership.Required> members, long bytes, Runnable checkpoint);
    }

    /** Exact original physical input and the already admitted hard byte budget. */
    public record VerifiedInput(List<CatalogObjectMembership.Required> members, long maxReadBytes,
            long deletePayloadBytes) {
        public VerifiedInput {
            members = List.copyOf(members);
            if (deletePayloadBytes < 0) throw new IllegalArgumentException("Invalid original delete payload");
        }
    }

    /** Exact original SDK codec, interpreted against the actual retained metadata before any physical read. */
    public List<CatalogObjectMembership.Required> verifiedInputMembers(CompactionStage.Attempt attempt) {
        return verifiedInput(attempt).members();
    }

    /** Uses the same effective original stage limits, including the configured local bounds. */
    public VerifiedInput verifiedInput(CompactionStage.Attempt attempt) {
        return verifiedInput(readStageInput(attempt));
    }

    private static VerifiedInput verifiedInput(OriginalStageInput input) {
        if (input.deleteAware()) {
            var selection = IcebergCompactionDeleteInputs.verify(input.table(), input.snapshot(),
                    input.tasks(), input.limits());
            return new VerifiedInput(selection.objects(), input.limits().maxInputBytes(),
                    selection.deletePayloadBytes());
        }
        var members = input.tasks().stream()
                .map(task -> new CatalogObjectMembership.Required(task.file().location(),
                        task.file().fileSizeInBytes())).toList();
        return new VerifiedInput(members, input.limits().maxInputBytes(), 0);
    }

    /** Original SDK descriptors and independently settled output; attached deletes are not removal authority. */
    public record RetainedRewriteGroup(
            List<DataFile> input, List<DataFile> output, List<IcebergDeleteTaskProof> deleteProofs) {
        public RetainedRewriteGroup(List<DataFile> input, List<DataFile> output) {
            this(input, output, List.of());
        }

        public RetainedRewriteGroup {
            input = List.copyOf(input);
            output = List.copyOf(output);
            deleteProofs = List.copyOf(deleteProofs);
        }
    }

    /** Reopen the same sorted/ordinary plan policy against the exact retained parent and physical result. */
    public RetainedRewriteGroup retainedRewriteGroup(CompactionStage.Attempt attempt,
            CatalogObjectMembership.Scope scope, MaintenanceStageObjectAuthority.Settled settled,
            byte[] exactResult, Runnable checkpoint) {
        return retainedRewriteGroup(attempt, scope, settled, exactResult, checkpoint, null);
    }

    /** Independently reopens original attached delete effects in the same bounded exact source scope. */
    public RetainedRewriteGroup retainedRewriteGroup(CompactionStage.Attempt attempt,
            CatalogObjectMembership.Scope scope, MaintenanceStageObjectAuthority.Settled settled,
            byte[] exactResult, Runnable checkpoint, GroupReads reads) {
        checkpoint.run();
        var original = readStageInput(attempt);
        var table = original.table();
        var output = IcebergCompactionResult.reopen(attempt, scope, settled, exactResult, table.spec(), checkpoint);
        if (original.deleteAware()) {
            if (reads == null) throw new IllegalStateException("Delete-aware finalization lacks original group reads");
            var verified = verifiedInput(original);
            var effect = IcebergCompactionResult.deleteEffect(new String(exactResult, StandardCharsets.UTF_8));
            try (var lease = reads.open(verified.members(), verified.maxReadBytes(), checkpoint)) {
                IcebergCompactionSettlementAccounting.verifyDeleteAware(table, original.tasks(), output, effect,
                        IcebergCompactionOutputPolicy.configuredFormat(table), checkpoint);
            }
            return new RetainedRewriteGroup(original.tasks().stream().map(FileScanTask::file).toList(), output,
                    original.proofs());
        }
        IcebergCompactionSettlementAccounting.verifyRetained(table.spec(), original.tasks(), attempt.group(),
                output, IcebergCompactionOutputPolicy.configuredFormat(table),
                order.sorted() ? table.sortOrder().orderId() : null, checkpoint);
        return new RetainedRewriteGroup(original.tasks().stream().map(FileScanTask::file).toList(), output);
    }

    /** Original SDK objects re-opened from the actual immutable parent, not synthesized SDK sequence setters. */
    public record ResolvedDeleteCoverage(Set<DataFile> data, Set<DeleteFile> deletes) {
        public ResolvedDeleteCoverage {
            data = Set.copyOf(data);
            deletes = Set.copyOf(deletes);
        }
    }

    /** Resolves the V3 typed task proof against the exact original SDK parent closure. */
    public static ResolvedDeleteCoverage resolveDeleteCoverage(Table table, List<IcebergDeleteTaskProof> proofs,
            Set<String> rewritten, Runnable checkpoint) {
        return IcebergCompactionDeleteCoverage.resolve(table, proofs, rewritten, checkpoint);
    }

    /** The official parent scan proves every retained data reference before any delete member is removed. */
    public static Set<DeleteFile> coveredDeletes(Table table, Set<DataFile> rewritten, Set<DeleteFile> candidates,
            Runnable checkpoint) {
        return IcebergCompactionDeleteCoverage.covered(table, table.currentSnapshot(), rewritten, candidates,
                checkpoint);
    }

    private PreparedStage prepareStage(CompactionStage.Attempt attempt) {
        var input = readStageInput(attempt);
        return new PreparedStage(new IcebergCompactionDataStage(input.table(), input.snapshot(), input.tasks(),
                attempt.attemptId(), input.limits(), discardUnsubmitted), input.table().spec(), input.deleteAware());
    }

    private OriginalStageInput readStageInput(CompactionStage.Attempt attempt) {
        var plan = attempt.plan();
        var admitted = limits.forAdmission(plan.budget());
        var group = attempt.group();
        byte[] wire = decodeReference(group.inputReference());
        if (!Sha256Digests.equalSha256(group.inputInventorySha256(), Sha256Digests.sha256Hex(wire))) {
            throw new IllegalStateException("Iceberg compaction group metadata digest mismatch");
        }
        var table = readTable();
        requireIdentity(plan, table);
        boolean deleteAware = IcebergCompactionAdmission.isDeleteAwareReference(group);
        long snapshot = requireSnapshot(plan, table, deleteAware);
        if (deleteAware && order.sorted()) {
            throw new IllegalArgumentException("Delete-aware sorted maintenance is not qualified");
        }
        List<FileScanTask> tasks;
        List<IcebergDeleteTaskProof> proofs;
        try {
            if (deleteAware) {
                var decoded = IcebergCompactionGroupCodec.decodeDeleteAwareInput(table, snapshot, wire,
                        group.inputInventorySha256(), admitted);
                tasks = decoded.tasks();
                proofs = decoded.proofs();
            } else {
                tasks = IcebergCompactionGroupCodec.decode(table, snapshot, wire, group.inputInventorySha256(),
                        admitted, order);
                proofs = List.of();
            }
        } catch (IOException failure) {
            throw new UncheckedIOException("Iceberg compaction group metadata decode failed", failure);
        }
        if (deleteAware) {
            var selection = IcebergCompactionDeleteInputs.verify(table, snapshot, tasks, admitted);
            if (selection.objects().size() != group.inputFiles()
                    || selection.uniqueInputBytes() != group.inputBytes()) {
                throw new IllegalArgumentException("Delete-aware group differs from its original input census");
            }
        } else if (order.sorted()) {
            IcebergCompactionDataStage.verifyPlainInput(table, snapshot, tasks, admitted);
        } else {
            IcebergCompactionDataStage.verifyInput(table, snapshot, tasks, admitted);
        }
        return new OriginalStageInput(table, snapshot, tasks, admitted, deleteAware, proofs);
    }

    /**
     * Original format stage owner; its scope cannot release SDK input/writer
     * until the outer Worker confirms actual Native child exit.
     */
    @Internal
    public static final class SortedStage implements AutoCloseable {
        private final TaskRequest original;
        private final CompactionStage.Attempt attempt;
        private final PreparedStage prepared;
        private final IcebergCompactionOrder order;

        private SortedStage(TaskRequest original, CompactionStage.Attempt attempt, PreparedStage prepared,
                IcebergCompactionOrder order) {
            this.original = original;
            this.attempt = attempt;
            this.prepared = prepared;
            this.order = order;
        }

        /** Executes through the already reserved Native child resources and returns only staged SDK receipts. */
        public CompactionStage.Receipt execute(NativeSortResources resources, Runnable requireActive) {
            resources.budget().requireWithin(original.getResourceGrant());
            try {
                var result = prepared.stage().executeSorted(order, resources, requireActive);
                return receiptFor(attempt, result, prepared.spec());
            } catch (IOException failure) {
                throw new UncheckedIOException("Iceberg Native compaction stage failed", failure);
            }
        }

        /** Non-blocking idempotent stop request; the outer Worker must still join the Native child. */
        public void cancel() {
            prepared.stage().requestCancellation();
        }

        @Override
        public void close() {
            try {
                prepared.stage().close();
            } catch (IOException failure) {
                throw new UncheckedIOException("Iceberg sorted SDK stage has not joined", failure);
            }
        }
    }

    private void requirePhysicalExecution() {
        if (order.sorted()) {
            throw new UnsupportedOperationException("Iceberg sorted compaction requires its scoped Native sorter");
        }
    }

    private Table readTable() {
        var table = tableSupplier.get();
        if (table == null) throw new IllegalStateException("Iceberg table supplier returned null");
        return table;
    }

    private static org.apache.iceberg.TableMetadata metadata(Table table) {
        if (table instanceof org.apache.iceberg.BaseTable base) return base.operations().current();
        throw new IllegalArgumentException("Iceberg maintenance requires a BaseTable view");
    }

    private static void requireMatchingIdentity(TableIdentity admittedTable, TableIdentity identity) {
        if (!identity.format().equals(FORMAT) || !identity.hasFormatUuid() || !identity.equals(admittedTable)) {
            throw new IllegalArgumentException("Iceberg maintenance table identity does not match the admission");
        }
    }

    private static void requireMatchingVersion(ConnectorMaintenanceRun run, TableVersionToken source) {
        if (!source.token().equals(run.versionBefore())) {
            throw new IllegalArgumentException("Iceberg table version differs from the admitted run");
        }
    }

    private static void requireIdentity(CompactionPlan plan, Table table) {
        var identity = liveIdentity(metadata(table));
        if (!identity.equals(plan.table())) {
            throw new IllegalStateException("Iceberg table identity differs from the admitted plan");
        }
    }

    private long requireSnapshot(CompactionPlan plan, Table table) {
        return requireSnapshot(plan, table, planDeletes);
    }

    private long requireSnapshot(CompactionPlan plan, Table table, boolean deleteAware) {
        var metadata = metadata(table);
        if (metadata.currentSnapshot() == null) {
            throw new IllegalStateException("Iceberg table has no current snapshot");
        }
        long snapshot = metadata.currentSnapshot().snapshotId();
        if (!IcebergTableIdentity.currentVersion(metadata).token().equals(plan.source().token())) {
            throw new IllegalStateException("Iceberg table version differs from the admitted plan");
        }
        if (!plan.fingerprint().equals(planFingerprint(table, plan.table(), snapshot, plan.budget(), deleteAware))) {
            throw new IllegalStateException("Iceberg compaction policy differs from the original plan");
        }
        return snapshot;
    }

    private static TableIdentity liveIdentity(org.apache.iceberg.TableMetadata metadata) {
        var identity = IcebergTableIdentity.of(metadata);
        if (!identity.hasFormatUuid()) {
            throw new IllegalStateException("Table UUID is unavailable");
        }
        return identity;
    }

    private String planFingerprint(Table table, TableIdentity identity, long snapshot, CompactionPlan.Budget budget) {
        return planFingerprint(table, identity, snapshot, budget, planDeletes);
    }

    private String planFingerprint(Table table, TableIdentity identity, long snapshot, CompactionPlan.Budget budget,
            boolean deleteAware) {
        order.requireTable(table);
        var admitted = limits.forAdmission(budget);
        var format = IcebergCompactionOutputPolicy.configuredFormat(table);
        var digest = Sha256Digests.sha256();
        // This policy includes supported whole ORC input files as well as
        // Parquet. An older traversal cannot silently reinterpret its cohorts.
        String planVersion = deleteAware ? "pangrova-iceberg-delete-aware-compaction-plan-v1"
                : order.sorted() ? "pangrova-iceberg-sorted-compaction-plan-v5" : "pangrova-iceberg-compaction-plan-v4";
        for (String part : new String[] {
            planVersion, identity.formatTableUuid(), identity.location(),
            identity.schemaFingerprint(), Long.toString(snapshot),
            Integer.toString(admitted.maxInputFiles()), Long.toString(admitted.maxInputBytes()),
            Integer.toString(admitted.maxOutputFiles()), Long.toString(admitted.maxOutputBytes()),
            Long.toString(admitted.targetFileBytes()), Integer.toString(window.partitions()),
            Integer.toString(window.files()), Long.toString(window.metadataBytes()),
            Long.toString(window.maxSortInputBytes())
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        if (order.sorted()) {
            Sha256Digests.updateUtf8Frame(digest, order.canonicalSortOrder());
        }
        if (format != FileFormat.PARQUET) {
            IcebergCompactionOutputPolicy.appendDistributedFormat(digest, table, format, admitted.targetFileBytes());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String continuationToken(String planFingerprint, long nextOrdinal) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            "pangrova-iceberg-compaction-cursor-v1", planFingerprint, Long.toString(nextOrdinal)
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return Long.toString(nextOrdinal) + TOKEN_SEP + HexFormat.of().formatHex(digest.digest());
    }

    private static long parseContinuationToken(String planFingerprint, String token) {
        int separator = token.indexOf(TOKEN_SEP);
        if (separator <= 0 || separator >= token.length() - 1) {
            throw new IllegalArgumentException("Invalid Iceberg compaction continuation token");
        }
        long ordinal;
        try {
            ordinal = Long.parseLong(token.substring(0, separator));
        } catch (NumberFormatException failure) {
            throw new IllegalArgumentException("Invalid compaction cursor ordinal", failure);
        }
        String expected = continuationToken(planFingerprint, ordinal);
        if (!expected.equals(token)) {
            throw new IllegalArgumentException("Iceberg compaction continuation token does not match the plan");
        }
        return ordinal;
    }

    private void planGroups(Table table, long snapshot, CompactionPlanPage.Cursor cursor,
            Predicate<CompactionPlanPage> receiver, Runnable checkpoint) {
        var budget = cursor.plan().budget();
        var admitted = limits.forAdmission(budget);
        var pages = new PageGroups(table, cursor, receiver, admitted.targetFileBytes(), order);
        try (var groups = IcebergCompactionGroupPlanner.openCursor(table, snapshot, admitted, window,
                maxGroupWireBytes(budget), checkpoint, order, planDeletes)) {
            // Point reads still validate the complete original ordered SDK
            // inventory, as before; only the requested page is returned.
            while (true) {
                var group = groups.next(checkpoint);
                if (group.isEmpty()) break;
                pages.accept(group.orElseThrow());
            }
            checkpoint.run();
            pages.finish();
            checkpoint.run();
        } catch (IOException failure) {
            throw new UncheckedIOException("Iceberg compaction planning failed", failure);
        }
    }

    private static int maxGroupWireBytes(CompactionPlan.Budget budget) {
        // Base64 must fit the neutral per-reference limit before paging.
        return Math.min(IcebergCompactionGroupCodec.MAX_WIRE_BYTES,
                budget.maxReferenceBytesPerGroup() / 4 * 3);
    }

    /**
     * Shared canonical page boundary for both point lookup and one traversal.
     * Owns one bounded page and one lookahead group, never a page queue.
     */
    private static final class PageGroups {
        private final Predicate<CompactionPlanPage> receiver;
        private final List<CompactionPlan.Group> collected = new ArrayList<>();
        private final String layout;
        private final long targetFileBytes;
        private CompactionPlanPage.Cursor cursor;
        private long ordinal;
        private long usedBytes;
        private CompactionPlan.Group pending;
        private boolean stopped;

        private PageGroups(Table table, CompactionPlanPage.Cursor cursor,
                Predicate<CompactionPlanPage> receiver, long targetFileBytes, IcebergCompactionOrder order) {
            this.cursor = cursor;
            this.receiver = receiver;
            this.layout = layoutFingerprint(table, order);
            this.targetFileBytes = targetFileBytes;
            this.usedBytes = cursor.token().map(String::length).orElse(0);
        }

        private void accept(IcebergCompactionGroupPlanner.Group plannerGroup) {
            long current = ordinal++;
            if (current < cursor.ordinal() || stopped) return;
            if (pending != null) {
                if (!append(pending, true)) {
                    emitNext(pending.ordinal());
                    if (stopped) return;
                    append(pending, true);
                }
                if (collected.size() == cursor.plan().budget().maxGroupsPerPage()) {
                    emitNext(current);
                    if (stopped) return;
                }
            }
            pending = toSpiGroup(current, plannerGroup, layout, targetFileBytes);
        }

        private void finish() {
            if (stopped) return;
            if (pending != null && !append(pending, false)) {
                emitNext(pending.ordinal());
                if (stopped) return;
                append(pending, false);
            }
            emit(Optional.empty());
        }

        private void emitNext(long nextOrdinal) {
            var token = continuationToken(cursor.plan().fingerprint(), nextOrdinal);
            emit(Optional.of(new CompactionPlanPage.Cursor(cursor.plan(), nextOrdinal, Optional.of(token))));
        }

        private void emit(Optional<CompactionPlanPage.Cursor> next) {
            // CompactionPlanPage copies the current bounded group list. The
            // visitor must finish with that page before we allocate its successor.
            var page = new CompactionPlanPage(cursor, collected, next);
            stopped = !receiver.test(page) || next.isEmpty();
            if (!stopped) {
                cursor = next.orElseThrow();
                collected.clear();
                usedBytes = cursor.token().map(String::length).orElse(0);
            }
        }

        private boolean append(CompactionPlan.Group group, boolean following) {
            // SDK wire reference and continuation are ASCII, so character
            // lengths equal the page's UTF-8 byte accounting.
            int referenceBytes = group.inputReference().length();
            int nextBytes = following
                    ? continuationToken(cursor.plan().fingerprint(), group.ordinal() + 1).length() : 0;
            if (usedBytes + referenceBytes + nextBytes > cursor.plan().budget().maxReferenceBytesPerPage()) {
                if (collected.isEmpty()) {
                    throw new IllegalArgumentException(
                            "One Iceberg compaction group and its cursors exceed the page budget");
                }
                return false;
            }
            collected.add(group);
            usedBytes += referenceBytes;
            return true;
        }
    }

    private static String layoutFingerprint(Table table, IcebergCompactionOrder order) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            order.sorted() ? "pangrova-iceberg-sorted-compaction-layout-v2" : "pangrova-iceberg-compaction-layout-v1",
            Integer.toString(table.spec().specId()),
            table.spec().partitionType().toString(),
            Integer.toString(table.schema().schemaId())
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        if (order.sorted()) {
            Sha256Digests.updateUtf8Frame(digest, order.canonicalSortOrder());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static CompactionPlan.Group toSpiGroup(long ordinal, IcebergCompactionGroupPlanner.Group plannerGroup,
            String layoutFingerprint, long targetFileBytes) {
        byte[] bytes = plannerGroup.metadata().bytes();
        String reference = Base64.getEncoder().encodeToString(bytes);
        var scope = new CompactionPlan.Scope(layoutFingerprint, plannerGroup.partitionFingerprint(),
                OptionalInt.empty());
        long workingSet = Math.max(plannerGroup.inputBytes(),
                Math.multiplyExact((long) plannerGroup.inputFiles(), targetFileBytes));
        return new CompactionPlan.Group(ordinal, scope, plannerGroup.metadata().sha256(),
                reference, plannerGroup.inputFiles(), plannerGroup.inputBytes(), workingSet);
    }

    @Override
    public Publication publish(CompactionPlan plan,
            CompactionMaintenance.SettlementSource settlements, Runnable requireAuthority) {
        requirePhysicalExecution();
        requireAuthority.run();
        var table = readTable();
        var metadata = metadata(table);
        var identity = liveIdentity(metadata);
        if (!identity.equals(plan.table())) {
            throw new IllegalStateException("Iceberg table identity differs from the admitted plan");
        }
        var currentSnapshot = metadata.currentSnapshot();
        if (currentSnapshot == null) {
            throw new IllegalStateException("Iceberg table has no current snapshot for publication");
        }

        var evidence = new IcebergCompactionPublicationEvidence(plan);
        if (!IcebergTableIdentity.currentVersion(metadata).token().equals(plan.source().token())) {
            var previous = findOriginalPublication(plan, metadata, currentSnapshot, requireAuthority);
            settlements.visit(settlement -> {
                requireAuthority.run();
                evidence.accept(settlement);
            });
            requireAuthority.run();
            return evidence.finish().replay(previous.summary());
        }

        long snapshot = requireSnapshot(plan, table);
        var outputFormat = IcebergCompactionOutputPolicy.configuredFormat(table);

        // The official SDK rewrite owns its inventory. Feed each verified group into
        // that one uncommitted update, retaining only the original canonical path
        // identities for Pangrova's exact settlement count, not a duplicate file map.
        var rewrite = table.newRewrite();
        rewrite.validateFromSnapshot(currentSnapshot.snapshotId())
                .dataSequenceNumber(currentSnapshot.sequenceNumber());
        Set<String> oldPaths = new HashSet<>();
        Set<String> newPaths = new HashSet<>();
        settlements.visit(settlement -> {
            requireAuthority.run();
            evidence.accept(settlement);
            var page = settlement.page();
            var receipts = settlement.receipts();
            for (int i = 0; i < page.groups().size(); i++) {
                var group = page.groups().get(i);
                var receipt = receipts.get(i);

                // Reopen the original SDK input and exact Worker output once.
                // Plain groups must conserve their own physical row count,
                // not merely the total number of files in the publication.
                byte[] inputWire = decodeReference(group.inputReference());
                try {
                    var tasks = IcebergCompactionGroupCodec.decode(table, snapshot, inputWire,
                            group.inputInventorySha256(), lenientLimits());
                    var outputs = IcebergCompactionSettlementAccounting.verify(
                            table.spec(), tasks, group, receipt, outputFormat, requireAuthority);
                    for (var task : tasks) {
                        var file = task.file();
                        if (oldPaths.add(file.location())) rewrite.deleteFile(file);
                    }
                    for (var file : outputs) {
                        if (newPaths.add(file.location())) rewrite.addFile(file);
                    }
                } catch (IOException failure) {
                    throw new UncheckedIOException("Iceberg input decode for publication failed", failure);
                }
            }
        });
        requireAuthority.run();

        var proof = evidence.finish();
        proof.requireInventory(oldPaths.size(), newPaths.size());

        if (oldPaths.isEmpty() && newPaths.isEmpty()) {
            return new Publication(0, 0, false);
        }

        // The first visibility change remains the original single SDK commit,
        // after all pages and their exact inventory have been verified.
        rewrite.set(IcebergCompactionExecutor.COMPACTION_RUN, plan.run().runId().toString());
        rewrite.set(IcebergCompactionPublicationEvidence.PROPERTY, proof.sha256());
        rewrite.commit();

        return new Publication(oldPaths.size(), newPaths.size(), false);
    }

    /**
     * Consults only the retained ancestry of this exact immutable SDK metadata.
     * A later append is not the original publication; missing history is not
     * a reason to infer a successful REPLACE or start another rewrite.
     */
    private static Snapshot findOriginalPublication(CompactionPlan plan, TableMetadata metadata,
            Snapshot current, Runnable requireAuthority) {
        String runId = plan.run().runId().toString();
        for (var candidate : SnapshotUtil.ancestorsOf(current.snapshotId(), metadata::snapshot)) {
            requireAuthority.run();
            var summary = candidate.summary();
            if (summary != null && runId.equals(summary.get(IcebergCompactionExecutor.COMPACTION_RUN))) {
                var parent = candidate.parentId();
                if (!DataOperations.REPLACE.equals(candidate.operation()) || parent == null
                        || metadata.snapshot(parent) == null
                        || !IcebergTableIdentity.matchesRetainedVersion(
                                metadata, metadata.snapshot(parent), plan.source())) {
                    throw new IllegalStateException("Iceberg REPLACE differs from its original admitted snapshot");
                }
                return candidate;
            }
            if (IcebergTableIdentity.matchesRetainedVersion(metadata, candidate, plan.source())) {
                break;
            }
        }
        throw new IllegalStateException(
                "Original Iceberg compaction publication is not retained in the current history");
    }

    private IcebergCompactionDataStage.Limits lenientLimits() {
        return new IcebergCompactionDataStage.Limits(
                Integer.MAX_VALUE, Long.MAX_VALUE, Integer.MAX_VALUE, Long.MAX_VALUE,
                IcebergCompactionExecutor.DEFAULT_TARGET_FILE_SIZE_BYTES);
    }

    private static byte[] decodeReference(String reference) {
        if (reference == null || reference.isBlank()) {
            throw new IllegalArgumentException("Iceberg compaction group reference is absent");
        }
        try {
            return Base64.getDecoder().decode(reference);
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("Iceberg compaction group reference is not valid Base64", failure);
        }
    }

    private static CompactionStage.Receipt receiptForDelete(CompactionStage.Attempt attempt,
            IcebergCompactionDataStage.DeleteAwareResult result, PartitionSpec spec) {
        var files = result.files();
        var reference = IcebergCompactionResult.deleteReference(result, spec);
        var digest = Sha256Digests.sha256Hex(reference.getBytes(StandardCharsets.UTF_8));
        long bytes = files.stream().mapToLong(DataFile::fileSizeInBytes).reduce(0L, Math::addExact);
        return new CompactionStage.Receipt(attempt.identity(), digest, reference, files.size(), bytes);
    }

    private static CompactionStage.Receipt receiptFor(CompactionStage.Attempt attempt,
            IcebergCompactionDataStage.Result result, PartitionSpec spec) {
        var files = result.files();
        var receiptReference = IcebergCompactionSettlementAccounting.reference(files, spec);
        byte[] receiptBytes = receiptReference.getBytes(StandardCharsets.UTF_8);
        String outputInventorySha256 = Sha256Digests.sha256Hex(receiptBytes);
        long outputBytes = 0L;
        for (var file : files) outputBytes = Math.addExact(outputBytes, file.fileSizeInBytes());
        return new CompactionStage.Receipt(attempt.identity(), outputInventorySha256,
                receiptReference, files.size(), outputBytes);
    }


}
