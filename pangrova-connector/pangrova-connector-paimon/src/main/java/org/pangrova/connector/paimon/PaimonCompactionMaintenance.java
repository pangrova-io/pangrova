package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionMaintenance;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;
import org.pangrova.connector.paimon.enums.PaimonCompactionPlanAlgorithm;
import org.pangrova.connector.paimon.handle.PaimonTableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Bridges the distributed compaction SPI to the existing Paimon bounded append coordinator,
 * per-group codec and per-group SDK stage. The owner supplies a leased table view and a
 * Worker-owned spill directory per operation; this bridge never opens its own catalog or
 * FileIO authority. Planning is metadata-only; staging performs the actual SDK append rewrite
 * without committing or deleting source data.
 *
 * <p>The input reference is the bounded encoded metadata from
 * {@link PaimonCompactionGroupCodec}; the receipt reference is the Base64-encoded
 * {@link PaimonCompactionStageMessage} wire owned by the Worker commit.</p>
 *
 * <p>Unlike the Iceberg bridge, this class takes no draft-discard hook. An Iceberg stage buffers
 * created files in its reserved {@code FileIO} and can still submit them during encoder close, so
 * it needs an explicit stop. A Paimon stage writes only through an SDK {@code BatchTableWrite}
 * whose files become submittable at {@code prepareCommit}; closing the stage without that call
 * leaves nothing to withdraw, and the uncommitted files are unreferenced by any snapshot.</p>
 */
@Internal
public final class PaimonCompactionMaintenance implements CompactionMaintenance {
    private static final String FORMAT = "PAIMON";
    private static final String TOKEN_SEP = "|";

    private final Supplier<FileStoreTable> tableSupplier;
    private final PaimonCompactionGroupBudget budget;
    private final Supplier<Path> spillDirectory;
    private final PaimonCompactionAuthority.Admission retained;
    private final PaimonCompactionPlanAlgorithm algorithm;
    private final boolean fixedPrimaryKey;

    private record PlannedGroups(List<PaimonCompactionInputGroup> groups,
            Optional<PaimonManifestClosure.FixedPrimaryKeySelection> fixedKey) {}

    // Only the serialized, invocation-owned retained planning session uses
    // this bounded metadata cohort. Ordinary current SDK views never cache it.
    private PlannedGroups retainedGroups;
    // Only one complete, budget-checked page of the same immutable retained
    // session. Neither the caller's page nor any physical stage result enters this cache.
    private CompactionPlanPage retainedPage;

    /** Creates maintenance operations using the supplied table view and group budget. */
    public PaimonCompactionMaintenance(Supplier<FileStoreTable> table, PaimonCompactionGroupBudget budget,
            Supplier<Path> spillDirectory) {
        this(table, budget, spillDirectory, PaimonCompactionPlanAlgorithm.COMPLETE_GROUP);
    }

    /** Explicit ordinary SDK algorithm session; never selected by a retained production owner. */
    PaimonCompactionMaintenance(Supplier<FileStoreTable> table, PaimonCompactionGroupBudget budget,
            Supplier<Path> spillDirectory, PaimonCompactionPlanAlgorithm algorithm) {
        this(table, budget, spillDirectory, null, algorithm, false);
    }

    /** Private, retained catalog planner. Physical stage admission is deliberately separate. */
    PaimonCompactionMaintenance(FileStoreTable table, PaimonCompactionGroupBudget budget,
            PaimonCompactionAuthority.Admission retained) {
        this(() -> table, budget, () -> {
            throw new UnsupportedOperationException("Retained planning has no Worker spool authority");
        }, Objects.requireNonNull(retained), PaimonCompactionPlanAlgorithm.COMPLETE_GROUP, false);
    }

    private PaimonCompactionMaintenance(Supplier<FileStoreTable> table, PaimonCompactionGroupBudget budget,
            Supplier<Path> spillDirectory, PaimonCompactionAuthority.Admission retained,
            PaimonCompactionPlanAlgorithm algorithm, boolean fixedPrimaryKey) {
        this.fixedPrimaryKey = fixedPrimaryKey;
        this.tableSupplier = Objects.requireNonNull(table, "table supplier");
        this.budget = Objects.requireNonNull(budget, "group budget");
        this.spillDirectory = Objects.requireNonNull(spillDirectory, "spill directory supplier");
        this.retained = retained;
        this.algorithm = Objects.requireNonNull(algorithm);
        if (retained != null && algorithm != PaimonCompactionPlanAlgorithm.COMPLETE_GROUP) {
            throw new IllegalArgumentException("Retained Paimon production planning requires complete groups");
        }
    }

    /** Explicit private complete fixed-key planner; does not install an accepted Worker role. */
    static PaimonCompactionMaintenance fixedPrimaryKey(Supplier<FileStoreTable> table,
            PaimonCompactionGroupBudget budget, Supplier<Path> spillDirectory,
            PaimonCompactionAuthority.Admission retained) {
        return new PaimonCompactionMaintenance(table, budget, spillDirectory, retained,
                PaimonCompactionPlanAlgorithm.COMPLETE_GROUP, true);
    }

    @Override
    public CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity admittedTable,
            CompactionPlan.Budget spiBudget, Runnable requireAuthority) {
        requireAuthority.run();
        var table = readTable();
        var snapshot = requireSnapshot(table);
        var identity = liveIdentity(table);
        var source = sourceVersion(table, snapshot);
        requireRun(run);
        requireMatchingIdentity(admittedTable, identity);
        requireMatchingVersion(run, source);
        if (fixedPrimaryKey && !PaimonFixedPrimaryKeyCompaction.supports(table)) {
            throw new UnsupportedOperationException("Paimon fixed primary-key plan lacks its original SDK cohort");
        }
        if (algorithm == PaimonCompactionPlanAlgorithm.FIXED_SEQUENCE
                && table.bucketMode() != BucketMode.HASH_FIXED) {
            throw new UnsupportedOperationException("Paimon fixed sequence planning requires a fixed append bucket");
        }
        var fingerprint = planFingerprint(table, identity, snapshot, spiBudget);
        requireAuthority.run();
        return new CompactionPlan(run, admittedTable, source, fingerprint, spiBudget);
    }

    @Override
    public CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable requireAuthority) {
        requireAuthority.run();
        var plan = cursor.plan();
        var table = readTable();
        requireIdentity(plan, table);
        var snapshot = requireSnapshotMatching(plan, table);
        return planPage(cursor, table, snapshot, requireAuthority);
    }

    private CompactionPlanPage planPage(CompactionPlanPage.Cursor cursor, FileStoreTable table,
            Snapshot snapshot, Runnable requireAuthority) {
        var plan = cursor.plan();
        if (cursor.ordinal() > 0 && !cursor.token().orElseThrow().equals(
                continuationToken(plan.fingerprint(), cursor.ordinal()))) {
            throw new IllegalArgumentException("Paimon cursor differs from its original plan position");
        }
        if (retained != null && retainedPage != null && retainedPage.cursor().equals(cursor)) {
            // Every caller still independently checks the exact identity, source
            // snapshot and active owner, and retainedInputs checks each selected object.
            requireAuthority.run();
            var page = retainedPage;
            requireAuthority.run();
            return page;
        }
        // Drop the previous page before constructing the next bounded one.
        retainedPage = null;
        var tasks = originalGroups(table, snapshot, plan.budget(), requireAuthority);
        requireAuthority.run();
        var collected = new ArrayList<CompactionPlan.Group>();
        var hasMore = planGroups(table, snapshot, tasks, cursor, collected, requireAuthority);
        Optional<CompactionPlanPage.Cursor> next = Optional.empty();
        if (hasMore) {
            long nextOrdinal = cursor.ordinal() + collected.size();
            String token = continuationToken(plan.fingerprint(), nextOrdinal);
            next = Optional.of(new CompactionPlanPage.Cursor(plan, nextOrdinal, Optional.of(token)));
        }
        requireAuthority.run();
        var page = new CompactionPlanPage(cursor, collected, next);
        if (retained != null) retainedPage = page;
        return page;
    }

    /**
     * Reconcile a single selected SDK group with the immutable provider inventory of
     * this retained planning generation. Include aligned data and index sidecars,
     * never a mutable current-key observation or an unbounded page-wide inventory.
     */
    List<CatalogObjectMembership.ExactReceipt> retainedInputs(CompactionPlanPage page,
            CompactionPlan.Group selected, Runnable requireAuthority) throws IOException {
        if (retained == null) throw new IllegalStateException("Expected a retained Paimon planning session");
        var plan = page.cursor().plan();
        var table = readTable();
        requireAuthority.run();
        requireIdentity(plan, table);
        var snapshot = requireSnapshotMatching(plan, table);
        if (!page.groups().contains(selected)
                || !page.equals(planPage(page.cursor(), table, snapshot, requireAuthority))) {
            throw new IOException("Paimon input group differs from its original SDK page");
        }
        var inputs = decodeInputs(snapshot, decodeReference(selected.inputReference()),
                selected.inputInventorySha256());
        requireGroupScope(table, selected, inputs);
        var scope = retained.publication().root().scope();
        if (!(table.fileIO() instanceof PaimonSharedObjectFileIO exact)) {
            throw new IllegalStateException("Paimon retained planning requires exact shared FileIO");
        }
        var receipts = new ArrayList<CatalogObjectMembership.ExactReceipt>();
        var seen = new HashSet<String>();
        long bytes = 0;
        long limit = Math.min(budget.maxInputBytes(), plan.budget().maxInputBytesPerGroup());
        for (var file : inputs.files()) {
            var described = buildDataFile(table, inputs.partition(), inputs.bucket(), inputs.totalBuckets(), file);
            for (var object : described.alignedObjects()) {
                requireAuthority.run();
                if (receipts.size() >= budget.maxInputObjects() || !seen.add(object.uri())) {
                    throw new IOException("Paimon retained group exceeds its original physical object bound");
                }
                var member = exact.admittedMember(object.uri());
                var receipt = new CatalogObjectMembership.ExactReceipt(object.uri(), member.revision(),
                        member.sha256());
                var row = receipt.toMembershipReceipt(scope);
                long size = row.bytes();
                if (size > limit - bytes
                        || (object.expectedBytes() >= 0 && size != object.expectedBytes())) {
                    throw new IOException("Paimon retained group differs from its admitted physical bytes");
                }
                bytes += size;
                receipts.add(receipt);
            }
        }
        if (bytes != selected.inputBytes()) {
            throw new IOException("Paimon retained physical input differs from its original planned bytes");
        }
        requireAuthority.run();
        requireSnapshotMatching(plan, table);
        return List.copyOf(receipts);
    }

    /**
     * Reopens one settled SDK page against its independently planned original snapshot.
     * These are structural format effects and current physical lengths, not immutable
     * provider receipts, a durable Worker drain, or a publication decision.
     */
    List<PaimonCompactionStageMessage.Verified> verifyStagedPage(CompactionPlanPage page,
            List<CompactionStage.Attempt> issued, List<CompactionStage.Receipt> receipts,
            Runnable requireAuthority) throws IOException {
        return verifyStagedPage(readTable(), page, issued, receipts, requireAuthority);
    }

    List<PaimonCompactionStageMessage.Verified> verifyStagedPage(FileStoreTable table, CompactionPlanPage page,
            List<CompactionStage.Attempt> issued, List<CompactionStage.Receipt> receipts,
            Runnable requireAuthority) throws IOException {
        requireAuthority.run();
        var plan = page.cursor().plan();
        requireIdentity(plan, table);
        var parent = requireSnapshotMatching(plan, table);
        // The staged view contains newly admitted outputs. Reconstruct the original
        // plan against the same immutable retained membership used at admission.
        var original = retained == null ? table : readTable();
        var originalParent = requireSnapshotMatching(plan, original);
        if (!page.equals(planPage(page.cursor(), original, originalParent, requireAuthority))) {
            throw new IOException("Paimon settled page differs from its original SDK plan");
        }
        var ordered = page.verifyStaged(issued, receipts);
        var fixed = fixedPrimaryKey
                ? originalGroups(original, originalParent, plan.budget(), requireAuthority).fixedKey().orElseThrow()
                : null;
        var verified = new ArrayList<PaimonCompactionStageMessage.Verified>(ordered.size());
        var objects = new HashSet<String>();
        for (int i = 0; i < ordered.size(); i++) {
            requireAuthority.run();
            var group = page.groups().get(i);
            var receipt = ordered.get(i);
            var inputs = decodeInputs(parent, decodeReference(group.inputReference()), group.inputInventorySha256());
            requireGroupScope(table, group, inputs);
            var expected = inputs.files().stream()
                    .map(file -> buildDataFile(table, inputs.partition(), inputs.bucket(), inputs.totalBuckets(), file))
                .toList();
            var message = verifyStageReceipt(table, parent, expected, inputs.files(), group, receipt,
                    fixed, inputs.bucket(), requireAuthority);
            requireDisjointObjects(message.effect().removed(), objects);
            requireDisjointObjects(message.effect().produced(), objects);
            verified.add(message);
        }
        requireAuthority.run();
        requireSnapshotMatching(plan, table);
        return List.copyOf(verified);
    }

    private PaimonCompactionStageMessage.Verified verifyStageReceipt(FileStoreTable table, Snapshot parent,
            List<PaimonManifestClosure.DataFile> expected, List<DataFileMeta> planned, CompactionPlan.Group group,
            CompactionStage.Receipt receipt, PaimonManifestClosure.FixedPrimaryKeySelection fixed,
            int bucket, Runnable requireAuthority) throws IOException {
        String reference = receipt.receiptReference();
        if (!Sha256Digests.equalSha256(receipt.outputInventorySha256(), receiptDigest(reference))) {
            throw new IOException("Paimon compact receipt differs from its original wire digest");
        }
        byte[] wire = decodeReference(reference);
        if (!reference.equals(Base64.getEncoder().encodeToString(wire))) {
            throw new IOException("Paimon compact receipt is not canonical Base64");
        }
        var message = fixed == null ? PaimonCompactionStageMessage.decode(table, parent, expected, wire)
                : PaimonCompactionStageMessage.decodeFixedPrimaryKey(
                        table, parent, fixed, bucket, wire, requireAuthority);
        if (algorithm == PaimonCompactionPlanAlgorithm.FIXED_SEQUENCE) {
            PaimonFixedSequenceCompaction.checked(planned, message.message());
        }
        var input = budget.measureInput(table.fileIO(), message.effect().removed(), requireAuthority);
        if (input.bytes() != group.inputBytes()) {
            throw new IOException("Paimon compact input differs from the original planned physical bytes");
        }
        var output = budget.measureOutput(table.fileIO(), message.effect().produced(), requireAuthority);
        if (receipt.outputFiles() != message.effect().produced().size() || receipt.outputBytes() != output.bytes()) {
            throw new IOException("Paimon compact receipt differs from its actual output inventory");
        }
        return message;
    }

    private static void requireDisjointObjects(List<PaimonManifestClosure.DataFile> files,
            Set<String> objects) throws IOException {
        for (var file : files) {
            for (var member : file.alignedObjects()) {
                if (!objects.add(member.uri())) {
                    throw new IOException("Paimon compaction page contains repeated aligned objects");
                }
            }
        }
    }

    @Override
    public CompactionStage.Receipt stage(CompactionStage.Attempt attempt, Runnable requireActive) {
        if (retained != null || fixedPrimaryKey) {
            throw new UnsupportedOperationException("Retained COMPACT requires original Worker reservation authority");
        }
        try {
            return receiptFor(attempt, executeStage(readTable(), attempt, spillDirectory.get(), requireActive));
        } catch (IOException failure) {
            throw new UncheckedIOException("Paimon compaction stage failed", failure);
        }
    }

    /** Transfers the stage owner to the retained session before any writer begins. */
    PaimonAppendCompactionStage openRetainedStage(FileStoreTable table, CompactionStage.Attempt attempt,
            Path spill, Runnable requireActive) throws IOException {
        if (retained == null || fixedPrimaryKey) {
            throw new IllegalStateException("Expected an ordinary retained Paimon planning session");
        }
        return openSdkStage(table, attempt, spill, requireActive);
    }

    /**
     * Private original fixed-key stage factory. The caller must supply its already
     * admitted table/I/O and explicit row bound; no production role is installed here.
     */
    PaimonAppendCompactionStage openFixedKeyStage(FileStoreTable table, CompactionStage.Attempt attempt,
            Path spill, long maxRowBytes, Runnable requireActive) throws IOException {
        if (!fixedPrimaryKey) throw new IOException("Paimon fixed primary-key stage has no original planner");
        requireActive.run();
        var plan = attempt.plan();
        var group = attempt.group();
        var original = readTable();
        requireIdentity(plan, original);
        var parent = requireSnapshotMatching(plan, original);
        requireIdentity(plan, table);
        requireSnapshotMatching(plan, table);
        var selected = planPage(issuedCursor(plan, group.ordinal()), original, parent, requireActive);
        if (selected.groups().isEmpty() || !selected.groups().get(0).equals(group)) {
            throw new IOException("Paimon fixed primary-key stage differs from its original complete group");
        }
        var fixed = originalGroups(original, parent, plan.budget(), requireActive).fixedKey().orElseThrow();
        String commitUser = table.coreOptions().createCommitUser() + "_compact_" + plan.run().runId();
        return PaimonAppendCompactionStage.fixedPrimaryKey(table, parent, fixed,
                decodeReference(group.inputReference()), group.inputInventorySha256(), commitUser,
                spill.resolve(attempt.attemptId().toString()), budget, maxRowBytes, requireActive);
    }

    private PaimonAppendCompactionStage.Result executeStage(FileStoreTable table, CompactionStage.Attempt attempt,
            Path spill, Runnable requireActive) throws IOException {
        try (var stage = openSdkStage(table, attempt, spill, requireActive)) {
            return stage.execute(requireActive);
        }
    }

    private PaimonAppendCompactionStage openSdkStage(FileStoreTable table, CompactionStage.Attempt attempt,
            Path spill, Runnable requireActive) throws IOException {
        requireActive.run();
        var plan = attempt.plan();
        var group = attempt.group();
        byte[] wire = decodeReference(group.inputReference());
        if (!Sha256Digests.equalSha256(group.inputInventorySha256(), Sha256Digests.sha256Hex(wire))) {
            throw new IllegalStateException("Paimon compaction group metadata digest mismatch");
        }
        requireIdentity(plan, table);
        var snapshot = requireSnapshotMatching(plan, table);
        if (algorithm == PaimonCompactionPlanAlgorithm.FIXED_SEQUENCE) {
            var selected = planPage(issuedCursor(plan, group.ordinal()), table, snapshot, requireActive);
            if (selected.groups().isEmpty() || !selected.groups().get(0).equals(group)) {
                throw new IOException("Paimon fixed sequence stage differs from its original plan");
            }
        }
        var inputs = decodeInputs(snapshot, wire, group.inputInventorySha256());
        requireGroupScope(table, group, inputs);
        var expected = inputs.files().stream()
                .map(file -> buildDataFile(table, inputs.partition(), inputs.bucket(), inputs.totalBuckets(), file))
                .toList();
        String commitUser = table.coreOptions().createCommitUser()
                + "_compact_" + plan.run().runId();
        return new PaimonAppendCompactionStage(table, snapshot, expected, inputs.partition(),
                inputs.files(), commitUser, spill.resolve(attempt.attemptId().toString()), budget, algorithm);
    }

    private FileStoreTable readTable() {
        var table = tableSupplier.get();
        if (table == null) throw new IllegalStateException("Paimon table supplier returned null");
        return table;
    }

    private TableIdentity liveIdentity(FileStoreTable table) {
        if (retained != null) {
            var root = retained.publication().root();
            if (!root.scope().tableRoot().equals(table.location().toString())
                    || root.schemaId() != table.schema().id()
                    || !root.schemaFingerprint().equals(PaimonTableIdentity.schemaFingerprint(table.schema()))) {
                throw new IllegalStateException("Paimon retained planner differs from the admitted SDK table");
            }
            return new TableIdentity(FORMAT, root.tableUuid().toString(), root.scope().tableRoot(),
                    root.schemaFingerprint());
        }
        return new TableIdentity(FORMAT, table.uuid(), table.location().toString(),
                PaimonTableIdentity.schemaFingerprint(table.schema()));
    }

    private static void requireMatchingIdentity(TableIdentity admittedTable, TableIdentity identity) {
        if (!identity.format().equals(FORMAT) || !identity.hasFormatUuid() || !identity.equals(admittedTable)) {
            throw new IllegalArgumentException("Paimon maintenance table identity does not match the admission");
        }
    }

    private static void requireMatchingVersion(ConnectorMaintenanceRun run, TableVersionToken source) {
        if (!source.token().equals(run.versionBefore())) {
            throw new IllegalArgumentException("Paimon table version differs from the admitted run");
        }
    }

    private void requireIdentity(CompactionPlan plan, FileStoreTable table) {
        requireRun(plan.run());
        var identity = liveIdentity(table);
        if (!identity.equals(plan.table())) {
            throw new IllegalStateException("Paimon table identity differs from the admitted plan");
        }
    }

    private static Snapshot requireSnapshot(FileStoreTable table) {
        var snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null) {
            throw new IllegalStateException("Paimon table has no current snapshot");
        }
        return snapshot;
    }

    private void requireRun(ConnectorMaintenanceRun run) {
        if (retained != null && !retained.run().equals(run)) {
            throw new IllegalArgumentException("Paimon retained compaction belongs to another admitted run");
        }
    }

    private TableVersionToken sourceVersion(FileStoreTable table, Snapshot snapshot) {
        if (retained == null) return PaimonReadBinder.version(table, snapshot);
        var accepted = retained.publication();
        if (snapshot.id() != accepted.snapshot() || snapshot.schemaId() != accepted.root().schemaId()) {
            throw new IllegalStateException("Paimon retained SDK snapshot differs from the admitted publication");
        }
        return PaimonCompactionAuthority.version(accepted);
    }

    private Snapshot requireSnapshotMatching(CompactionPlan plan, FileStoreTable table) {
        var snapshot = requireSnapshot(table);
        if (!sourceVersion(table, snapshot).equals(plan.source())
                || !planFingerprint(table, liveIdentity(table), snapshot, plan.budget()).equals(plan.fingerprint())) {
            throw new IllegalStateException("Paimon table version differs from the admitted plan");
        }
        return snapshot;
    }

    /**
     * Reuses one completely reconciled SDK inventory within its original retained
     * session. The enclosing session serializes visits and owns the immutable
     * snapshot plus FileIO. Each caller still checks that snapshot and its live
     * fence before and after using any page. Never share this across session reopen.
     */
    private PlannedGroups originalGroups(
            FileStoreTable table, Snapshot snapshot, CompactionPlan.Budget spiBudget, Runnable checkpoint) {
        if (retained == null) {
            return planSdkGroups(table, snapshot, spiBudget, checkpoint);
        }
        if (retainedGroups == null) {
            // The existing SDK planner enforces its finite metadata, manifest
            // and file-count budgets before returning the immutable cohort.
            var complete = planSdkGroups(table, snapshot, spiBudget, checkpoint);
            checkpoint.run();
            retainedGroups = complete;
        }
        return retainedGroups;
    }

    boolean fixedPrimaryKey() { return fixedPrimaryKey; }

    PaimonManifestClosure.FixedPrimaryKeySelection fixedSelection(FileStoreTable table, Snapshot parent,
            CompactionPlan.Budget spiBudget, Runnable checkpoint) {
        if (!fixedPrimaryKey) throw new IllegalStateException("Expected the original fixed primary-key planner");
        return originalGroups(table, parent, spiBudget, checkpoint).fixedKey().orElseThrow();
    }

    /** Releases only invocation-local metadata when its retained session closes. */
    void releaseOriginalGroups() {
        retainedGroups = null;
        retainedPage = null;
    }

    private PlannedGroups planSdkGroups(
            FileStoreTable table, Snapshot snapshot, CompactionPlan.Budget spiBudget, Runnable checkpoint) {
        if (fixedPrimaryKey) {
            try {
                var planned = PaimonFixedPrimaryKeyCompaction.plan(table, snapshot, checkpoint);
                return new PlannedGroups(planned.groups(), Optional.of(planned.inventory()));
            } catch (IOException failure) {
                throw new UncheckedIOException("Cannot reconstruct original Paimon fixed primary-key group", failure);
            }
        }
        if (!table.primaryKeys().isEmpty()) {
            throw new UnsupportedOperationException("Paimon primary-key compaction requires its merge-effect proof");
        }
        return new PlannedGroups(PaimonOrdinaryAppendCompactionPlan.plan(
                table, snapshot, algorithm, spiBudget, budget, checkpoint), Optional.empty());
    }

    static PaimonManifestClosure.DataFile buildDataFile(FileStoreTable table,
            BinaryRow partition, int bucket, int totalBuckets, DataFileMeta file) {
        var layout = table.store().pathFactory().createDataFilePathFactory(partition, bucket);
        if (layout.isExternalPath()) {
            throw new IllegalStateException("Paimon compaction does not own an external file layout");
        }
        var members = file.collectFiles(layout);
        if (members.isEmpty() || !members.get(0).equals(layout.toPath(file))) {
            throw new IllegalStateException("Paimon compaction file lacks its aligned primary path");
        }
        var aligned = new ArrayList<CatalogObjectMembership.Required>(members.size());
        for (int i = 0; i < members.size(); i++) {
            var path = members.get(i);
            if (!PaimonManifestClosure.localPath(table, path)) {
                throw new IllegalStateException("Paimon compaction file differs from its original table root");
            }
            aligned.add(new CatalogObjectMembership.Required(path.toString(),
                    i == 0 ? file.fileSize() : -1));
        }
        var entry = ManifestEntry.create(FileKind.ADD, partition, bucket, totalBuckets, file);
        String primary = members.get(0).toString();
        return new PaimonManifestClosure.DataFile(primary, file.fileSize(), file.rowCount(),
                file.schemaId(), partition, bucket, totalBuckets,
                PaimonManifestClosure.physicalFingerprint(entry), aligned);
    }

    private static PaimonManifestClosure.DataFile describeOrUncheck(FileStoreTable table,
            PaimonCompactionInputGroup group, DataFileMeta file) {
        try {
            return buildDataFile(table, group.partition(), group.bucket(), group.totalBuckets(), file);
        } catch (RuntimeException failure) {
            if (failure.getCause() instanceof IOException io) {
                throw new UncheckedIOException(io);
            }
            throw failure;
        }
    }

    private boolean planGroups(FileStoreTable table, Snapshot snapshot, PlannedGroups planned,
            CompactionPlanPage.Cursor cursor, List<CompactionPlan.Group> collected, Runnable checkpoint) {
        var tasks = planned.groups();
        var plan = cursor.plan();
        var spiBudget = plan.budget();
        if (cursor.ordinal() >= tasks.size()) return false;
        String layout = layoutFingerprint(table);
        // The validated provider cursor and encoded group references are ASCII.
        // Include the actual incoming AND outgoing continuation bytes; leaving
        // either out can turn an otherwise valid first group into an unusable page.
        long used = cursor.token().map(String::length).orElse(0);
        for (int i = Math.toIntExact(cursor.ordinal()); i < tasks.size(); i++) {
            if (collected.size() >= spiBudget.maxGroupsPerPage()) return true;
            var group = toSpiGroup(i, table, snapshot, tasks.get(i), planned.fixedKey(), layout, checkpoint);
            int referenceBytes = group.inputReference().length();
            int nextTokenBytes = i + 1 < tasks.size() ? continuationToken(plan.fingerprint(), i + 1L).length() : 0;
            if (used + referenceBytes + nextTokenBytes > spiBudget.maxReferenceBytesPerPage()) {
                if (collected.isEmpty()) {
                    throw new IllegalArgumentException(
                            "One Paimon compaction group and its cursors exceed the page budget");
                }
                return true;
            }
            collected.add(group);
            used += referenceBytes;
        }
        return false;
    }

    private CompactionPlan.Group toSpiGroup(long ordinal, FileStoreTable table, Snapshot snapshot,
            PaimonCompactionInputGroup task, Optional<PaimonManifestClosure.FixedPrimaryKeySelection> fixed,
            String layoutFingerprint, Runnable checkpoint) {
        var partition = task.partition();
        var files = task.files();
        var expected = files.stream()
                .map(file -> describeOrUncheck(table, task, file))
                .toList();
        try {
            var encoded = fixed.isPresent()
                    ? PaimonCompactionGroupCodec.encodeFixedPrimaryKey(table, snapshot, fixed.orElseThrow(),
                            task.bucket(), checkpoint)
                    : PaimonCompactionGroupCodec.encode(table, snapshot, expected, partition,
                            task.bucket(), task.totalBuckets(), files);
            String reference = Base64.getEncoder().encodeToString(encoded.bytes());
            var scope = scope(layoutFingerprint, partition, task.bucket(), task.totalBuckets());
            // Keep the primary file count for publication metrics, but charge
            // the complete physical input bytes, including aligned file indexes.
            long inputBytes = plannedInput(table, expected, checkpoint).bytes();
            long workingSet = Math.max(inputBytes,
                    Math.multiplyExact((long) expected.size(), table.coreOptions().targetFileSize(false)));
            return new CompactionPlan.Group(ordinal, scope, encoded.sha256(),
                    reference, expected.size(), inputBytes, workingSet);
        } catch (IOException failure) {
            throw new UncheckedIOException("Paimon compaction group encoding failed", failure);
        }
    }

    private PaimonCompactionGroupBudget.Inventory plannedInput(FileStoreTable table,
            List<PaimonManifestClosure.DataFile> files, Runnable checkpoint) throws IOException {
        if (retained == null) {
            return budget.planInput(table.fileIO(), files, checkpoint);
        }
        if (!(table.fileIO() instanceof PaimonSharedObjectFileIO exact)) {
            throw new IllegalStateException("Paimon retained planning requires original immutable FileIO");
        }
        return budget.planInput(exact.retainedInventory(), files, checkpoint);
    }

    private static CompactionPlan.Scope scope(String layout, BinaryRow partition, int bucket, int totalBuckets) {
        return new CompactionPlan.Scope(layout, partitionFingerprint(partition),
                totalBuckets == -1 ? OptionalInt.empty() : OptionalInt.of(bucket));
    }

    private static void requireGroupScope(FileStoreTable table, CompactionPlan.Group group,
            PaimonCompactionGroupCodec.Inputs inputs) {
        if (!group.scope().equals(scope(layoutFingerprint(table), inputs.partition(),
                inputs.bucket(), inputs.totalBuckets()))) {
            throw new IllegalArgumentException(
                    "Paimon compaction group differs from its original partition and bucket");
        }
    }

    private static PaimonCompactionGroupCodec.Inputs decodeInputs(Snapshot snapshot,
            byte[] wire, String expectedSha256) {
        try {
            return PaimonCompactionGroupCodec.decodeMetadata(snapshot, wire, expectedSha256);
        } catch (IOException failure) {
            throw new UncheckedIOException("Paimon compaction group metadata decode failed", failure);
        }
    }

    private static String layoutFingerprint(FileStoreTable table) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            "pangrova-paimon-compaction-layout-v1",
            Long.toString(table.schema().id()),
            String.join(",", table.partitionKeys())
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        if (table.bucketMode() == BucketMode.HASH_FIXED) {
            Sha256Digests.updateUtf8Frame(digest, "fixed-hash-bucket-layout-v1");
            Sha256Digests.updateUtf8Frame(digest, Integer.toString(table.coreOptions().bucket()));
            Sha256Digests.updateUtf8Frame(digest, PaimonTableIdentity.schemaFingerprint(table.schema()));
            Sha256Digests.updateUtf8Frame(digest, table.schema().options().getOrDefault("bucket-key", ""));
            Sha256Digests.updateUtf8Frame(digest, table.coreOptions().bucketFunctionType().toString());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static String partitionFingerprint(BinaryRow partition) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-paimon-compaction-partition-v1");
        digest.update(partition.toBytes());
        return HexFormat.of().formatHex(digest.digest());
    }

    private String planFingerprint(FileStoreTable table, TableIdentity identity, Snapshot snapshot,
            CompactionPlan.Budget spiBudget) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            algorithm.domain(), identity.formatTableUuid(), identity.location(),
            identity.schemaFingerprint(), Long.toString(snapshot.id()),
            Long.toString(snapshot.schemaId())
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        if (algorithm == PaimonCompactionPlanAlgorithm.FIXED_SEQUENCE) {
            // Unlike complete v2 grouping, this selection uses the admitted budget.
            // Bind every relevant field so reopening never reinterprets its ordinals.
            for (long part : new long[] {table.coreOptions().targetFileSize(false),
                    table.coreOptions().compactionFileSize(false), table.coreOptions().compactionFileNumLimit(),
                    budget.maxInputObjects(), budget.maxInputBytes(), budget.maxOutputObjects(),
                    budget.maxOutputBytes(), spiBudget.maxGroupsPerPage(), spiBudget.maxReferenceBytesPerPage(),
                    spiBudget.maxInputFilesPerGroup(), spiBudget.maxInputBytesPerGroup(),
                    spiBudget.maxWorkingSetBytesPerGroup(), spiBudget.maxOutputFilesPerGroup(),
                    spiBudget.maxOutputBytesPerGroup()}) {
                Sha256Digests.updateUtf8Frame(digest, Long.toString(part));
            }
        }
        if (retained != null) {
            Sha256Digests.updateUtf8Frame(digest, retained.fingerprint());
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    /** The host-issued Worker page ordinal has already been bound to the exact durable task. */
    static CompactionPlanPage.Cursor issuedCursor(CompactionPlan plan, long ordinal) {
        return ordinal == 0 ? CompactionPlanPage.Cursor.start(plan)
                : new CompactionPlanPage.Cursor(plan, ordinal,
                        Optional.of(continuationToken(plan.fingerprint(), ordinal)));
    }

    private static String continuationToken(String planFingerprint, long nextOrdinal) {
        var digest = Sha256Digests.sha256();
        for (String part : new String[] {
            "pangrova-paimon-compaction-cursor-v1", planFingerprint, Long.toString(nextOrdinal)
        }) {
            Sha256Digests.updateUtf8Frame(digest, part);
        }
        return Long.toString(nextOrdinal) + TOKEN_SEP + HexFormat.of().formatHex(digest.digest());
    }

    private static byte[] decodeReference(String reference) {
        if (reference == null || reference.isBlank()) {
            throw new IllegalArgumentException("Paimon compaction group reference is absent");
        }
        try {
            return Base64.getDecoder().decode(reference);
        } catch (IllegalArgumentException failure) {
            throw new IllegalArgumentException("Paimon compaction group reference is not valid Base64", failure);
        }
    }

    @Override
    public CompactionMaintenance.Publication publish(CompactionPlan plan,
            CompactionMaintenance.SettlementSource settlements, Runnable requireAuthority) {
        requireAuthority.run();
        // SDK stage messages alone do not establish a durable Worker receipt, provider
        // output adoption, physical drain, or an accepted retained catalog successor.
        throw new UnsupportedOperationException(
                "Paimon retained publication requires durable Worker receipts and drain evidence");
    }

    private static String receiptDigest(String reference) {
        return Sha256Digests.sha256Hex(reference.getBytes(StandardCharsets.UTF_8));
    }

    static CompactionStage.Receipt receiptFor(CompactionStage.Attempt attempt,
            PaimonAppendCompactionStage.Result result) {
        if (result.input().bytes() != attempt.group().inputBytes()) {
            throw new IllegalStateException("Paimon actual stage input differs from the original planned bytes");
        }
        var message = result.message();
        String receiptReference = message.mow().isPresent()
                ? PaimonMowStageReceipt.encode(message)
                : Base64.getEncoder().encodeToString(message.wire());
        String outputInventorySha256 = receiptDigest(receiptReference);
        long outputBytes = result.output().bytes();
        return new CompactionStage.Receipt(attempt.identity(), outputInventorySha256,
                receiptReference,
                message.mow().isPresent() ? result.output().physicalObjects() : message.produced().size(),
                outputBytes);
    }
}
