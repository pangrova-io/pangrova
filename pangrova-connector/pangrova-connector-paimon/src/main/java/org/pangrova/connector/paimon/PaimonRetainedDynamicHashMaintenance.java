package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalInt;

/** Shared exact dynamic-bucket planning, Worker opening and durable receipt interpretation. */
final class PaimonRetainedDynamicHashMaintenance {
    private final PaimonCompactionAuthority.Admission admission;
    private final FileStoreTable table;
    private final Snapshot parent;
    private final PaimonSnapshotCommitPolicy.VerifiedDynamicHash original;
    private final PaimonCompactionGroupBudget budget;
    private CompactionPlan plan;
    private List<PaimonCompactionInputGroup> groups;
    private CompactionPlanPage selectedPage;

    PaimonRetainedDynamicHashMaintenance(PaimonCompactionAuthority.Admission admission, FileStoreTable table,
            Snapshot parent, PaimonSnapshotCommitPolicy.VerifiedDynamicHash original,
            PaimonCompactionGroupBudget budget) throws IOException {
        if (!admission.publication().equals(original.publication()) || original.selected().snapshotId() != parent.id()
                || !original.selected().snapshotUuid().equals(parent.uuid())
                || !original.selected().tableRoot().equals(table.location().toString())) {
            throw new IOException("Dynamic Paimon maintenance differs from its original accepted SDK source");
        }
        this.admission = admission;
        this.table = table;
        this.parent = parent;
        this.original = original;
        this.budget = budget;
    }

    CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity identity, CompactionPlan.Budget limits,
            Runnable active) throws IOException {
        active.run();
        var root = admission.publication().root();
        var expected = new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
        if (!run.equals(admission.run()) || !expected.equals(identity)) {
            throw new IOException("Dynamic Paimon plan differs from its original retained owner");
        }
        var digest = Sha256Digests.sha256();
        for (var field : new String[] {"pangrova-paimon-dynamic-hash-compaction-v1", admission.fingerprint(),
                parent.uuid(), Integer.toString(budget.maxInputObjects()), Long.toString(budget.maxInputBytes())}) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        var proposed = new CompactionPlan(run, identity, PaimonCompactionAuthority.version(admission.publication()),
                java.util.HexFormat.of().formatHex(digest.digest()), limits);
        if (plan != null && !plan.equals(proposed)) throw new IOException("Original dynamic Paimon plan changed");
        if (plan == null) {
            var prepared = PaimonDynamicHashBucketGroups.plan(table, parent, original.selected(), maxObjects(),
                    readLimit(limits), active);
            active.run();
            groups = prepared;
            plan = proposed;
        }
        return plan;
    }

    CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable active) throws IOException {
        var admitted = plan(cursor.plan().run(), cursor.plan().table(), cursor.plan().budget(), active);
        if (!admitted.equals(cursor.plan()) || !cursor.equals(PaimonCompactionPageWindow.cursor(admitted,
                cursor.ordinal()))) {
            throw new IOException("Dynamic Paimon cursor differs from the original plan");
        }
        if (selectedPage != null && selectedPage.cursor().equals(cursor)) {
            active.run();
            return selectedPage;
        }
        selectedPage = null;
        try {
            selectedPage = PaimonCompactionPageWindow.page(cursor, groups.size(), ordinal -> {
                try {
                    return planGroup(ordinal, groups.get(ordinal), admitted.budget(), active);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }, active);
            return selectedPage;
        } catch (UncheckedIOException failure) {
            throw failure.getCause();
        }
    }

    private CompactionPlan.Group planGroup(long ordinal, PaimonCompactionInputGroup group,
            CompactionPlan.Budget limits, Runnable active) throws IOException {
        long bytes = 0;
        for (var file : original.selected().dataByBucket().get(group.bucket())) {
            active.run();
            bytes = Math.addExact(bytes, file.bytes());
        }
        for (var index : original.selected().bucketIndexes().get(group.bucket())) {
            active.run();
            bytes = Math.addExact(bytes, index.expectedBytes());
        }
        long working = Math.max(bytes, Math.multiplyExact((long) group.files().size(),
                table.coreOptions().targetFileSize(false)));
        if (group.files().size() > limits.maxInputFilesPerGroup() || bytes > readLimit(limits)
                || working > limits.maxWorkingSetBytesPerGroup()) {
            throw new IOException("Dynamic Paimon complete bucket exceeds its admitted resources");
        }
        String layout = Sha256Digests.sha256Hex("pangrova-dynamic-hash-layout-v1:" + plan.fingerprint());
        String partition = Sha256Digests.sha256Hex(BinaryRow.EMPTY_ROW.toBytes());
        var encoded = PaimonCompactionGroupCodec.encodeDynamicHash(parent, group);
        return new CompactionPlan.Group(ordinal, new CompactionPlan.Scope(layout, partition,
                OptionalInt.of(group.bucket())), encoded.sha256(), Base64.getEncoder().encodeToString(encoded.bytes()),
                group.files().size(), bytes, working);
    }

    List<CatalogObjectMembership.ExactReceipt> retainedInputs(CompactionPlanPage page, CompactionPlan.Group issued,
            Runnable active) throws IOException {
        if (!page.equals(nextPage(page.cursor(), active)) || !page.groups().contains(issued)) {
            throw new IOException("Dynamic Paimon input differs from its original sealed page");
        }
        var expected = PaimonDynamicHashBucketGroups.retainedGroup(table, parent, original,
                issued.scope().bucket().orElseThrow(), maxObjects(), readLimit(plan.budget()), active);
        if (!issued.inputInventorySha256().equals(expected.encoded().sha256())
                || issued.inputBytes() != expected.inputBytes()
                || !issued.inputReference().equals(Base64.getEncoder().encodeToString(expected.encoded().bytes()))) {
            throw new IOException("Dynamic Paimon grant differs from the serialized original plan");
        }
        return expected.members();
    }

    PaimonAppendCompactionStage openStage(FileStoreTable staged, CompactionPlanPage page,
            CompactionStage.Attempt attempt, Path spill, long rowBound, Runnable active) throws IOException {
        if (!attempt.plan().equals(page.cursor().plan()) || !page.groups().contains(attempt.group())
                || !page.equals(nextPage(page.cursor(), active))) {
            throw new IOException("Dynamic Paimon Worker attempt differs from the original page");
        }
        var group = attempt.group();
        return PaimonAppendCompactionStage.dynamicHash(staged, parent, original.selected(),
                wire(group.inputReference()), group.inputInventorySha256(), admission.fingerprint(), spill, budget,
                rowBound, active);
    }

    List<PaimonCompactionStageMessage.Verified> verifyStagedPage(FileStoreTable staged, CompactionPlanPage page,
            List<CompactionStage.Attempt> attempts, List<CompactionStage.Receipt> receipts,
            Runnable active) throws IOException {
        if (!page.equals(nextPage(page.cursor(), active))) {
            throw new IOException("Dynamic Paimon settled page differs from its original exact SDK plan");
        }
        var ordered = page.verifyStaged(attempts, receipts);
        var verified = new ArrayList<PaimonCompactionStageMessage.Verified>();
        var outputs = new HashSet<String>();
        for (int i = 0; i < ordered.size(); i++) {
            active.run();
            var receipt = ordered.get(i);
            var issued = page.groups().get(i);
            if (!Sha256Digests.equalSha256(receipt.outputInventorySha256(),
                    Sha256Digests.sha256Hex(receipt.receiptReference()))) {
                throw new IOException("Dynamic Paimon receipt differs from its original settled wire");
            }
            var group = PaimonCompactionGroupCodec.decodeDynamicHash(table, parent, original.selected(),
                    wire(issued.inputReference()), issued.inputInventorySha256(),
                    maxObjects(), readLimit(plan.budget()), active);
            var effect = PaimonCompactionStageMessage.decodeDynamicHash(staged, parent, original.selected(),
                    group, wire(receipt.receiptReference()), active);
            var actual = budget.measureOutput(staged.fileIO(), effect.effect().produced(), active);
            if (receipt.outputFiles() != effect.effect().produced().size() || receipt.outputBytes() != actual.bytes()) {
                throw new IOException("Dynamic Paimon settled output differs from reopened physical objects");
            }
            for (var file : effect.effect().produced()) {
                if (!outputs.add(file.uri())) throw new IOException("Dynamic Paimon settled groups share an output");
            }
            verified.add(effect);
        }
        active.run();
        return List.copyOf(verified);
    }

    void releasePlan() {
        selectedPage = null;
        groups = null;
        plan = null;
    }

    PaimonSnapshotCommitPolicy.VerifiedDynamicHash original() { return original; }

    private int maxObjects() {
        return Math.min(budget.maxInputObjects(), PaimonCompactionStageMessage.MAX_FILES);
    }

    private long readLimit(CompactionPlan.Budget limits) {
        return Math.min(budget.maxInputBytes(), limits.maxInputBytesPerGroup());
    }

    private static byte[] wire(String reference) throws IOException {
        try {
            byte[] decoded = Base64.getDecoder().decode(reference);
            if (!Base64.getEncoder().encodeToString(decoded).equals(reference)) {
                throw new IOException("Dynamic Paimon reference is not canonical Base64");
            }
            return decoded;
        } catch (IllegalArgumentException failure) {
            throw new IOException("Invalid dynamic Paimon group or receipt reference", failure);
        }
    }
}
