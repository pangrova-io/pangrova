package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.compaction.CompactionPlan;
import org.pangrova.connector.api.compaction.CompactionPlanPage;
import org.pangrova.connector.api.compaction.CompactionStage;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonCompactionAuthority;
import org.pangrova.protocol.catalog.PaimonLookupMorCompactionReference;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.OptionalInt;
import java.util.TreeSet;

/** Exact page and receipt handling for an already qualified LOOKUP maintenance owner. */
final class PaimonRetainedLookupMorMaintenance {
    private final PaimonCompactionAuthority.Admission admission;
    private final FileStoreTable table;
    private final Snapshot parent;
    private final PaimonSnapshotCommitPolicy.VerifiedLookupMor original;
    private final PaimonCompactionGroupBudget physical;
    private CompactionPlan plan;
    private List<CompactionPlan.Group> groups;

    PaimonRetainedLookupMorMaintenance(PaimonCompactionAuthority.Admission admission, FileStoreTable table,
            Snapshot parent, PaimonSnapshotCommitPolicy.VerifiedLookupMor original,
            PaimonCompactionGroupBudget physical) throws IOException {
        original.selected().requireOriginal(table, parent);
        if (!admission.publication().equals(original.publication())) {
            throw new IOException("LOOKUP maintenance differs from the original admitted publication");
        }
        this.admission = admission;
        this.table = table;
        this.parent = parent;
        this.original = original;
        this.physical = physical;
    }

    CompactionPlan plan(TableIdentity identity, CompactionPlan.Budget limits, Runnable active) throws IOException {
        active.run();
        var root = original.publication().root();
        var expected = new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
        if (!identity.equals(expected)) throw new IOException("LOOKUP page has another original table");
        var proposed = new CompactionPlan(admission.run(), expected, PaimonCompactionAuthority.version(
                original.publication()), Sha256Digests.sha256Hex("paimon-lookup-mor-v1:" + admission.fingerprint()),
                limits);
        if (plan != null && !plan.equals(proposed)) throw new IOException("Original LOOKUP compaction plan changed");
        if (plan == null) {
            groups = planGroups(limits, active);
            plan = proposed;
        }
        return plan;
    }

    private List<CompactionPlan.Group> planGroups(CompactionPlan.Budget limits, Runnable active) throws IOException {
        String schema = original.publication().root().schemaFingerprint();
        String layout = Sha256Digests.sha256Hex("paimon-lookup-mor-layout-v1:" + schema + ":"
                + table.coreOptions().bucket());
        String partition = Sha256Digests.sha256Hex(BinaryRow.EMPTY_ROW.toBytes());
        var result = new ArrayList<CompactionPlan.Group>();
        var data = original.selected().data();
        for (int bucket : new TreeSet<>(data.buckets().keySet())) {
            active.run();
            var files = data.bucketFiles(bucket);
            if (files.size() == 1 && data.vectors().get(files.get(0).uri()) == null
                    && data.sdkFiles().get(files.get(0).uri()).level() > 0) continue;
            var reference = reference(bucket, active);
            long working = Math.max(reference.bytes(), Math.multiplyExact((long) reference.dataFiles(),
                    table.coreOptions().targetFileSize(false)));
            if (reference.dataFiles() > limits.maxInputFilesPerGroup()
                    || reference.bytes() > limits.maxInputBytesPerGroup()
                    || working > limits.maxWorkingSetBytesPerGroup()) {
                throw new IOException("LOOKUP complete bucket exceeds its original admitted resources");
            }
            result.add(new CompactionPlan.Group(result.size(),
                    new CompactionPlan.Scope(layout, partition, OptionalInt.of(bucket)),
                    reference.digest(), reference.wire(), reference.dataFiles(), reference.bytes(), working));
        }
        return List.copyOf(result);
    }

    CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable active) throws IOException {
        var admitted = plan(cursor.plan().table(), cursor.plan().budget(), active);
        if (!admitted.equals(cursor.plan())
                || !cursor.equals(PaimonCompactionMaintenance.issuedCursor(admitted, cursor.ordinal()))
                || cursor.ordinal() > groups.size()) throw new IOException("LOOKUP cursor differs from original plan");
        return PaimonCompactionPageWindow.page(cursor, groups.size(), ordinal -> {
            active.run();
            return groups.get(ordinal);
        }, active);
    }

    List<CatalogObjectMembership.ExactReceipt> retainedInputs(CompactionPlanPage page, CompactionPlan.Group issued,
            Runnable active) throws IOException {
        requirePage(page, active);
        if (!page.groups().contains(issued)) throw new IOException("LOOKUP group differs from the original page");
        var scope = original.publication().root().scope();
        var selected = requireGroup(issued, active);
        var result = new ArrayList<CatalogObjectMembership.ExactReceipt>();
        for (var object : selected.inputs()) {
            active.run();
            var member = original.inventory().findMember(object.uri()).orElseThrow();
            var receipt = new CatalogObjectMembership.ExactReceipt(object.uri(), member.revision(), member.sha256());
            receipt.toMembershipReceipt(scope);
            result.add(receipt);
        }
        return List.copyOf(result);
    }

    PaimonAppendCompactionStage openStage(FileStoreTable staged, CompactionStage.Attempt attempt, Path spill,
            long maxRowBytes, Runnable active) throws IOException {
        var admitted = plan(attempt.plan().table(), attempt.plan().budget(), active);
        if (!admitted.equals(attempt.plan())) {
            throw new IOException("LOOKUP Worker re-opened a different original plan");
        }
        var group = requireGroup(attempt.group(), active);
        return PaimonAppendCompactionStage.lookupMor(staged, parent, original.selected(), group.bucket(),
                admission.fingerprint(), spill, physical, maxRowBytes, active);
    }

    List<PaimonCompactionStageMessage.Verified> verifyStagedPage(FileStoreTable staged, CompactionPlanPage page,
            List<CompactionStage.Attempt> attempts, List<CompactionStage.Receipt> receipts, Runnable active)
            throws IOException {
        requirePage(page, active);
        var ordered = page.verifyStaged(attempts, receipts);
        var result = new ArrayList<PaimonCompactionStageMessage.Verified>();
        var seen = new HashSet<String>();
        for (int i = 0; i < ordered.size(); i++) {
            active.run();
            var receipt = ordered.get(i);
            var group = requireGroup(page.groups().get(i), active);
            var wire = receipt.receiptReference();
            if (wire.length() > page.cursor().plan().budget().maxReferenceBytesPerGroup()
                    || !Sha256Digests.equalSha256(receipt.outputInventorySha256(), Sha256Digests.sha256Hex(wire))) {
                throw new IOException("LOOKUP receipt differs from its original bounded SDK wire");
            }
            byte[] supplied = Base64.getDecoder().decode(wire);
            var decoded = PaimonCommitMessageCodec.decode(supplied);
            if (!(decoded instanceof CommitMessageImpl sdk)) {
                throw new IOException("LOOKUP receipt does not contain its canonical SDK effect");
            }
            byte[] canonical = PaimonCommitMessageCodec.encode(sdk);
            if (!wire.equals(Base64.getEncoder().encodeToString(canonical))) {
                throw new IOException("LOOKUP receipt differs from its canonical SDK effect");
            }
            var effect = PaimonLookupMorCompactionEffect.verify(staged, parent, original.selected(), group, sdk,
                    physical.maxOutputObjects(), physical.maxOutputBytes(), active);
            var outputs = new ArrayList<>(effect.data());
            outputs.addAll(effect.changelog());
            outputs.addAll(effect.indexes());
            var measured = physical.measureMowOutput(staged.fileIO(), outputs, active);
            if (receipt.outputFiles() != measured.physicalObjects() || receipt.outputBytes() != measured.bytes()) {
                throw new IOException("LOOKUP receipt differs from the independently reopened output inventory");
            }
            for (var object : outputs) {
                if (!seen.add(object.uri())) throw new IOException("LOOKUP settled buckets share an output");
            }
            var before = original.selected().data().bucketFiles(group.bucket());
            var after = new ArrayList<PaimonManifestClosure.DataFile>();
            for (var file : sdk.compactIncrement().compactAfter()) {
                active.run();
                after.add(PaimonCompactionMaintenance.buildDataFile(
                        staged, BinaryRow.EMPTY_ROW, group.bucket(), staged.coreOptions().bucket(), file));
            }
            result.add(new PaimonCompactionStageMessage.Verified(sdk, canonical.length,
                    Sha256Digests.sha256Hex(canonical), new PaimonCompactionStageMessage.FileEffect(before, after)));
        }
        return List.copyOf(result);
    }

    private void requirePage(CompactionPlanPage page, Runnable active) throws IOException {
        if (!page.equals(nextPage(page.cursor(), active))) throw new IOException("LOOKUP changed its original page");
    }

    private PaimonLookupMorCompactionInputs.Group requireGroup(CompactionPlan.Group issued, Runnable active)
            throws IOException {
        var reference = PaimonLookupMorCompactionReference.fromOriginalGroup(issued)
                .orElseThrow(() -> new IOException("Expected the original LOOKUP complete bucket"));
        if (!reference.equals(reference(reference.bucket(), active))) {
            throw new IOException("LOOKUP group changed its original immutable provider versions");
        }
        return PaimonLookupMorCompactionInputs.group(table, parent, original.selected(), reference.bucket(),
                physical.maxInputObjects(), physical.maxInputBytes(), active);
    }

    private PaimonLookupMorCompactionReference reference(int bucket, Runnable active) throws IOException {
        return PaimonLookupMorCompactionInputs.seal(table, parent, original.selected(), original.publication(),
                original.inventory(), bucket, physical.maxInputObjects(), physical.maxInputBytes(), active);
    }

    PaimonSnapshotCommitPolicy.VerifiedLookupMor original() { return original; }
    void releasePlan() {
        groups = null;
        plan = null;
    }
}
