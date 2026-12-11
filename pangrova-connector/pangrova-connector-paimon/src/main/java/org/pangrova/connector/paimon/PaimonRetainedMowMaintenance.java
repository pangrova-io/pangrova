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
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalInt;
import java.util.TreeSet;

/** Exact original MOW maintenance planner and independent completed-stage verification. */
final class PaimonRetainedMowMaintenance {
    private final PaimonCompactionAuthority.Admission admission;
    private final FileStoreTable table;
    private final Snapshot snapshot;
    private final PaimonManifestClosure.MowSelection original;
    private final PaimonRetainedObjects retained;
    private final PaimonCompactionGroupBudget budget;
    private CompactionPlan plan;
    private List<CompactionPlan.Group> groups;

    PaimonRetainedMowMaintenance(PaimonCompactionAuthority.Admission admission, FileStoreTable table,
            Snapshot snapshot, PaimonManifestClosure.MowSelection original, PaimonRetainedObjects retained,
            PaimonCompactionGroupBudget budget) throws IOException {
        original.requireOriginal(table, snapshot);
        retained.requireScope(admission.publication().root().scope());
        if (admission.publication().snapshot() != snapshot.id() || !PaimonRetainedMowScan.supports(table)) {
            throw new IOException("MOW maintenance differs from its original accepted SDK source");
        }
        this.admission = admission;
        this.table = table;
        this.snapshot = snapshot;
        this.original = original;
        this.retained = retained;
        this.budget = budget;
    }

    CompactionPlan plan(ConnectorMaintenanceRun run, TableIdentity identity, CompactionPlan.Budget limits,
            Runnable active) throws IOException {
        active.run();
        var root = admission.publication().root();
        var expected = new TableIdentity("PAIMON", root.tableUuid().toString(), root.scope().tableRoot(),
                root.schemaFingerprint());
        if (!run.equals(admission.run()) || !expected.equals(identity)) {
            throw new IOException("MOW maintenance plan differs from its original retained owner");
        }
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "pangrova-paimon-mow-complete-compaction-v1");
        Sha256Digests.updateUtf8Frame(digest, admission.fingerprint());
        var proposed = new CompactionPlan(run, identity, PaimonCompactionAuthority.version(admission.publication()),
                HexFormat.of().formatHex(digest.digest()), limits);
        if (plan != null && !plan.equals(proposed)) throw new IOException("Original MOW compaction plan changed");
        if (plan == null) {
            groups = planGroups(limits, active);
            plan = proposed;
        }
        return plan;
    }

    private List<CompactionPlan.Group> planGroups(CompactionPlan.Budget limits, Runnable active) throws IOException {
        var result = new ArrayList<CompactionPlan.Group>();
        var root = admission.publication().root();
        String layout = Sha256Digests.sha256Hex("pangrova-fixed-mow-layout-v1:" + root.schemaFingerprint()
                + ":" + table.coreOptions().bucket());
        String partition = Sha256Digests.sha256Hex(BinaryRow.EMPTY_ROW.toBytes());
        for (int bucket : new TreeSet<>(original.buckets().keySet())) {
            active.run();
            var files = original.bucketFiles(bucket);
            if (files.size() == 1 && original.indexes().get(bucket) == null
                    && original.sdkFiles().get(files.get(0).uri()).level() > 0) {
                continue; // One already visible unfiltered immutable file has no maintenance work.
            }
            var selected = group(bucket, active);
            var reference = PaimonMowCompactionGroupCodec.reference(table, snapshot, selected, retained,
                    root.scope(), active);
            long working = Math.max(reference.bytes(), Math.multiplyExact((long) reference.dataFiles(),
                    table.coreOptions().targetFileSize(false)));
            if (reference.dataFiles() > limits.maxInputFilesPerGroup()
                    || reference.bytes() > limits.maxInputBytesPerGroup()
                    || working > limits.maxWorkingSetBytesPerGroup()) {
                throw new IOException("MOW complete bucket exceeds its original admitted resources");
            }
            result.add(new CompactionPlan.Group(result.size(),
                    new CompactionPlan.Scope(layout, partition, OptionalInt.of(bucket)), reference.digest(),
                    reference.wire(), reference.dataFiles(), reference.bytes(), working));
        }
        return List.copyOf(result);
    }

    CompactionPlanPage nextPage(CompactionPlanPage.Cursor cursor, Runnable active) throws IOException {
        var admitted = plan(cursor.plan().run(), cursor.plan().table(), cursor.plan().budget(), active);
        if (!admitted.equals(cursor.plan()) || !cursor.equals(PaimonCompactionMaintenance.issuedCursor(admitted,
                cursor.ordinal())) || cursor.ordinal() > groups.size()) {
            throw new IOException("MOW compaction cursor differs from its original plan");
        }
        var page = new ArrayList<CompactionPlan.Group>();
        long bytes = 0;
        int position = Math.toIntExact(cursor.ordinal());
        while (position < groups.size() && page.size() < admitted.budget().maxGroupsPerPage()) {
            active.run();
            var group = groups.get(position);
            int encoded = group.inputReference().getBytes(StandardCharsets.UTF_8).length;
            if (encoded > admitted.budget().maxReferenceBytesPerGroup()) {
                throw new IOException("MOW group reference exceeds its original page budget");
            }
            if (encoded > admitted.budget().maxReferenceBytesPerPage() - bytes) break;
            bytes += encoded;
            page.add(group);
            position++;
        }
        if (page.isEmpty() && position < groups.size()) throw new IOException("MOW page cannot fit its original group");
        var next = position == groups.size() ? Optional.<CompactionPlanPage.Cursor>empty()
                : Optional.of(PaimonCompactionMaintenance.issuedCursor(admitted, position));
        active.run();
        return new CompactionPlanPage(cursor, page, next);
    }

    List<CatalogObjectMembership.ExactReceipt> retainedInputs(CompactionPlanPage page, CompactionPlan.Group issued,
            Runnable active) throws IOException {
        if (!page.equals(nextPage(page.cursor(), active)) || !page.groups().contains(issued)) {
            throw new IOException("MOW input differs from the original sealed page");
        }
        var group = group(issued.scope().bucket().orElseThrow(), active);
        var scope = admission.publication().root().scope();
        PaimonMowCompactionGroupCodec.require(issued,
                PaimonMowCompactionGroupCodec.reference(table, snapshot, group, retained, scope, active));
        var result = new ArrayList<CatalogObjectMembership.ExactReceipt>();
        for (var object : group.inputs()) {
            active.run();
            var member = retained.members().get(object.uri());
            if (member == null || member.revision().sizeBytes() != object.expectedBytes()) {
                throw new IOException("MOW complete group lost an original immutable member");
            }
            var receipt = new CatalogObjectMembership.ExactReceipt(object.uri(), member.revision(), member.sha256());
            receipt.toMembershipReceipt(scope);
            result.add(receipt);
        }
        return List.copyOf(result);
    }

    List<PaimonCompactionStageMessage.Verified> verifyStagedPage(FileStoreTable staged, CompactionPlanPage page,
            List<CompactionStage.Attempt> attempts, List<CompactionStage.Receipt> receipts,
            Runnable active) throws IOException {
        if (!page.equals(nextPage(page.cursor(), active))) {
            throw new IOException("MOW settled page differs from the original exact SDK plan");
        }
        var ordered = page.verifyStaged(attempts, receipts);
        var result = new ArrayList<PaimonCompactionStageMessage.Verified>();
        var outputs = new java.util.HashSet<String>();
        for (int i = 0; i < ordered.size(); i++) {
            active.run();
            var receipt = ordered.get(i);
            var issued = page.groups().get(i);
            var group = group(issued.scope().bucket().orElseThrow(), active);
            if (!Sha256Digests.equalSha256(receipt.outputInventorySha256(),
                    Sha256Digests.sha256Hex(receipt.receiptReference()))) {
                throw new IOException("MOW receipt differs from original settled wire");
            }
            var decoded = PaimonMowStageReceipt.decode(receipt.receiptReference(),
                    page.cursor().plan().budget().maxReferenceBytesPerGroup());
            var effect = PaimonCompactionStageMessage.decodeMow(staged, snapshot, group, decoded, active);
            var physical = effect.mow().orElseThrow().effect().physicalOutputs();
            var actual = budget.measureMowOutput(staged.fileIO(), physical, active);
            if (receipt.outputFiles() != actual.physicalObjects() || receipt.outputBytes() != actual.bytes()) {
                throw new IOException("MOW settled receipt differs from independently reopened SDK physical outputs");
            }
            for (var object : physical) {
                if (!outputs.add(object.uri())) throw new IOException("MOW settled groups share an output");
            }
            result.add(effect);
        }
        return List.copyOf(result);
    }

    PaimonAppendCompactionStage openStage(FileStoreTable staged, CompactionStage.Attempt attempt, Path spill,
            long rowBound, Runnable active) throws IOException {
        var scope = admission.publication().root().scope();
        return PaimonAppendCompactionStage.fixedMow(staged, snapshot, original,
                new PaimonAppendCompactionStage.OriginalMowGroup(attempt.group(), retained, scope),
                admission.fingerprint(), spill, budget, rowBound, active);
    }

    PaimonMowCompactionEffects.Group group(int bucket, Runnable active) throws IOException {
        return PaimonMowCompactionEffects.group(table, snapshot, original, bucket,
                budget.maxInputObjects(), budget.maxInputBytes(), active);
    }

    PaimonManifestClosure.MowSelection original() { return original; }
}
