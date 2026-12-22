package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ScanMode;
import org.pangrova.connector.paimon.scan.PaimonDataFileExtractor;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;

/** Opens SDK LOOKUP changes from one immutable original COMPACT, never a current table or snapshot range. */
final class PaimonRetainedLookupChangelog {
    private PaimonRetainedLookupChangelog() {}

    @FunctionalInterface
    interface Visitor {
        /** The row is borrowed from the SDK and must not escape this callback. */
        void event(long ordinal, InternalRow row) throws IOException;
    }

    static void read(FileStoreTable table, Snapshot snapshot, PaimonSnapshotCommitPolicy.VerifiedLookupChangelog proof,
            Runnable checkpoint, Visitor visitor) throws IOException {
        var expected = proof.selected();
        if (!expected.tableRoot().equals(table.location().toString()) || expected.snapshotId() != snapshot.id()
                || !expected.snapshotUuid().equals(snapshot.uuid())
                || !(table.fileIO() instanceof PaimonSharedObjectFileIO historical)) {
            throw new IOException("Lookup changelog reader differs from its original retained SDK view");
        }
        for (var receipt : proof.receipts()) {
            checkpoint.run();
            var original = historical.admittedMember(receipt.uri());
            if (!receipt.revision().equals(original.revision()) || !receipt.sha256().equals(original.sha256())) {
                throw new IOException("Lookup changelog reader changed an original immutable provider version");
            }
        }
        var splits = table.newSnapshotReader().withSnapshot(snapshot).withMode(ScanMode.CHANGELOG).read().dataSplits();
        verifyPlan(snapshot, expected, splits, checkpoint);
        var reader = table.newReadBuilder().newRead();
        long ordinal = 0;
        for (var split : splits) {
            checkpoint.run();
            try (var rows = reader.createReader(split).toCloseableIterator()) {
                while (rows.hasNext()) {
                    checkpoint.run();
                    if (ordinal >= expected.rows()) {
                        throw new IOException("Lookup changelog emitted more events than its exact SDK manifest");
                    }
                    visitor.event(ordinal++, rows.next());
                }
            } catch (IOException | RuntimeException failure) {
                throw failure;
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IOException("Interrupted while releasing the retained lookup changelog", failure);
            } catch (Exception failure) {
                throw new IOException("Cannot close the retained lookup changelog", failure);
            }
        }
        checkpoint.run();
        if (ordinal != expected.rows()) {
            throw new IOException("Lookup changelog emitted fewer events than its exact SDK manifest");
        }
    }

    private static void verifyPlan(Snapshot snapshot, PaimonManifestClosure.LookupChangelogSelection expected,
            List<DataSplit> splits, Runnable checkpoint) throws IOException {
        var remaining = new HashMap<String, PaimonManifestClosure.ChangelogFile>();
        for (var file : expected.files()) {
            checkpoint.run();
            remaining.put(file.uri(), file);
        }
        for (var split : splits) {
            checkpoint.run();
            if (split.snapshotId() != snapshot.id() || split.partition().getFieldCount() != 0
                    || split.deletionFiles().isPresent()) {
                throw new IOException("Lookup changelog planner changed the original exact snapshot or row layout");
            }
            for (var file : split.dataFiles()) {
                checkpoint.run();
                String uri = PaimonDataFileExtractor.buildFilePath(split, file);
                var admitted = remaining.remove(uri);
                var identity = org.apache.paimon.manifest.ManifestEntry.create(
                        org.apache.paimon.manifest.FileKind.ADD, split.partition(), split.bucket(),
                        split.totalBuckets(), file);
                if (admitted == null || admitted.bucket() != split.bucket() || admitted.rows() != file.rowCount()
                        || admitted.bytes() != file.fileSize() || admitted.schemaId() != file.schemaId()
                        || !admitted.sdkFileIdentity().equals(PaimonManifestClosure.physicalFingerprint(identity))) {
                    throw new IOException("Lookup changelog SDK plan differs from its sealed file descriptor");
                }
            }
        }
        if (!remaining.isEmpty()) throw new IOException("Lookup changelog SDK plan omitted an original file");
    }
}
