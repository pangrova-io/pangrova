package org.pangrova.connector.paimon;

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.util.List;

/**
 * Measures the actual physical object inventory of an already verified SDK compaction group,
 * including aligned file indexes. Metadata sizes alone cannot account for all sidecars.
 * The borrowed FileIO must be the host's admitted exact-version view. This measurement is
 * not an immutable provider receipt, physical submission authority or proof of complete drain.
 */
record PaimonCompactionGroupBudget(int maxInputObjects, long maxInputBytes,
        int maxOutputObjects, long maxOutputBytes) {

    PaimonCompactionGroupBudget {
        if (maxInputObjects <= 0 || maxInputBytes <= 0 || maxOutputObjects <= 0 || maxOutputBytes <= 0
                || maxInputObjects > PaimonManifestClosure.Budget.MAX_OBJECTS
                || maxOutputObjects > PaimonManifestClosure.Budget.MAX_OBJECTS) {
            throw new IllegalArgumentException("Invalid Paimon compaction physical group budget");
        }
    }

    record Inventory(int physicalObjects, long bytes) {}

    /** Plans the original primary SDK bytes and point-observes only known aligned sidecar paths. */
    Inventory planInput(FileIO reader, List<PaimonManifestClosure.DataFile> files, Runnable checkpoint)
            throws IOException {
        return measure(files, maxInputObjects, maxInputBytes, checkpoint,
                member -> member.expectedBytes() >= 0 ? member.expectedBytes() : size(reader, member));
    }

    /** The retained plan already owns exact immutable size receipts; no provider HEAD or LIST is needed. */
    Inventory planInput(PaimonRetainedObjects inventory, List<PaimonManifestClosure.DataFile> files,
            Runnable checkpoint) throws IOException {
        return measure(files, maxInputObjects, maxInputBytes, checkpoint, member -> {
            var admitted = inventory.members().get(member.uri());
            if (admitted == null) throw new IOException("Original Paimon aligned input is not retained");
            return admitted.revision().sizeBytes();
        });
    }

    Inventory measureInput(FileIO reader, List<PaimonManifestClosure.DataFile> files, Runnable requireActive)
            throws IOException {
        return measure(files, maxInputObjects, maxInputBytes, requireActive, member -> size(reader, member));
    }

    Inventory measureOutput(FileIO reader, List<PaimonManifestClosure.DataFile> files, Runnable requireActive)
            throws IOException {
        return measure(files, maxOutputObjects, maxOutputBytes, requireActive, member -> size(reader, member));
    }

    @FunctionalInterface
    private interface ObjectSize {
        long size(CatalogObjectMembership.Required member) throws IOException;
    }

    private static long size(FileIO reader, CatalogObjectMembership.Required member) throws IOException {
        var status = reader.getFileStatus(new Path(member.uri()));
        if (status.isDir()) throw new IOException("Paimon compaction input or output is not a physical file");
        return status.getLen();
    }

    /** Counts the full aligned object set with one consistent physical byte limit. */
    private static Inventory measure(List<PaimonManifestClosure.DataFile> files,
            int maxObjects, long maxBytes, Runnable requireActive, ObjectSize sizes) throws IOException {
        long bytes = 0;
        int count = 0;
        for (var file : files) {
            for (var member : file.alignedObjects()) {
                if (count >= maxObjects) throw new IOException("Paimon compaction exceeds admitted objects");
                requireActive.run();
                long size = sizes.size(member);
                if (size < 0 || size > maxBytes - bytes
                        || (member.expectedBytes() >= 0 && member.expectedBytes() != size)) {
                    throw new IOException("Paimon compaction differs from its admitted physical bytes");
                }
                bytes += size;
                count++;
            }
        }
        return new Inventory(count, bytes);
    }
}
