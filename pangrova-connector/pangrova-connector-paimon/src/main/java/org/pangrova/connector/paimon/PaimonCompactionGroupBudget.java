package org.pangrova.connector.paimon;

import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;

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

    Inventory measureInput(FileIO reader, List<PaimonManifestClosure.DataFile> files, Runnable requireActive)
            throws IOException {
        return measure(reader, files, maxInputObjects, maxInputBytes, requireActive);
    }

    Inventory measureOutput(FileIO reader, List<PaimonManifestClosure.DataFile> files, Runnable requireActive)
            throws IOException {
        return measure(reader, files, maxOutputObjects, maxOutputBytes, requireActive);
    }

    private static Inventory measure(FileIO reader, List<PaimonManifestClosure.DataFile> files,
            int maxObjects, long maxBytes, Runnable requireActive) throws IOException {
        long bytes = 0;
        int count = 0;
        // PaimonCompactionStageMessage already checked unique exact aligned objects, original
        // layout and row conservation. Re-observe actual lengths on that same bound FileIO.
        for (var file : files) {
            for (var member : file.alignedObjects()) {
                if (count >= maxObjects) throw new IOException("Paimon compaction exceeds admitted objects");
                requireActive.run();
                var path = new Path(member.uri());
                var status = reader.getFileStatus(path);
                long size = status.getLen();
                if (status.isDir() || size < 0 || size > maxBytes - bytes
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
