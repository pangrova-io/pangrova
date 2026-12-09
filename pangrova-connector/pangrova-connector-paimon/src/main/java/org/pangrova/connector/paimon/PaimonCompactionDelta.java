package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Private whole-candidate manifest proof for one bounded plain append-only
 * compaction. Conserves rows in every original physical partition/bucket
 * layout, not just the grand total. Each changed file carries its SDK-aligned
 * object requirements and must match a decoded SDK stage effect exactly once.
 * Provider durability and the catalog commit remain separate requirements.
 */
final class PaimonCompactionDelta {
    private static final Comparator<PaimonManifestClosure.DataFile> ORDER = (a, b) -> Arrays.compareUnsigned(
            a.uri().getBytes(StandardCharsets.UTF_8), b.uri().getBytes(StandardCharsets.UTF_8));

    private PaimonCompactionDelta() {}

    /** Both sides are complete, independently enumerated SDK data-file inventories. */
    record Delta(List<PaimonManifestClosure.DataFile> removed, List<PaimonManifestClosure.DataFile> produced,
            long rows, long inputBytes, long outputBytes) {
        Delta {
            removed = List.copyOf(removed);
            produced = List.copyOf(produced);
        }
    }

    private record Layout(BinaryRow partition, int bucket, int totalBuckets) {}

    static Delta inspect(Snapshot originalSnapshot, PaimonManifestClosure.Selection original,
            Snapshot candidateSnapshot, PaimonManifestClosure.Selection candidate,
            Iterable<PaimonCompactionStageMessage.FileEffect> stages, Runnable checkpoint) {
        checkpoint.run();
        requireSuccessor(originalSnapshot, candidateSnapshot);
        var removed = new ArrayList<PaimonManifestClosure.DataFile>();
        var produced = new ArrayList<PaimonManifestClosure.DataFile>();
        var remaining = new HashMap<Layout, Long>();
        long originalRows = 0;
        long candidateRows = 0;
        long inputBytes = 0;
        long outputBytes = 0;
        long rewrittenRows = 0;

        for (var file : original.dataFiles().values()) {
            checkpoint.run();
            originalRows = Math.addExact(originalRows, file.rows());
            var next = candidate.dataFiles().get(file.uri());
            if (next != null) {
                // Retaining a primary path also retains its exact layout,
                // data descriptor, and aligned sidecar requirements.
                if (!file.equals(next)) {
                    throw new IllegalArgumentException("Paimon compaction changed an unchanged file descriptor");
                }
            } else {
                removed.add(file);
                inputBytes = Math.addExact(inputBytes, file.bytes());
                rewrittenRows = Math.addExact(rewrittenRows, file.rows());
                remaining.merge(layout(file), file.rows(), Math::addExact);
            }
        }
        for (var file : candidate.dataFiles().values()) {
            checkpoint.run();
            candidateRows = Math.addExact(candidateRows, file.rows());
            if (!original.dataFiles().containsKey(file.uri())) {
                produced.add(file);
                outputBytes = Math.addExact(outputBytes, file.bytes());
                consume(remaining, file);
            }
        }
        if (removed.isEmpty() || produced.isEmpty() || remaining.values().stream().anyMatch(rows -> rows != 0)
                || originalRows != candidateRows
                || originalSnapshot.totalRecordCount() != originalRows
                || candidateSnapshot.totalRecordCount() != candidateRows) {
            throw new IllegalArgumentException(
                    "Paimon compaction did not conserve the original file and row inventory");
        }
        reconcileStages(removed, produced, stages, checkpoint);
        removed.sort(ORDER);
        produced.sort(ORDER);
        checkpoint.run();
        return new Delta(removed, produced, rewrittenRows, inputBytes, outputBytes);
    }

    private static void requireSuccessor(Snapshot originalSnapshot, Snapshot candidateSnapshot) {
        // The original SDK base UUID and run identity remain independently
        // checked by the caller. A retained COMPACT may itself be rewritten.
        if ((originalSnapshot.commitKind() != Snapshot.CommitKind.APPEND
                && originalSnapshot.commitKind() != Snapshot.CommitKind.COMPACT)
                || candidateSnapshot.commitKind() != Snapshot.CommitKind.COMPACT
                || originalSnapshot.id() == Long.MAX_VALUE || candidateSnapshot.id() != originalSnapshot.id() + 1
                || candidateSnapshot.schemaId() != originalSnapshot.schemaId()) {
            throw new IllegalArgumentException("Unsupported Paimon compaction candidate snapshot transition");
        }
    }

    /** The manifests and the restored SDK messages are independent observations of the same rewrite. */
    private static void reconcileStages(List<PaimonManifestClosure.DataFile> removed,
            List<PaimonManifestClosure.DataFile> produced, Iterable<PaimonCompactionStageMessage.FileEffect> stages,
            Runnable checkpoint) {
        // Index the bounded manifest difference, not unbounded Worker input. Matching a stage consumes
        // each exact descriptor once, including original physical layout, file fingerprint and sidecars.
        var inputs = new HashMap<String, PaimonManifestClosure.DataFile>();
        var outputs = new HashMap<String, PaimonManifestClosure.DataFile>();
        removed.forEach(file -> inputs.put(file.uri(), file));
        produced.forEach(file -> outputs.put(file.uri(), file));
        for (var stage : stages) {
            checkpoint.run();
            matchFiles(inputs, stage.removed(), checkpoint);
            matchFiles(outputs, stage.produced(), checkpoint);
        }
        if (!inputs.isEmpty() || !outputs.isEmpty()) {
            throw new IllegalArgumentException("Paimon compaction stage messages do not cover the manifest delta");
        }
    }

    private static void matchFiles(Map<String, PaimonManifestClosure.DataFile> remaining,
            List<PaimonManifestClosure.DataFile> files, Runnable checkpoint) {
        for (var file : files) {
            checkpoint.run();
            if (!remaining.remove(file.uri(), file)) {
                throw new IllegalArgumentException("Paimon compaction stage differs from the manifest file effect");
            }
        }
    }

    private static Layout layout(PaimonManifestClosure.DataFile file) {
        return new Layout(file.partition(), file.bucket(), file.totalBuckets());
    }

    private static void consume(Map<Layout, Long> remaining, PaimonManifestClosure.DataFile file) {
        Layout layout = layout(file);
        Long inputRows = remaining.get(layout);
        if (inputRows == null || file.rows() > inputRows) {
            throw new IllegalArgumentException("Paimon compaction produced rows outside its original physical layout");
        }
        remaining.put(layout, inputRows - file.rows());
    }
}
