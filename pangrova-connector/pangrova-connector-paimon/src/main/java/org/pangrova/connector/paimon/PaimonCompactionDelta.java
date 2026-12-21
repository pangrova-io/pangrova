package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessageImpl;

import java.io.IOException;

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

    /**
     * Fixed-key successor structure, independent of the Worker execution proof.
     * Physical counts may decrease when superseded rows disappear. Every new
     * or removed SDK descriptor must belong to one settled complete bucket;
     * unchanged files preserve their key bounds, sequences, levels and objects.
     * Delta.rows is the rewritten physical input count, not logical rows.
     */
    static Delta inspectFixedPrimaryKey(FileStoreTable table, Snapshot originalSnapshot,
            PaimonManifestClosure.FixedPrimaryKeySelection original, Snapshot candidateSnapshot,
            PaimonManifestClosure.FixedPrimaryKeySelection candidate,
            Iterable<PaimonCompactionStageMessage.Verified> stages, Runnable checkpoint) throws IOException {
        checkpoint.run();
        requireSuccessor(originalSnapshot, candidateSnapshot);
        original.requireOriginal(table, originalSnapshot);
        candidate.requireOriginal(table, candidateSnapshot);
        if (!PaimonFixedPrimaryKeyCompaction.supports(table)) {
            throw new IOException("Fixed primary-key candidate lacks its original SDK cohort");
        }
        var changes = fixedChanges(table, original, candidate, checkpoint);
        var effects = new ArrayList<PaimonCompactionStageMessage.FileEffect>();
        for (var stage : stages) {
            checkpoint.run();
            if (!(stage.message() instanceof CommitMessageImpl message)
                    || effects.size() >= PaimonManifestClosure.Budget.MAX_OBJECTS) {
                throw new IOException("Fixed primary-key successor exceeds the original SDK effects bound");
            }
            var inspected = PaimonFixedPrimaryKeyCompaction.inspectEffects(table, originalSnapshot,
                    message.partition(), message.bucket(), original, message, checkpoint);
            matchFixedMetadata(table, message, changes.removedMetadata(), inspected.before(), checkpoint);
            matchFixedMetadata(table, message, changes.producedMetadata(), inspected.after(), checkpoint);
            effects.add(stage.effect());
        }
        if (!changes.removedMetadata().isEmpty() || !changes.producedMetadata().isEmpty()) {
            throw new IOException("Fixed primary-key successor differs from its settled SDK descriptors");
        }
        reconcileStages(changes.removed(), changes.produced(), effects, checkpoint);
        requireFixedAccounting(originalSnapshot, original, candidateSnapshot, candidate, changes);
        changes.removed().sort(ORDER);
        changes.produced().sort(ORDER);
        checkpoint.run();
        return new Delta(changes.removed(), changes.produced(), sumRows(changes.removed()),
                sumBytes(changes.removed()), sumBytes(changes.produced()));
    }

    /** Independently match the exact final SDK data and index metadata to the settled complete bucket effects. */
    static void inspectMow(FileStoreTable table, Snapshot originalSnapshot,
            PaimonManifestClosure.MowSelection original, Snapshot candidateSnapshot,
            PaimonManifestClosure.MowSelection candidate, List<PaimonCompactionStageMessage.Verified> stages,
            Runnable checkpoint) throws IOException {
        requireSuccessor(originalSnapshot, candidateSnapshot);
        original.requireOriginal(table, originalSnapshot);
        candidate.requireOriginal(table, candidateSnapshot);
        var data = normalized(original.sdkFiles());
        var vectors = new HashMap<>(original.vectors());
        var indexes = new HashMap<>(original.indexes());
        var buckets = new java.util.HashSet<Integer>();
        for (var stage : stages) {
            checkpoint.run();
            var message = (CommitMessageImpl) stage.message();
            int bucket = message.bucket();
            if (!buckets.add(bucket)) throw new IOException("MOW candidate repeats a settled complete bucket");
            var effect = stage.mow().orElseThrow().effect();
            var layout = table.store().pathFactory().createDataFilePathFactory(BinaryRow.EMPTY_ROW, bucket);
            for (var removed : effect.removed()) {
                checkpoint.run();
                String uri = layout.toPath(removed).toString();
                if (!removed.copyWithoutStats().equals(data.remove(uri))) {
                    throw new IOException("MOW candidate removes a different original immutable descriptor");
                }
                vectors.remove(uri);
            }
            for (var added : effect.added()) {
                checkpoint.run();
                if (data.putIfAbsent(layout.toPath(added).toString(), added.copyWithoutStats()) != null) {
                    throw new IOException("MOW candidate shares a final data file across complete buckets");
                }
            }
            vectors.putAll(effect.resultVectors());
            if (effect.removedIndex() != null && !effect.removedIndex().equals(indexes.remove(bucket))) {
                throw new IOException("MOW candidate removes a different original immutable index");
            }
            if (effect.addedIndex() != null && indexes.putIfAbsent(bucket, effect.addedIndex()) != null) {
                throw new IOException("MOW candidate repeats a final immutable index");
            }
        }
        checkpoint.run();
        if (!data.equals(normalized(candidate.sdkFiles())) || !vectors.equals(candidate.vectors())
                || !indexes.equals(candidate.indexes())) {
            throw new IOException("MOW candidate SDK data and DV index closure differs from its settled effects");
        }
    }

    /** Match the independently observed successor to official LOOKUP rewrite descriptors. */
    static void inspectLookupMor(FileStoreTable table, Snapshot originalSnapshot,
            PaimonManifestClosure.LookupMorSelection original, Snapshot candidateSnapshot,
            PaimonManifestClosure.LookupMorSelection candidate, List<CommitMessageImpl> stages,
            Runnable checkpoint) throws IOException {
        requireSuccessor(originalSnapshot, candidateSnapshot);
        original.requireOriginal(table, originalSnapshot);
        candidate.requireOriginal(table, candidateSnapshot);
        var data = normalized(original.data().sdkFiles());
        var vectors = new HashMap<>(original.data().vectors());
        var indexes = new HashMap<>(original.data().indexes());
        var events = new HashMap<String, PaimonManifestClosure.ChangelogFile>();
        var buckets = new java.util.HashSet<Integer>();
        for (var stage : stages) {
            checkpoint.run();
            int bucket = stage.bucket();
            if (!buckets.add(bucket)) throw new IOException("LOOKUP successor repeats a settled complete bucket");
            var layout = table.store().pathFactory().createDataFilePathFactory(BinaryRow.EMPTY_ROW, bucket);
            var effect = stage.compactIncrement();
            for (var removed : effect.compactBefore()) {
                checkpoint.run();
                String uri = layout.toPath(removed).toString();
                if (!removed.copyWithoutStats().equals(data.remove(uri))) {
                    throw new IOException("LOOKUP successor removes a different original DATA descriptor");
                }
                vectors.remove(uri);
            }
            for (var added : effect.compactAfter()) {
                checkpoint.run();
                if (data.putIfAbsent(layout.toPath(added).toString(), added.copyWithoutStats()) != null) {
                    throw new IOException("LOOKUP successor repeats an immutable DATA descriptor");
                }
            }
            lookupIndexes(indexes, bucket, effect);
            if (!effect.newIndexFiles().isEmpty() && !effect.newIndexFiles().get(0).dvRanges().isEmpty()) {
                var retained = new HashMap<String, DataFileMeta>();
                for (var member : original.data().bucketFiles(bucket)) {
                    var prior = original.data().sdkFiles().get(member.uri());
                    if (prior.level() > 1 && prior.copyWithoutStats().equals(data.get(member.uri()))) {
                        retained.put(member.uri(), prior);
                    }
                }
                if (retained.size() != 1 || original.data().bucketFiles(bucket).size() != 2
                        || effect.compactAfter().size() != 1 || effect.compactAfter().get(0).level() <= 0
                        || effect.compactAfter().get(0).level() >= retained.values().iterator().next().level()
                        || effect.compactBefore().size() != 1 || effect.compactBefore().get(0).level() != 0
                        || !table.coreOptions().writeOnly()
                        || vectors.containsKey(retained.keySet().iterator().next())) {
                    throw new IOException("LOOKUP successor vector requires its untouched original base");
                }
                vectors.putAll(PaimonMowCompactionEffects.vectors(table, bucket,
                        effect.newIndexFiles().get(0), retained, checkpoint));
            }
            for (var change : effect.changelogFiles()) {
                checkpoint.run();
                var entry = org.apache.paimon.manifest.ManifestEntry.create(org.apache.paimon.manifest.FileKind.ADD,
                        BinaryRow.EMPTY_ROW, bucket, table.coreOptions().bucket(), change);
                String uri = layout.toPath(change).toString();
                var descriptor = new PaimonManifestClosure.ChangelogFile(uri, change.fileSize(), change.rowCount(),
                        bucket, change.schemaId(), PaimonManifestClosure.physicalFingerprint(entry));
                if (events.putIfAbsent(uri, descriptor) != null) {
                    throw new IOException("LOOKUP successor repeats an immutable changelog descriptor");
                }
            }
        }
        var changes = candidate.changelog().orElseThrow(() -> new IOException("LOOKUP successor lacks changelog"));
        for (var selected : changes.files()) {
            checkpoint.run();
            if (!selected.equals(events.remove(selected.uri()))) {
                throw new IOException("LOOKUP successor selected a different changelog descriptor");
            }
        }
        if (buckets.isEmpty() || !events.isEmpty() || !data.equals(normalized(candidate.data().sdkFiles()))
                || !vectors.equals(candidate.data().vectors()) || !indexes.equals(candidate.data().indexes())) {
            throw new IOException("LOOKUP successor differs from the original DATA, DV and changelog effects");
        }
        checkpoint.run();
    }

    private static void lookupIndexes(Map<Integer, org.apache.paimon.index.IndexFileMeta> indexes, int bucket,
            org.apache.paimon.io.CompactIncrement effect) throws IOException {
        for (var deleted : effect.deletedIndexFiles()) {
            if (!deleted.equals(indexes.remove(bucket))) {
                throw new IOException("LOOKUP successor removes a different immutable index");
            }
        }
        if (effect.newIndexFiles().size() > 1) throw new IOException("LOOKUP successor repeats its DV index");
        for (var added : effect.newIndexFiles()) {
            var prior = indexes.get(bucket);
            if (!org.apache.paimon.deletionvectors.DeletionVectorsIndexFile.DELETION_VECTORS_INDEX
                        .equals(added.indexType()) || added.dvRanges() == null || added.dvRanges().size() > 1
                    || (prior != null && prior.fileName().equals(added.fileName()))) {
                throw new IOException("LOOKUP successor requires one distinct bounded replacement DV index");
            }
            // The SDK replaces the bucket's DV index as one keyed effect, even without a DELETE entry.
            indexes.put(bucket, added);
        }
    }

    /** A dynamic rewrite must exactly match settled bucket effects and preserve the hash index. */
    static void inspectDynamicHash(FileStoreTable table, Snapshot originalSnapshot,
            PaimonManifestClosure.DynamicHashSelection original, Snapshot candidateSnapshot,
            PaimonManifestClosure.DynamicHashSelection candidate, List<PaimonCompactionStageMessage.Verified> stages,
            Runnable checkpoint) throws IOException {
        requireSuccessor(originalSnapshot, candidateSnapshot);
        if (!original.tableRoot().equals(table.location().toString())
                || !original.tableRoot().equals(candidate.tableRoot())
                || original.snapshotId() != originalSnapshot.id()
                || !original.snapshotUuid().equals(originalSnapshot.uuid())
                || candidate.snapshotId() != candidateSnapshot.id()
                || !candidate.snapshotUuid().equals(candidateSnapshot.uuid())
                || !original.bucketIndexes().equals(candidate.bucketIndexes()) || stages.isEmpty()) {
            throw new IOException("Dynamic Paimon successor differs from its original snapshot or hash indexes");
        }
        var data = new HashMap<>(original.physical().dataFiles());
        var sdk = normalized(original.sdkFiles());
        var buckets = new java.util.HashSet<Integer>();
        for (var stage : stages) {
            checkpoint.run();
            if (!(stage.message() instanceof CommitMessageImpl message) || !buckets.add(message.bucket())) {
                throw new IOException("Dynamic Paimon successor repeats or lacks a canonical settled bucket");
            }
            applyDynamicBucket(table, originalSnapshot, original, data, sdk, stage, message, checkpoint);
        }
        long oldRows = sumRows(original.physical().dataFiles().values());
        long newRows = sumRows(candidate.physical().dataFiles().values());
        if (!data.equals(candidate.physical().dataFiles()) || !sdk.equals(normalized(candidate.sdkFiles()))
                || originalSnapshot.totalRecordCount() != oldRows || candidateSnapshot.totalRecordCount() != newRows
                || candidateSnapshot.deltaRecordCount() != Math.subtractExact(newRows, oldRows)) {
            throw new IOException("Dynamic Paimon successor differs from its settled data or physical counters");
        }
        checkpoint.run();
    }

    private static void applyDynamicBucket(FileStoreTable table, Snapshot originalSnapshot,
            PaimonManifestClosure.DynamicHashSelection original,
            Map<String, PaimonManifestClosure.DataFile> data, Map<String, DataFileMeta> sdk,
            PaimonCompactionStageMessage.Verified stage, CommitMessageImpl message, Runnable checkpoint)
            throws IOException {
        var layout = table.store().pathFactory().createDataFilePathFactory(message.partition(), message.bucket());
        var planned = PaimonDynamicHashBucketGroups.requireGroup(table, originalSnapshot, original,
                message.bucket(), PaimonCompactionStageMessage.MAX_FILES, Long.MAX_VALUE, checkpoint);
        var group = new PaimonCompactionGroupCodec.Inputs(
                planned.partition(), planned.bucket(), planned.totalBuckets(), planned.files());
        var effects = PaimonDynamicHashCompactionEffects.inspect(
                table, originalSnapshot, original, group, message, checkpoint);
        for (var file : stage.effect().removed()) {
            checkpoint.run();
            if (!data.remove(file.uri(), file)) {
                throw new IOException("Dynamic Paimon successor removes different original data");
            }
        }
        for (var file : effects.compactBefore()) {
            if (!file.copyWithoutStats().equals(sdk.remove(layout.toPath(file).toString()))) {
                throw new IOException("Dynamic Paimon successor removes a different SDK descriptor");
            }
        }
        for (var file : stage.effect().produced()) {
            checkpoint.run();
            if (data.putIfAbsent(file.uri(), file) != null) {
                throw new IOException("Dynamic Paimon successor repeats a produced immutable path");
            }
        }
        for (var file : effects.compactAfter()) {
            if (sdk.putIfAbsent(layout.toPath(file).toString(), file.copyWithoutStats()) != null) {
                throw new IOException("Dynamic Paimon successor repeats a produced SDK descriptor");
            }
        }
    }

    private static Map<String, DataFileMeta> normalized(Map<String, DataFileMeta> files) {
        var result = new HashMap<String, DataFileMeta>();
        files.forEach((uri, file) -> result.put(uri, file.copyWithoutStats()));
        return result;
    }

    private record FixedChanges(List<PaimonManifestClosure.DataFile> removed,
            List<PaimonManifestClosure.DataFile> produced, Map<String, String> removedMetadata,
            Map<String, String> producedMetadata) {}

    private static FixedChanges fixedChanges(FileStoreTable table,
            PaimonManifestClosure.FixedPrimaryKeySelection original,
            PaimonManifestClosure.FixedPrimaryKeySelection candidate, Runnable checkpoint) throws IOException {
        var removed = new ArrayList<PaimonManifestClosure.DataFile>();
        var produced = new ArrayList<PaimonManifestClosure.DataFile>();
        var oldMetadata = new HashMap<String, String>();
        var newMetadata = new HashMap<String, String>();
        for (var file : original.physical().dataFiles().values()) {
            checkpoint.run();
            var current = candidate.physical().dataFiles().get(file.uri());
            String descriptor = fixedDescriptor(table, original, file);
            if (current == null) {
                removed.add(file);
                oldMetadata.put(file.uri(), descriptor);
            } else if (!file.equals(current) || !descriptor.equals(fixedDescriptor(table, candidate, current))) {
                throw new IOException("Fixed primary-key compact changed an unchanged SDK descriptor");
            }
        }
        for (var file : candidate.physical().dataFiles().values()) {
            checkpoint.run();
            if (!original.physical().dataFiles().containsKey(file.uri())) {
                produced.add(file);
                newMetadata.put(file.uri(), fixedDescriptor(table, candidate, file));
            }
        }
        if (removed.isEmpty() || produced.isEmpty()) {
            throw new IOException("Fixed primary-key successor needs an exact nonempty rewrite");
        }
        return new FixedChanges(removed, produced, oldMetadata, newMetadata);
    }

    private static String fixedDescriptor(FileStoreTable table,
            PaimonManifestClosure.FixedPrimaryKeySelection selection, PaimonManifestClosure.DataFile file)
            throws IOException {
        return PaimonFixedPrimaryKeyCompaction.descriptor(table, file.partition(), file.bucket(), file.totalBuckets(),
                selection.sdkFiles().get(file.uri()));
    }

    private static void matchFixedMetadata(FileStoreTable table, CommitMessageImpl message,
            Map<String, String> expected, List<DataFileMeta> actual, Runnable checkpoint) throws IOException {
        var layout = table.store().pathFactory().createDataFilePathFactory(message.partition(), message.bucket());
        for (var file : actual) {
            checkpoint.run();
            String path = layout.toPath(file).toString();
            String descriptor = PaimonFixedPrimaryKeyCompaction.descriptor(table, message.partition(),
                    message.bucket(), message.totalBuckets(), file);
            if (!expected.remove(path, descriptor)) {
                throw new IOException("Fixed primary-key candidate differs from its exact settled SDK metadata");
            }
        }
    }

    private static void requireFixedAccounting(Snapshot originalSnapshot,
            PaimonManifestClosure.FixedPrimaryKeySelection original, Snapshot candidateSnapshot,
            PaimonManifestClosure.FixedPrimaryKeySelection candidate, FixedChanges changes) throws IOException {
        long oldRows = sumRows(original.physical().dataFiles().values());
        long newRows = sumRows(candidate.physical().dataFiles().values());
        long effect = Math.subtractExact(sumRows(changes.produced()), sumRows(changes.removed()));
        if (oldRows != originalSnapshot.totalRecordCount() || newRows != candidateSnapshot.totalRecordCount()
                || Math.subtractExact(newRows, oldRows) != effect || candidateSnapshot.deltaRecordCount() != effect) {
            throw new IOException("Fixed primary-key physical record counters differ from the official SDK delta");
        }
    }

    private static long sumRows(java.util.Collection<PaimonManifestClosure.DataFile> files) {
        return files.stream().mapToLong(PaimonManifestClosure.DataFile::rows).reduce(0, Math::addExact);
    }

    private static long sumBytes(java.util.Collection<PaimonManifestClosure.DataFile> files) {
        return files.stream().mapToLong(PaimonManifestClosure.DataFile::bytes).reduce(0, Math::addExact);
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
