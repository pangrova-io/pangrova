package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.append.AppendCompactTask;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.operation.BaseAppendFileStoreWrite;
import org.apache.paimon.operation.FileSystemWriteRestore;
import org.apache.paimon.operation.KeyValueFileStoreWrite;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;
import org.apache.paimon.table.sink.TableWriteImpl;
import org.pangrova.connector.paimon.enums.PaimonCompactionPlanAlgorithm;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * One private SDK compaction stage. It owns its synchronous compaction writer,
 * explicitly supplied SDK executor and local spill. The already admitted table
 * and exact FileIO remain borrowed: the format's future physical stage owner
 * must also independently join that provider before reporting Worker exit.
 * Neither this SDK message nor SDK close authorizes a catalog publication.
 * The outer Worker must supply its own charged spill directory and provider owner;
 * this sub-owner does not allocate a durable grant or claim a physical drain.
 */
final class PaimonAppendCompactionStage implements AutoCloseable {
    private static final long JOIN_TIMEOUT_SECONDS = 30;

    private final FileStoreTable table;
    private final Snapshot parent;
    private final List<PaimonManifestClosure.DataFile> expected;
    private final BinaryRow partition;
    private final int bucket;
    private final int totalBuckets;
    private final List<DataFileMeta> inputs;
    private final String commitUser;
    private final Path spillDirectory;
    private final PaimonCompactionGroupBudget budget;
    private final PaimonCompactionPlanAlgorithm algorithm;
    private final KeyedInput keyed;

    private sealed interface KeyedInput permits FixedKeyInput, MowInput, DynamicHashInput, LookupMorInput {}

    private record MowInput(PaimonMowCompactionEffects.Group group, long maxRowBytes) implements KeyedInput {}

    private record FixedKeyInput(PaimonManifestClosure.FixedPrimaryKeySelection original, long maxRowBytes)
            implements KeyedInput {}

    private record DynamicHashInput(PaimonManifestClosure.DynamicHashSelection original,
            PaimonCompactionGroupCodec.Inputs group, long maxRowBytes) implements KeyedInput {}

    private record LookupMorInput(PaimonManifestClosure.LookupMorSelection original,
            PaimonLookupMorCompactionInputs.Group group, long maxRowBytes) implements KeyedInput {}

    private PaimonLookupMorCompactionEffect.Verified lookupEffect;

    private volatile boolean cancellationRequested;
    private boolean started;
    private boolean closing;
    private TableWriteImpl<?> writer;
    private ExecutorService compactExecutor;
    private IOManagerImpl spill;

    PaimonAppendCompactionStage(FileStoreTable table, Snapshot parent, List<PaimonManifestClosure.DataFile> expected,
            BinaryRow partition, List<DataFileMeta> inputs, String commitUser, Path spillDirectory,
            PaimonCompactionGroupBudget budget) {
        this(table, parent, expected, partition, inputs, commitUser, spillDirectory, budget,
                PaimonCompactionPlanAlgorithm.COMPLETE_GROUP);
    }

    PaimonAppendCompactionStage(FileStoreTable table, Snapshot parent, List<PaimonManifestClosure.DataFile> expected,
            BinaryRow partition, List<DataFileMeta> inputs, String commitUser, Path spillDirectory,
            PaimonCompactionGroupBudget budget, PaimonCompactionPlanAlgorithm algorithm) {
        this(table, parent, expected, partition, inputs, commitUser, spillDirectory, budget, algorithm, null);
    }

    private PaimonAppendCompactionStage(FileStoreTable table, Snapshot parent,
            List<PaimonManifestClosure.DataFile> expected, BinaryRow partition, List<DataFileMeta> inputs,
            String commitUser, Path spillDirectory, PaimonCompactionGroupBudget budget,
            PaimonCompactionPlanAlgorithm algorithm, KeyedInput keyed) {
        this.algorithm = Objects.requireNonNull(algorithm);
        this.keyed = keyed;
        this.table = Objects.requireNonNull(table);
        this.parent = Objects.requireNonNull(parent);
        this.budget = Objects.requireNonNull(budget);
        if (expected.isEmpty() || expected.size() > budget.maxInputObjects() || inputs.size() != expected.size()) {
            throw new IllegalArgumentException("Paimon SDK group exceeds its admitted input objects");
        }
        this.expected = List.copyOf(expected);
        this.partition = Objects.requireNonNull(partition).copy();
        this.bucket = expected.get(0).bucket();
        this.totalBuckets = expected.get(0).totalBuckets();
        this.inputs = List.copyOf(inputs);
        this.commitUser = Objects.requireNonNull(commitUser);
        this.spillDirectory = Objects.requireNonNull(spillDirectory);
    }

    /** A private first-cohort fixed-key stage, without granting any retained deployment or storage authority. */
    static PaimonAppendCompactionStage fixedPrimaryKey(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.FixedPrimaryKeySelection original, byte[] wire, String digest,
            String commitUser, Path spillDirectory, PaimonCompactionGroupBudget budget,
            long maxRowBytes, Runnable checkpoint) throws IOException {
        if (maxRowBytes <= 0) throw new IOException("Fixed primary-key proof needs an explicit row bound");
        var decoded = PaimonCompactionGroupCodec.decodeFixedPrimaryKey(table, parent, original, wire, digest,
                checkpoint);
        var expected = new ArrayList<PaimonManifestClosure.DataFile>();
        for (var file : decoded.files()) {
            checkpoint.run();
            var actual = PaimonCompactionMaintenance.buildDataFile(table, decoded.partition(), decoded.bucket(),
                    decoded.totalBuckets(), file);
            if (!actual.equals(original.physical().dataFiles().get(actual.uri()))) {
                throw new IOException("Fixed primary-key stage differs from its original physical inventory");
            }
            expected.add(actual);
        }
        return new PaimonAppendCompactionStage(table, parent, expected, decoded.partition(), decoded.files(),
                commitUser, spillDirectory, budget, PaimonCompactionPlanAlgorithm.COMPLETE_GROUP,
                new FixedKeyInput(original, maxRowBytes));
    }

    /** Executes only a private, whole dynamic hash bucket against its exact original parent. */
    static PaimonAppendCompactionStage dynamicHash(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, byte[] wire, String digest,
            String commitUser, Path spillDirectory, PaimonCompactionGroupBudget budget,
            long maxRowBytes, Runnable checkpoint) throws IOException {
        if (maxRowBytes <= 0) throw new IOException("Dynamic Paimon logical proof needs an explicit row bound");
        var decoded = PaimonCompactionGroupCodec.decodeDynamicHash(table, parent, original, wire, digest,
                Math.min(budget.maxInputObjects(), PaimonCompactionStageMessage.MAX_FILES),
                budget.maxInputBytes(), checkpoint);
        var expected = new ArrayList<PaimonManifestClosure.DataFile>();
        for (var file : decoded.files()) {
            checkpoint.run();
            var actual = PaimonCompactionMaintenance.buildDataFile(table, decoded.partition(), decoded.bucket(),
                    decoded.totalBuckets(), file);
            if (!actual.equals(original.physical().dataFiles().get(actual.uri()))) {
                throw new IOException("Dynamic Paimon stage differs from its original physical inventory");
            }
            expected.add(actual);
        }
        var index = original.bucketIndexes().get(decoded.bucket());
        if (index == null || index.isEmpty() || expected.size() > budget.maxInputObjects() - index.size()) {
            throw new IOException("Dynamic Paimon stage lacks its original immutable hash index budget");
        }
        return new PaimonAppendCompactionStage(table, parent, expected, decoded.partition(), decoded.files(),
                commitUser, spillDirectory, budget, PaimonCompactionPlanAlgorithm.COMPLETE_GROUP,
                new DynamicHashInput(original, decoded, maxRowBytes));
    }

    /** Private official fixed MOW stage; the host supplies the original typed output reservation. */
    static PaimonAppendCompactionStage fixedMow(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.MowSelection original, int bucket, String commitUser, Path spillDirectory,
            PaimonCompactionGroupBudget budget, long maxRowBytes, Runnable checkpoint) throws IOException {
        var group = PaimonMowCompactionEffects.group(table, parent, original, bucket,
                budget.maxInputObjects(), budget.maxInputBytes(), checkpoint);
        return newMowStage(table, parent, original, group, commitUser, spillDirectory, budget, maxRowBytes);
    }

    record OriginalMowGroup(org.pangrova.connector.api.compaction.CompactionPlan.Group issued,
            PaimonRetainedObjects retained, org.pangrova.protocol.catalog.CatalogObjectMembership.Scope scope) {}

    static PaimonAppendCompactionStage fixedMow(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.MowSelection original, OriginalMowGroup source, String commitUser,
            Path spillDirectory, PaimonCompactionGroupBudget budget, long maxRowBytes, Runnable checkpoint)
            throws IOException {
        var reference = org.pangrova.protocol.catalog.PaimonMowCompactionReference.fromOriginalGroup(source.issued())
                .orElseThrow(() -> new IOException("Expected the original fixed MOW compaction group"));
        var group = PaimonMowCompactionEffects.group(table, parent, original, reference.bucket(),
                budget.maxInputObjects(), budget.maxInputBytes(), checkpoint);
        PaimonMowCompactionGroupCodec.require(source.issued(), PaimonMowCompactionGroupCodec.reference(
                table, parent, group, source.retained(), source.scope(), checkpoint));
        checkpoint.run();
        return newMowStage(table, parent, original, group, commitUser, spillDirectory, budget, maxRowBytes);
    }

    private static PaimonAppendCompactionStage newMowStage(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.MowSelection original, PaimonMowCompactionEffects.Group group, String commitUser,
            Path spillDirectory, PaimonCompactionGroupBudget budget, long maxRowBytes) throws IOException {
        if (maxRowBytes <= 0) throw new IOException("MOW stage requires its original logical row bound");
        return new PaimonAppendCompactionStage(table, parent, original.bucketFiles(group.bucket()),
                BinaryRow.EMPTY_ROW, group.files(), commitUser, spillDirectory, budget,
                PaimonCompactionPlanAlgorithm.COMPLETE_GROUP, new MowInput(group, maxRowBytes));
    }

    static PaimonAppendCompactionStage lookupMor(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.LookupMorSelection original, int bucket, String commitUser, Path spillDirectory,
            PaimonCompactionGroupBudget budget, long maxRowBytes, Runnable checkpoint) throws IOException {
        if (maxRowBytes <= 0) throw new IOException("LOOKUP MOR stage requires its original logical row bound");
        var group = PaimonLookupMorCompactionInputs.group(table, parent, original, bucket,
                budget.maxInputObjects(), budget.maxInputBytes(), checkpoint);
        return new PaimonAppendCompactionStage(table, parent, original.data().bucketFiles(bucket),
                BinaryRow.EMPTY_ROW, group.files(), commitUser, spillDirectory, budget,
                PaimonCompactionPlanAlgorithm.COMPLETE_GROUP, new LookupMorInput(original, group, maxRowBytes));
    }

    /** Actual SDK effect and observed object counts, not durable output or exit evidence. */
    record Result(PaimonCompactionStageMessage.Encoded message, PaimonCompactionGroupBudget.Inventory input,
            PaimonCompactionGroupBudget.Inventory output,
            java.util.Optional<PaimonLookupMorCompactionEffect.Verified> lookup) {
        List<org.pangrova.protocol.catalog.CatalogObjectMembership.Required> physicalOutputs() {
            if (lookup.isPresent()) return lookupOutputs(lookup.orElseThrow());
            return message.mow().isPresent() ? message.mow().orElseThrow().effect().physicalOutputs()
                    : message.produced().stream().flatMap(file -> file.alignedObjects().stream()).toList();
        }
    }

    /** Performs the actual admitted SDK task once; no I/O is opened by construction. */
    synchronized Result execute(Runnable requireActive) throws IOException {
        Objects.requireNonNull(requireActive);
        if (started || closing) throw new IllegalStateException("Paimon SDK stage has already started or closed");
        started = true;
        Runnable active = () -> requireRunning(requireActive);
        active.run();
        if (keyed instanceof MowInput mow) {
            requireMowOriginal(mow);
        } else if (keyed instanceof FixedKeyInput fixed) {
            fixed.original().requireOriginal(table, parent);
        } else if (keyed instanceof LookupMorInput lookup) {
            lookup.original().requireOriginal(table, parent);
        } else if (!(keyed instanceof DynamicHashInput)) {
            PaimonCompactionStageMessage.requireOriginalInputs(table, parent, expected, partition, bucket, totalBuckets,
                    inputs);
        }
        var original = measureOriginal(active);
        active.run();
        try {
            // Own the SDK executor explicitly. The default SDK close calls
            // shutdownNow but does not itself await termination.
            compactExecutor = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(1));
            spill = new IOManagerImpl(spillDirectory.toString());
            // Reopen the admitted bucket with compaction enabled, including write-only ingestion.
            // The SDK can promote a single pending file or settle a full group.
            var writerTable = writerTable();
            writer = writerTable.newWrite(commitUser);
            writer.withCompactExecutor(compactExecutor).withIOManager(spill);
            if (table.bucketMode() == BucketMode.HASH_FIXED || keyed instanceof DynamicHashInput) {
                // SDK default restore searches mutable filesystem snapshots.
                // The admitted catalog-backed source exposes the exact parent only.
                writer.withWriteRestore(new FileSystemWriteRestore(writerTable.coreOptions(),
                        writerTable.snapshotManager(), writerTable.store().newScan(),
                        writerTable.store().newIndexFileHandler(), parent.id()));
            }
            var encoded = executeWriter(active);
            var produced = measureProduced(encoded, active);
            active.run();
            return new Result(encoded, original, produced, java.util.Optional.ofNullable(lookupEffect));
        } catch (RuntimeException | Error failure) {
            throw failure;
        } catch (IOException failure) {
            throw failure;
        } catch (Exception failure) {
            throw sdkFailure("Paimon SDK append compaction failed", failure);
        }
    }

    private FileStoreTable writerTable() {
        if (keyed instanceof LookupMorInput) {
            // The official LOOKUP worker has different changelog semantics from force-rewrite fixed MOW.
            return table.copy(Map.of(CoreOptions.WRITE_ONLY.key(), "false"));
        }
        return algorithm == PaimonCompactionPlanAlgorithm.COMPLETE_GROUP
                && (table.bucketMode() == BucketMode.HASH_FIXED || keyed instanceof DynamicHashInput)
                ? table.copy(Map.of(CoreOptions.WRITE_ONLY.key(), "false",
                        CoreOptions.COMPACTION_FORCE_REWRITE_ALL_FILES.key(), "true")) : table;
    }

    private PaimonCompactionGroupBudget.Inventory measureProduced(PaimonCompactionStageMessage.Encoded encoded,
            Runnable active) throws IOException {
        if (lookupEffect != null) {
            return budget.measureMowOutput(table.fileIO(), lookupOutputs(lookupEffect), active);
        }
        return keyed instanceof MowInput ? budget.measureMowOutput(table.fileIO(),
                encoded.mow().orElseThrow().effect().physicalOutputs(), active)
                : budget.measureOutput(table.fileIO(), encoded.produced(), active);
    }

    private static List<org.pangrova.protocol.catalog.CatalogObjectMembership.Required> lookupOutputs(
            PaimonLookupMorCompactionEffect.Verified effect) {
        var physical = new ArrayList<>(effect.data());
        physical.addAll(effect.changelog());
        physical.addAll(effect.indexes());
        return List.copyOf(physical);
    }

    private PaimonCompactionGroupBudget.Inventory measureOriginal(Runnable active) throws IOException {
        if (keyed instanceof MowInput mow) {
            return budget.measureMowInput(table.fileIO(), mow.group().inputs(), active);
        }
        if (keyed instanceof LookupMorInput lookup) {
            return budget.measureMowInput(table.fileIO(), lookup.group().inputs(), active);
        }
        var data = budget.measureInput(table.fileIO(), expected, active);
        if (!(keyed instanceof DynamicHashInput dynamic)) return data;
        var indexes = budget.measureMowInput(table.fileIO(), dynamic.original().bucketIndexes().get(bucket), active);
        if (indexes.physicalObjects() > budget.maxInputObjects() - data.physicalObjects()
                || indexes.bytes() > budget.maxInputBytes() - data.bytes()) {
            throw new IOException("Dynamic Paimon cut exceeds the combined original data and hash index budget");
        }
        return new PaimonCompactionGroupBudget.Inventory(data.physicalObjects() + indexes.physicalObjects(),
                data.bytes() + indexes.bytes());
    }

    private void requireMowOriginal(MowInput mow) throws IOException {
        var original = mow.group();
        if (!original.tableRoot().equals(table.location().toString()) || original.snapshotId() != parent.id()
                || original.schemaId() != parent.schemaId() || !PaimonRetainedMowScan.supports(table)) {
            throw new IOException("MOW stage differs from its original immutable SDK cohort");
        }
    }

    private PaimonCompactionStageMessage.Encoded executeWriter(Runnable active) throws Exception {
        active.run();
        if (keyed instanceof MowInput mow) {
            if (!(writer.getWrite() instanceof KeyValueFileStoreWrite)) {
                throw new IOException("Paimon SDK writer differs from the qualified fixed MOW stage");
            }
            var message = compactBucket();
            active.run();
            return PaimonCompactionStageMessage.encodeMow(table, parent, mow.group(), message, spill,
                    mow.maxRowBytes(), active);
        }
        if (keyed instanceof FixedKeyInput fixed) {
            if (!(writer.getWrite() instanceof KeyValueFileStoreWrite)) {
                throw new IOException("Paimon SDK writer differs from the qualified fixed-key stage");
            }
            var message = compactBucket();
            active.run();
            return PaimonCompactionStageMessage.encodeFixedPrimaryKey(table, parent, fixed.original(), bucket,
                    message, spill, fixed.maxRowBytes(), active);
        }
        if (keyed instanceof DynamicHashInput dynamic) {
            if (!(writer.getWrite() instanceof KeyValueFileStoreWrite)) {
                throw new IOException("Paimon SDK writer differs from the qualified dynamic hash stage");
            }
            var message = compactBucket();
            active.run();
            return PaimonCompactionStageMessage.encodeDynamicHash(table, parent, dynamic.original(),
                    dynamic.group(), message, spill, dynamic.maxRowBytes(), active);
        }
        if (keyed instanceof LookupMorInput lookup) {
            if (!(writer.getWrite() instanceof KeyValueFileStoreWrite)) {
                throw new IOException("Paimon SDK writer differs from the qualified LOOKUP MOR stage");
            }
            var message = compactBucket();
            lookupEffect = PaimonLookupMorCompactionEffect.verify(table, parent, lookup.original(), lookup.group(),
                    message, budget.maxOutputObjects(), budget.maxOutputBytes(), active);
            var sdk = (org.apache.paimon.table.sink.CommitMessageImpl) message;
            PaimonLookupMorCompactionEffect.verifyLogicalRows(
                    table, parent, lookup.group(), lookupEffect, spill, lookup.maxRowBytes(), active);
            byte[] wire = PaimonCommitMessageCodec.encode(message);
            return new PaimonCompactionStageMessage.Encoded(wire,
                    org.pangrova.common.crypto.Sha256Digests.sha256Hex(wire), lookupEffect.removed(),
                    sdk.compactIncrement().compactAfter().stream()
                            .map(file -> PaimonCompactionMaintenance.buildDataFile(
                                    table, BinaryRow.EMPTY_ROW, bucket, totalBuckets, file)).toList());
        }
        if (!(writer.getWrite() instanceof BaseAppendFileStoreWrite append)) {
            throw new IOException("Paimon SDK writer differs from the plain append stage");
        }
        var message = compact(append);
        active.run();
        return PaimonCompactionStageMessage.encode(table, parent, expected, message);
    }

    private CommitMessage compact(BaseAppendFileStoreWrite append) throws Exception {
        if (algorithm == PaimonCompactionPlanAlgorithm.FIXED_SEQUENCE) {
            if (table.bucketMode() != BucketMode.HASH_FIXED) {
                throw new IOException("Paimon fixed sequence rewrite requires a fixed append bucket");
            }
            return PaimonFixedSequenceCompaction.rewrite(append, partition, bucket, totalBuckets, inputs);
        }
        if (table.bucketMode() == BucketMode.BUCKET_UNAWARE) {
            return new AppendCompactTask(partition, inputs).doCompact(table, append);
        }
        // Fixed buckets use the official full bucket writer, not the
        // partition-only AppendCompactTask (which always targets bucket zero).
        return compactBucket();
    }

    private CommitMessage compactBucket() throws Exception {
        boolean lookup = keyed instanceof MowInput mow && PaimonMowCompactionEffects.lookupPending(table, mow.group())
                || keyed instanceof LookupMorInput mor && PaimonLookupMorCompactionEffect.pending(table, mor.group());
        writer.compact(partition, bucket, !lookup);
        var messages = writer.prepareCommit().stream()
                .filter(message -> !(message instanceof CommitMessageImpl impl) || !impl.isEmpty()).toList();
        if (messages.size() != 1) {
            throw new IOException("Fixed Paimon bucket did not produce one exact compact effect");
        }
        return messages.get(0);
    }

    /** Cancellation is cooperative; the SDK may still be running until execute actually exits. */
    void requestCancellation() {
        cancellationRequested = true;
    }

    private void requireRunning(Runnable requireActive) {
        requireActive.run();
        if (cancellationRequested) {
            throw new CancellationException("Paimon SDK compaction cancellation requested");
        }
    }

    /**
     * Retry the same resources after an incomplete close; never discard an unresolved owner.
     *
     * <p>The writer borrows the executor and spill owner. Shutdown is only a request, not proof
     * that the executor has exited. Keep every still-borrowed resource until its owner is closed
     * and the actual executor termination is observed. A later close retries the remaining owners.
     * The bounded executor shutdown fallback is retained without treating it as a completed join.</p>
     */
    @Override
    public synchronized void close() throws IOException {
        closing = true;
        closeWriter();
        joinExecutor();
        closeSpill();
    }

    private void closeWriter() throws IOException {
        if (writer == null) return;
        try {
            writer.close();
            writer = null;
        } catch (Exception failure) {
            throw sdkFailure("Paimon SDK writer has not closed", failure);
        }
    }

    private void joinExecutor() throws IOException {
        if (compactExecutor == null) return;
        if (cancellationRequested) {
            compactExecutor.shutdownNow();
        } else {
            compactExecutor.shutdown();
        }
        try {
            if (!compactExecutor.awaitTermination(JOIN_TIMEOUT_SECONDS, TimeUnit.SECONDS)) {
                // The SDK pool is not a daemon pool: without a force-stop an unfinished compaction
                // task keeps running after the stage is abandoned and outlives the Worker task.
                compactExecutor.shutdownNow();
                throw new IOException("Paimon SDK compact executor has not exited");
            }
            compactExecutor = null;
        } catch (InterruptedException failure) {
            compactExecutor.shutdownNow();
            throw sdkFailure("Interrupted while joining the Paimon SDK compact executor", failure);
        }
    }

    private void closeSpill() throws IOException {
        if (spill == null) return;
        try {
            spill.close();
            spill = null;
        } catch (Exception failure) {
            throw sdkFailure("Paimon SDK spill owner has not closed", failure);
        }
    }

    private static IOException sdkFailure(String message, Exception failure) {
        if (failure instanceof InterruptedException) Thread.currentThread().interrupt();
        return new IOException(message, failure);
    }
}
