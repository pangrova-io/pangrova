package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.FileStoreTableFactory;
import org.pangrova.connector.api.index.SnapshotDataFile;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.RawFile;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.SplitGenerator;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.TableStatistics;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.PaimonAcceptedRequest;
import org.pangrova.protocol.catalog.PaimonRetainedPublication;
import org.pangrova.protocol.catalog.PaimonRetainedFileRead;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.TreeMap;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Private append-only accepted-file scan. A completed file is a stable checkpoint, not a global
 * row ordinal or authority to access a provider URI. The caller must already own the retained
 * publication and keep that owner active until the reader drains. The current owner is checked
 * at each new operation and before successful completion; a check is not an in-flight drain
 * receipt. No public query route is enabled.
 */
@Internal
public final class PaimonRetainedFileScan implements AutoCloseable {
    private final PaimonCatalogAppendSession.AcceptedInput input;
    private final Prepared prepared;
    private final PaimonRetainedPublication publication;
    private final Consumer<PaimonRetainedPublication> requireOwner;
    private org.pangrova.connector.api.metadata.table.ConnectorReadSelection selection;
    private boolean closed;
    private boolean reading;

    private PaimonRetainedFileScan(PaimonCatalogAppendSession.AcceptedInput input, Prepared prepared,
            PaimonRetainedPublication publication,
            Consumer<PaimonRetainedPublication> requireOwner) {
        this.input = input;
        this.prepared = prepared;
        this.publication = publication;
        this.requireOwner = requireOwner;
    }

    /** Opaque publication-scoped identity of one complete immutable data file. */
    public record Split(String id, long rows) {
        public Split {
            if (!Sha256Digests.isSha256Hex(id) || rows < 0) {
                throw new IllegalArgumentException("Invalid retained Paimon file split");
            }
        }
    }

    /**
     * Reconcile the complete admitted manifest and SDK plan once per reader execution. The
     * returned session owns its exact filesystem input, not the caller's durable publication owner.
     * The borrowed validator must check the original owner and exact publication against current authority;
     * neither the supplied accepted request nor previously discovered splits are a read grant.
     */
    public static PaimonRetainedFileScan open(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores,
            Consumer<PaimonRetainedPublication> requireOwner) throws IOException {
        return open(accepted, location, requireOwner, () -> {},
                () -> PaimonCatalogAppendSession.openAccepted(accepted, members, location, stores));
    }

    static PaimonRetainedFileScan openOrdered(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members, ObjectLocation location,
            Supplier<ObjectStoreAccessorProvider> stores,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint) throws IOException {
        return open(accepted, location, requireOwner, checkpoint,
                () -> PaimonCatalogAppendSession.openOrderedAccepted(accepted, members, location, stores, checkpoint));
    }

    static PaimonRetainedFileScan openPaged(PaimonAcceptedRequest accepted,
            Iterator<CatalogObjectMembership.Receipt> members,
            java.util.function.Function<String, java.util.Optional<CatalogObjectMembership.Receipt>> member,
            ObjectLocation location, Supplier<ObjectStoreAccessorProvider> stores,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint) throws IOException {
        return open(accepted, location, requireOwner, checkpoint, true,
                () -> PaimonCatalogAppendSession.openPointAccepted(accepted, members, location, stores, checkpoint,
                        () -> requireOwner.accept(accepted.accepted()), member));
    }

    @FunctionalInterface
    private interface AcceptedInputOpen {
        PaimonCatalogAppendSession.AcceptedInput open() throws IOException;
    }

    private static PaimonRetainedFileScan open(PaimonAcceptedRequest accepted, ObjectLocation location,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint, AcceptedInputOpen inputOpen)
            throws IOException {
        return open(accepted, location, requireOwner, checkpoint, false, inputOpen);
    }

    private static PaimonRetainedFileScan open(PaimonAcceptedRequest accepted, ObjectLocation location,
            Consumer<PaimonRetainedPublication> requireOwner, Runnable checkpoint, boolean segmented,
            AcceptedInputOpen inputOpen) throws IOException {
        checkpoint.run();
        var publication = Objects.requireNonNull(accepted, "accepted publication").accepted();
        var owner = Objects.requireNonNull(requireOwner, "retained owner validation");
        PaimonCatalogAppendSession.requireRetainedRoute(publication.root().scope(), location);
        owner.accept(publication);
        checkpoint.run();
        var input = inputOpen.open();
        try {
            checkpoint.run();
            var prepared = prepare(accepted, input, location, checkpoint, segmented);
            owner.accept(publication);
            checkpoint.run();
            return new PaimonRetainedFileScan(input, prepared, publication, owner);
        } catch (IOException | RuntimeException | Error failure) {
            try {
                input.close();
            } catch (IOException | RuntimeException | Error close) {
                failure.addSuppressed(close);
            }
            throw failure;
        }
    }

    /** Exact already selected schema and physical publication identity for private protected compilation. */
    public synchronized org.pangrova.connector.api.metadata.table.ConnectorReadSelection readSelection() {
        requireActiveOwner();
        if (selection == null) {
            var selected = PaimonRetainedReadSelection.from(publication, prepared.table(), prepared.statistics());
            requireActiveOwner();
            selection = selected;
        }
        return selection;
    }

    synchronized org.apache.paimon.types.RowType rowType() {
        requireActiveOwner();
        return prepared.table().rowType();
    }

    /** A detached single-file split, admitted only after the complete SDK plan and closure agree. */
    record ScalarFile(SnapshotDataFile file, DataSplit split, PaimonRetainedObjects.Member original) {}

    synchronized List<ScalarFile> scalarFiles(Runnable checkpoint) throws IOException {
        requireActiveOwner();
        var inventory = input.io().retainedInventory();
        var result = new ArrayList<ScalarFile>();
        for (var split : prepared.ordered()) {
            checkpoint.run();
            var file = requireFile(split);
            var raw = file.raw();
            var original = inventory.findMember(raw.path()).orElseThrow();
            var selected = singleFile(file.sdk(), file.metadata());
            if (!original.revision().equals(file.revision())
                    || !selected.convertToRawFiles().orElseThrow().equals(List.of(raw))
                    || !"parquet".equalsIgnoreCase(file.metadata().fileFormat())) {
                throw new IOException("Scalar Paimon source differs from the accepted Parquet revision");
            }
            result.add(new ScalarFile(new SnapshotDataFile(raw.path(), raw.rowCount(), raw.fileSize(), "parquet"),
                    selected, original));
        }
        requireActiveOwner();
        return List.copyOf(result);
    }

    /** Whole files in canonical URI order for deterministic file checkpointing, not SQL row order. */
    public synchronized List<Split> splits() {
        requireActiveOwner();
        return prepared.ordered();
    }

    /**
     * Project the same accepted SDK file onto the existing Native descriptor. This is private
     * preparation evidence only; the ordinary task/JNI gate remains closed, and the caller
     * retains its original publication owner. No URI or version is selected from caller data.
     */
    public synchronized org.pangrova.protocol.v2.DataSplit nativeSplit(Split expected,
            SourceCatalogDeclaration catalog) {
        requireActiveOwner();
        var descriptor = nativeDescriptor(requireFile(expected), catalog);
        requireActiveOwner();
        return descriptor;
    }

    /** Candidate for exact membership-row lookup and a separately qualified Worker range read. */
    public synchronized PaimonRetainedFileRead.Candidate nativeCandidate(Split expected,
            SourceCatalogDeclaration catalog) {
        requireActiveOwner();
        var candidate = nativeCandidate(requireFile(expected), catalog);
        requireActiveOwner();
        return candidate;
    }

    /**
     * Reconcile and transfer at most one immutable descriptor cohort at a time.
     * The live retained owner and checkpoint surround each metadata operation, including the callback.
     * A failed or incomplete visit never certifies the SDK's complete inventory.
     */
    synchronized void visitNativeCandidates(SourceCatalogDeclaration catalog, Runnable checkpoint,
            Consumer<List<PaimonRetainedFileRead.Candidate>> visitor) {
        Objects.requireNonNull(checkpoint);
        Objects.requireNonNull(visitor);
        var ordered = prepared.ordered();
        requireActiveOwner();
        for (int start = 0; start < ordered.size(); start += PaimonRetainedFileRead.MAX_BATCH) {
            checkpoint.run();
            requireActiveOwner();
            int end = Math.min(ordered.size(), start + PaimonRetainedFileRead.MAX_BATCH);
            var batch = new ArrayList<PaimonRetainedFileRead.Candidate>(end - start);
            for (int index = start; index < end; index++) {
                checkpoint.run();
                batch.add(nativeCandidate(requireFile(ordered.get(index)), catalog));
            }
            checkpoint.run();
            visitor.accept(List.copyOf(batch));
            checkpoint.run();
            requireActiveOwner();
        }
        checkpoint.run();
        requireActiveOwner();
    }

    private PaimonRetainedFileRead.Candidate nativeCandidate(File file, SourceCatalogDeclaration catalog) {
        return new PaimonRetainedFileRead.Candidate(file.ordinal(), nativeDescriptor(file, catalog));
    }

    private org.pangrova.protocol.v2.DataSplit nativeDescriptor(File file, SourceCatalogDeclaration catalog) {
        return PaimonRetainedNativeSplit.prepare(publication, prepared.table(), file.sdk(), file.metadata(),
                file.raw(), file.revision(), catalog);
    }

    /**
     * Read only one admitted whole-file split using the retained schema and provider revision.
     * Consumers must copy reused SDK rows and commit a checkpoint only after successful return.
     * The plan is retained across successive files; reopening revalidates the accepted closure.
     */
    public synchronized void read(Split expected, Consumer<InternalRow> consumer) throws Exception {
        Objects.requireNonNull(expected);
        Objects.requireNonNull(consumer);
        requireActiveOwner();
        if (reading) throw new IllegalStateException("Paimon scan already has an active reader");
        var file = requireFile(expected);
        reading = true;
        try {
            var split = singleFile(file.sdk(), file.metadata());
            if (split.dataFiles().size() != 1 || split.rowCount() != expected.rows()
                    || !split.convertToRawFiles().orElseThrow().equals(List.of(file.raw()))) {
                throw new IOException("SDK did not preserve the exact single-file selection");
            }
            try (var rows = prepared.builder().newRead().createReader(split).toCloseableIterator()) {
                PaimonCatalogAppendSession.readExactRows(rows, expected.rows(), consumer);
            }
            // Only an actual drained reader and a still-current owner can complete a file.
            // Revocation racing a callback may leave partial consumer effects, not a checkpoint.
            requireActiveOwner();
        } finally {
            reading = false;
        }
    }

    @Override public synchronized void close() throws IOException {
        if (reading) throw new IllegalStateException("Paimon scan cannot close from its active row callback");
        closed = true;
        // FileIO owns the terminal drain state. Do not turn a failed close into a
        // successful no-op on retry; also allow a genuine pending drain to finish.
        input.close();
    }

    static DataSplit singleFile(DataSplit original, DataFileMeta selected) {
        // The official SDK's public DataSplit builder preserves the same physical
        // partition/bucket context as filterDataFile, without rescanning every
        // sibling file on each completed-file checkpoint. No deletion file is admitted.
        return DataSplit.builder().withSnapshot(original.snapshotId()).withPartition(original.partition())
                .withBucket(original.bucket()).withBucketPath(original.bucketPath())
                .withTotalBuckets(original.totalBuckets()).withDataFiles(List.of(selected))
                .isStreaming(original.isStreaming()).rawConvertible(original.rawConvertible()).build();
    }

    private void requireOpen() {
        if (closed) throw new IllegalStateException("Paimon retained file scan is closed");
    }

    private void requireActiveOwner() {
        requireOpen();
        requireOwner.accept(publication);
    }

    private File requireFile(Split expected) {
        var file = prepared.byId().get(Objects.requireNonNull(expected).id());
        if (file == null || !file.identity().equals(expected)) {
            throw new IllegalArgumentException("Split is not in this accepted Paimon publication");
        }
        return file;
    }

    /** Execution-local SDK objects never enter persisted identities or public plan bytes. */
    private record File(Split identity, DataSplit sdk, DataFileMeta metadata, RawFile raw,
            ExactObjectRevision revision, long ordinal) {}

    /** The accepted inventory's canonical URI order defines its immutable membership ordinals. */
    private record IndexedReceipt(CatalogObjectMembership.Receipt receipt, long ordinal) {}

    private record Prepared(FileStoreTable table, ReadBuilder builder, List<Split> ordered, Map<String, File> byId,
            TableStatistics statistics) {
        Prepared {
            ordered = List.copyOf(ordered);
            byId = Map.copyOf(byId);
        }

        static Prepared of(FileStoreTable table, ReadBuilder builder, List<File> files) {
            var index = new HashMap<String, File>();
            long rows = 0;
            long bytes = 0;
            for (var file : files) {
                rows = Math.addExact(rows, file.identity().rows());
                bytes = Math.addExact(bytes, file.metadata().fileSize());
                if (index.putIfAbsent(file.identity().id(), file) != null) {
                    throw new IllegalStateException("Duplicate Paimon retained file identity");
                }
            }
            return new Prepared(table, builder, files.stream().map(File::identity).toList(), index,
                    new TableStatistics(rows, bytes, files.size(), Map.of()));
        }
    }

    private static Prepared prepare(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            ObjectLocation location, Runnable checkpoint, boolean segmented) throws IOException {
        checkpoint.run();
        Snapshot snapshot = input.loader().load().orElseThrow();
        checkpoint.run();
        var bound = PaimonRetainedSchema.open(input.head(), accepted.accepted().root().schemaFingerprint(), snapshot,
                input.io(), PaimonManifestClosure.Budget.maximum());
        return prepare(accepted, input, location, checkpoint, snapshot, bound, segmented);
    }

    private static Prepared prepare(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            ObjectLocation location, Runnable checkpoint, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            boolean segmented) throws IOException {
        checkpoint.run();
        var table = FileStoreTableFactory.create(input.io(), new Path(input.head().tableRoot()), bound.schema(),
                PaimonCatalogAppendSession.environment(input.loader(), null));
        var builder = table.newReadBuilder();
        PaimonSnapshotCommitPolicy.VerifiedSelection verified;
        Iterable<org.apache.paimon.table.source.Split> selected;
        if (segmented && table.primaryKeys().isEmpty()
                && PaimonManifestClosure.ordinaryCompaction(table.coreOptions())) {
            var slices = PaimonSnapshotCommitPolicy.segmentedSelection(
                    input.head(), snapshot, bound, input.io(), input.loader().compactionHistory(), checkpoint);
            verified = slices.proof();
            if (!verified.membership().matches(accepted.accepted())) {
                throw new IOException("Paimon SDK slices differ from the original accepted closure");
            }
            selected = sdkSlices(table, snapshot, verified, slices.sdkFiles(), checkpoint);
        } else {
            verified = PaimonCatalogAppendSession.requireAcceptedClosure(accepted, input, snapshot, bound, checkpoint);
            checkpoint.run();
            selected = builder.newScan().plan().splits();
        }
        var splits = reconcile(accepted.accepted(), snapshot, verified, selected, location, checkpoint);
        checkpoint.run();
        return Prepared.of(table, builder, splits);
    }

    private record PhysicalSlice(BinaryRow partition, int bucket, int totalBuckets) {}

    private static Iterable<org.apache.paimon.table.source.Split> sdkSlices(FileStoreTable table, Snapshot snapshot,
            PaimonSnapshotCommitPolicy.VerifiedSelection verified, Map<String, DataFileMeta> sdk,
            Runnable checkpoint) {
        var slices = new LinkedHashMap<PhysicalSlice, List<DataFileMeta>>();
        for (var receipt : verified.receipts()) {
            checkpoint.run();
            var file = verified.dataFiles().get(receipt.uri());
            if (file == null) continue;
            var slice = new PhysicalSlice(file.partition(), file.bucket(), file.totalBuckets());
            slices.computeIfAbsent(slice, ignored -> new ArrayList<>())
                    .add(Objects.requireNonNull(sdk.get(receipt.uri())));
        }
        // The verified manifest contributed exact original Metadata; the SDK owns split generation.
        // Iterate one physical group at a time without re-scanning the snapshot for each group.
        var generator = table.newSnapshotReader().splitGenerator();
        return () -> new Iterator<>() {
            private final Iterator<Map.Entry<PhysicalSlice, List<DataFileMeta>>> groups = slices.entrySet().iterator();
            private Iterator<org.apache.paimon.table.source.Split> splits =
                    List.<org.apache.paimon.table.source.Split>of().iterator();

            @Override public boolean hasNext() {
                while (!splits.hasNext() && groups.hasNext()) {
                    checkpoint.run();
                    var group = groups.next();
                    splits = splitSlice(table, snapshot, generator, group.getKey(), group.getValue()).iterator();
                    checkpoint.run();
                }
                return splits.hasNext();
            }

            @Override public org.apache.paimon.table.source.Split next() {
                if (!hasNext()) throw new NoSuchElementException();
                return splits.next();
            }
        };
    }

    private static List<org.apache.paimon.table.source.Split> splitSlice(FileStoreTable table, Snapshot snapshot,
            SplitGenerator generator, PhysicalSlice group, List<DataFileMeta> files) {
        var path = table.store().pathFactory().bucketPath(group.partition(), group.bucket()).toString();
        return generator.splitForBatch(files).stream().<org.apache.paimon.table.source.Split>map(split ->
                DataSplit.builder().withSnapshot(snapshot.id()).withPartition(group.partition())
                        .withBucket(group.bucket()).withBucketPath(path).withTotalBuckets(group.totalBuckets())
                        .withDataFiles(split.files).isStreaming(false).rawConvertible(split.rawConvertible).build())
                .toList();
    }

    /** Borrow an already-open original input; its caller retains the close and owner obligations. */
    static void readAcceptedRows(PaimonAcceptedRequest accepted, PaimonCatalogAppendSession.AcceptedInput input,
            ObjectLocation location, Snapshot snapshot, PaimonRetainedSchema.Bound bound,
            Consumer<PaimonRetainedPublication> owner, Consumer<InternalRow> rows) throws Exception {
        var publication = accepted.accepted();
        owner.accept(publication);
        var prepared = prepare(accepted, input, location, () -> {}, snapshot, bound, false);
        var scan = new PaimonRetainedFileScan(input, prepared, publication, owner);
        for (var split : scan.splits()) scan.read(split, rows);
        owner.accept(publication);
    }

    private static List<File> reconcile(PaimonRetainedPublication accepted, Snapshot snapshot,
            PaimonSnapshotCommitPolicy.VerifiedSelection verified,
            Iterable<org.apache.paimon.table.source.Split> sdk,
            ObjectLocation location, Runnable checkpoint) throws IOException {
        checkpoint.run();
        var primary = new HashMap<>(verified.dataFiles());
        var receipts = new HashMap<String, IndexedReceipt>();
        long ordinal = 0;
        for (var receipt : verified.receipts()) {
            checkpoint.run();
            if (primary.containsKey(receipt.uri())) receipts.put(receipt.uri(), new IndexedReceipt(receipt, ordinal));
            ordinal++;
        }
        var ordered = new TreeMap<String, File>((a, b) -> Arrays.compareUnsigned(
                a.getBytes(StandardCharsets.UTF_8), b.getBytes(StandardCharsets.UTF_8)));
        long rows = 0;
        for (var rawSplit : sdk) {
            checkpoint.run();
            var data = requireOrdinarySplit(rawSplit, accepted.snapshot());
            var files = data.dataFiles();
            var rawFiles = data.convertToRawFiles().orElseThrow();
            if (files.size() != rawFiles.size() || files.isEmpty()) {
                throw new IOException("SDK file selection does not match raw Paimon files");
            }
            long splitRows = 0;
            for (int i = 0; i < files.size(); i++) {
                checkpoint.run();
                var metadata = files.get(i);
                var raw = rawFiles.get(i);
                var declared = primary.remove(raw.path());
                var indexed = receipts.get(raw.path());
                if (indexed == null) throw new IOException("SDK Paimon file has no accepted immutable receipt");
                var receipt = indexed.receipt();
                requireFile(raw, metadata, declared, receipt, accepted.root().schemaId());
                var identity = identity(accepted, receipt, declared);
                String relative = receipt.uri().substring(accepted.root().scope().tableRoot().length() + 1);
                var revision = location.exactRevision(relative, receipt.version(), receipt.bytes());
                if (!Sha256Digests.equalSha256(receipt.namespaceId(), revision.scopeSha256())) {
                    throw new IOException("Paimon split differs from the original retained storage route");
                }
                ordered.put(raw.path(), new File(identity, data, metadata, raw, revision, indexed.ordinal()));
                splitRows = Math.addExact(splitRows, identity.rows());
            }
            if (splitRows != data.rowCount() || data.mergedRowCount().orElse(-1) != splitRows) {
                throw new IOException("SDK Paimon split row count differs from the retained manifest");
            }
            rows = Math.addExact(rows, splitRows);
        }
        if (!primary.isEmpty() || rows != snapshot.totalRecordCount()) {
            throw new IOException("SDK Paimon split plan lacks complete accepted file or row coverage");
        }
        return List.copyOf(ordered.values());
    }

    private static DataSplit requireOrdinarySplit(org.apache.paimon.table.source.Split split, long snapshot)
            throws IOException {
        if (!(split instanceof DataSplit data) || data.snapshotId() != snapshot
                || data.isStreaming() || !data.rawConvertible() || data.deletionFiles().isPresent()
                || data.indexFiles().isPresent()) {
            throw new IOException("SDK did not expose an ordinary exact Paimon file split");
        }
        return data;
    }

    private static void requireFile(RawFile raw, DataFileMeta metadata, PaimonManifestClosure.DataFile declared,
            CatalogObjectMembership.Receipt receipt, long schemaId) throws IOException {
        if (declared == null || receipt == null || raw.offset() != 0 || raw.length() != declared.bytes()
                || raw.fileSize() != declared.bytes() || receipt.bytes() != declared.bytes()
                || metadata.fileSize() != declared.bytes() || raw.rowCount() != declared.rows()
                || metadata.rowCount() != declared.rows() || declared.schemaId() != schemaId
                || raw.schemaId() != schemaId || metadata.schemaId() != schemaId
                || metadata.externalPath().isPresent()) {
            throw new IOException("SDK physical Paimon file differs from the retained manifest");
        }
    }

    private static Split identity(PaimonRetainedPublication publication, CatalogObjectMembership.Receipt receipt,
            PaimonManifestClosure.DataFile file) {
        var digest = Sha256Digests.sha256();
        var root = publication.root();
        var deployment = root.deployment();
        for (String part : List.of("pangrova-paimon-retained-file-v1", deployment.catalog(),
                deployment.incarnation(), Long.toString(deployment.revision()), root.tenant(),
                root.tableUuid().toString(), root.branch(), publication.revision().toString(),
                Long.toString(publication.snapshot()), publication.fingerprint(),
                publication.membershipSha256(), root.schemaFingerprint(), receipt.namespaceId(),
                receipt.uri(), receipt.version(), receipt.sha256(), Long.toString(receipt.bytes()),
                Long.toString(file.rows()))) {
            field(digest, part);
        }
        return new Split(HexFormat.of().formatHex(digest.digest()), file.rows());
    }

    private static void field(MessageDigest digest, String part) {
        byte[] bytes = part.getBytes(StandardCharsets.UTF_8);
        digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        digest.update(bytes);
    }
}
