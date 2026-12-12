package org.pangrova.connector.paimon;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.disk.IOManagerImpl;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.memory.MemorySegment;
import org.apache.paimon.memory.MemorySegmentUtils;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.sort.BinaryExternalSortBuffer;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.utils.MutableObjectIterator;

import java.io.IOException;
import java.util.Arrays;

/**
 * Invocation-local SDK external ordering of exact physical bucket groups.
 * Only metadata from the original immutable SDK manifest selection is sorted. The accumulated
 * metadata is bounded here because the SDK sort accepts every row it is given; this does not bound
 * the total metadata required by the later atomic SDK commit.
 */
final class PaimonCompactionBucketPlan implements AutoCloseable {
    record Group(BinaryRow partition, int bucket, int totalBuckets) {}

    private final int arity;
    private final boolean resolvedPostpone;
    private final IOManagerImpl io;
    private final BinaryExternalSortBuffer sort;
    private final long budgetBytes;
    private long bufferedBytes;
    private MutableObjectIterator<BinaryRow> rows;
    private final BinaryRow reuse;
    private byte[] previousPartition;
    private int previousBucket;
    private int previousTotalBuckets;
    // Remember only one original row, detached from the SDK's reusable manifest buffers.
    private BinaryRow lastAddedPartition;
    private int lastAddedBucket;
    private int lastAddedTotalBuckets;

    PaimonCompactionBucketPlan(int arity, CoreOptions options, String tempDir) throws Exception {
        this(arity, options, tempDir, false);
    }

    private PaimonCompactionBucketPlan(int arity, CoreOptions options, String tempDir, boolean resolvedPostpone)
            throws Exception {
        this.arity = arity;
        this.resolvedPostpone = resolvedPostpone;
        this.reuse = new BinaryRow(resolvedPostpone ? 3 : 2);
        this.io = new IOManagerImpl(tempDir);
        try {
            var partition = DataTypes.FIELD(0, "partition_bytes", DataTypes.BYTES());
            var bucket = DataTypes.FIELD(1, "bucket", DataTypes.INT());
            var schema = resolvedPostpone
                    ? DataTypes.ROW(partition, bucket, DataTypes.FIELD(2, "total_buckets", DataTypes.INT()))
                    : DataTypes.ROW(partition, bucket);
            int[] order = resolvedPostpone ? new int[] {2, 0, 1} : new int[] {0, 1};
            long diskBytes = Math.min(options.writeBufferSpillDiskSize().getBytes(), PaimonWriteStage.MAX_SPOOL_BYTES);
            this.budgetBytes = diskBytes;
            this.sort = BinaryExternalSortBuffer.create(io, schema, order,
                    options.sortSpillBufferSize(), options.pageSize(), options.localSortMaxNumFileHandles(),
                    options.spillCompressOptions(), new MemorySize(diskBytes));
        } catch (Exception | Error failure) {
            try {
                io.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    static PaimonCompactionBucketPlan open(FileStoreTable table, Snapshot source, String tempDir) throws Exception {
        return open(table, source, tempDir, false);
    }

    /** Same SDK real level-zero selection as PostponeUtils, with the complete original layout key. */
    static PaimonCompactionBucketPlan openResolvedPostpone(FileStoreTable table, Snapshot source, String tempDir)
            throws Exception {
        return open(table, source, tempDir, true);
    }

    private static PaimonCompactionBucketPlan open(FileStoreTable table, Snapshot source, String tempDir,
            boolean resolvedPostpone) throws Exception {
        var plan = new PaimonCompactionBucketPlan(table.partitionKeys().size(), table.coreOptions(), tempDir,
                resolvedPostpone);
        try {
            var scan = table.store().newScan().withSnapshot(source).withKind(ScanMode.ALL);
            if (resolvedPostpone) scan.onlyReadRealBuckets().dropStats();
            var entries = scan.readFileIterator();
            while (entries.hasNext()) {
                var entry = entries.next();
                if (entry.kind() != FileKind.ADD) {
                    throw new IllegalStateException("Paimon current snapshot scan returned an unresolved file effect");
                }
                if (!resolvedPostpone) {
                    plan.add(entry.partition(), entry.bucket());
                } else if (entry.bucket() >= 0 && entry.totalBuckets() > 0 && entry.file().level() == 0) {
                    plan.add(entry.partition(), entry.bucket(), entry.totalBuckets());
                }
            }
            plan.finish();
            return plan;
        } catch (Exception | Error failure) {
            try {
                plan.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    void add(BinaryRow partition, int bucket) throws IOException {
        add(partition, bucket, 0);
    }

    private void add(BinaryRow partition, int bucket, int totalBuckets) throws IOException {
        if (rows != null || partition.getFieldCount() != arity) {
            throw new IllegalStateException("Paimon bucket plan has already been sealed or its partition differs");
        }
        // Charge every original observation, even an adjacent duplicate which
        // need not be written to the sort. This does not broaden the input budget.
        int size = partition.getSizeInBytes();
        bufferedBytes += (long) size + Integer.BYTES * (resolvedPostpone ? 2 : 1);
        if (bufferedBytes > budgetBytes) {
            throw new IOException("Paimon ordinary compaction bucket metadata exceeded its "
                    + budgetBytes + " byte sort budget");
        }
        if (lastAddedPartition != null && lastAddedBucket == bucket && lastAddedTotalBuckets == totalBuckets
                && lastAddedPartition.equals(partition)) {
            return;
        }
        // Preserve exactly the SDK BinaryRow identity, including nulls and
        // non-string partition types. Never use path formatting as identity.
        byte[] encoded = MemorySegmentUtils.copyToBytes(partition.getSegments(), partition.getOffset(), size);
        sort.write(resolvedPostpone ? GenericRow.of(encoded, bucket, totalBuckets) : GenericRow.of(encoded, bucket));
        if (lastAddedPartition == null) lastAddedPartition = new BinaryRow(arity);
        lastAddedPartition.pointTo(MemorySegment.wrap(encoded), 0, encoded.length);
        lastAddedBucket = bucket;
        lastAddedTotalBuckets = totalBuckets;
    }

    void finish() throws IOException {
        if (rows != null) throw new IllegalStateException("Paimon bucket plan has already been sealed");
        rows = sort.sortedIterator();
        lastAddedPartition = null;
    }

    Group next() throws IOException {
        if (rows == null) throw new IllegalStateException("Paimon bucket plan has not been sealed");
        for (var row = rows.next(reuse); row != null; row = rows.next(reuse)) {
            byte[] encoded = row.getBinary(0);
            int bucket = row.getInt(1);
            int totalBuckets = resolvedPostpone ? row.getInt(2) : 0;
            if (previousPartition != null && previousBucket == bucket && previousTotalBuckets == totalBuckets
                    && Arrays.equals(previousPartition, encoded)) {
                continue;
            }
            previousPartition = encoded;
            previousBucket = bucket;
            previousTotalBuckets = totalBuckets;
            var partition = new BinaryRow(arity);
            partition.pointTo(MemorySegment.wrap(encoded), 0, encoded.length);
            return new Group(partition, bucket, totalBuckets);
        }
        return null;
    }

    @Override
    public void close() throws Exception {
        try {
            sort.clear();
        } finally {
            io.close();
        }
    }
}
