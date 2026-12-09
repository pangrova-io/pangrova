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
    record Group(BinaryRow partition, int bucket) {}

    private final int arity;
    private final IOManagerImpl io;
    private final BinaryExternalSortBuffer sort;
    private final long budgetBytes;
    private long bufferedBytes;
    private MutableObjectIterator<BinaryRow> rows;
    private final BinaryRow reuse = new BinaryRow(2);
    private byte[] previousPartition;
    private int previousBucket;

    PaimonCompactionBucketPlan(int arity, CoreOptions options, String tempDir) throws Exception {
        this.arity = arity;
        this.io = new IOManagerImpl(tempDir);
        try {
            var schema = DataTypes.ROW(DataTypes.FIELD(0, "partition_bytes", DataTypes.BYTES()),
                    DataTypes.FIELD(1, "bucket", DataTypes.INT()));
            long diskBytes = Math.min(options.writeBufferSpillDiskSize().getBytes(), PaimonWriteStage.MAX_SPOOL_BYTES);
            this.budgetBytes = diskBytes;
            this.sort = BinaryExternalSortBuffer.create(io, schema, new int[] {0, 1},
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
        var plan = new PaimonCompactionBucketPlan(table.partitionKeys().size(), table.coreOptions(), tempDir);
        try {
            var entries = table.store().newScan().withSnapshot(source).withKind(ScanMode.ALL).readFileIterator();
            while (entries.hasNext()) {
                var entry = entries.next();
                if (entry.kind() != FileKind.ADD) {
                    throw new IllegalStateException("Paimon current snapshot scan returned an unresolved file effect");
                }
                plan.add(entry.partition(), entry.bucket());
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
        if (rows != null || partition.getFieldCount() != arity) {
            throw new IllegalStateException("Paimon bucket plan has already been sealed or its partition differs");
        }
        // Preserve exactly the SDK BinaryRow identity, including nulls and
        // non-string partition types. Never use path formatting as identity.
        byte[] encoded = MemorySegmentUtils.copyToBytes(partition.getSegments(), partition.getOffset(),
                partition.getSizeInBytes());
        // The SDK buffer spills on its own and only reports an oversized single row, so its return
        // value cannot report this budget; the accumulated metadata size is the honest bound.
        bufferedBytes += (long) encoded.length + Integer.BYTES;
        if (bufferedBytes > budgetBytes) {
            throw new IOException("Paimon ordinary compaction bucket metadata exceeded its "
                    + budgetBytes + " byte sort budget");
        }
        sort.write(GenericRow.of(encoded, bucket));
    }

    void finish() throws IOException {
        if (rows != null) throw new IllegalStateException("Paimon bucket plan has already been sealed");
        rows = sort.sortedIterator();
    }

    Group next() throws IOException {
        if (rows == null) throw new IllegalStateException("Paimon bucket plan has not been sealed");
        for (var row = rows.next(reuse); row != null; row = rows.next(reuse)) {
            byte[] encoded = row.getBinary(0);
            int bucket = row.getInt(1);
            if (previousPartition != null && previousBucket == bucket && Arrays.equals(previousPartition, encoded)) {
                continue;
            }
            previousPartition = encoded;
            previousBucket = bucket;
            var partition = new BinaryRow(arity);
            partition.pointTo(MemorySegment.wrap(encoded), 0, encoded.length);
            return new Group(partition, bucket);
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
