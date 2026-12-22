package org.pangrova.connector.paimon;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.BucketMode;
import org.apache.paimon.table.FileStoreTable;
import org.pangrova.protocol.catalog.CatalogObjectMembership;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

/** Groups one frozen dynamic-hash inventory, without changing SDK bucket assignment or opening data files. */
final class PaimonDynamicHashBucketGroups {
    private PaimonDynamicHashBucketGroups() {}

    static List<PaimonCompactionInputGroup> plan(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, int maxFilesPerBucket, long maxBytesPerBucket,
            Runnable checkpoint) throws IOException {
        requireOriginal(table, parent, original, maxFilesPerBucket, maxBytesPerBucket);
        var result = new ArrayList<PaimonCompactionInputGroup>();
        for (int bucket : original.dataByBucket().keySet()) {
            checkpoint.run();
            group(original, bucket, maxFilesPerBucket, maxBytesPerBucket, checkpoint).ifPresent(result::add);
        }
        return List.copyOf(result);
    }

    static PaimonCompactionInputGroup requireGroup(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, int bucket, int maxFilesPerBucket,
            long maxBytesPerBucket, Runnable checkpoint) throws IOException {
        requireOriginal(table, parent, original, maxFilesPerBucket, maxBytesPerBucket);
        return group(original, bucket, maxFilesPerBucket, maxBytesPerBucket, checkpoint)
                .orElseThrow(() -> new IOException("Dynamic Paimon wire lacks a complete original hash bucket"));
    }

    record RetainedGroup(PaimonCompactionInputGroup group, PaimonCompactionGroupCodec.Encoded encoded,
            List<CatalogObjectMembership.ExactReceipt> members, long inputBytes) {
        RetainedGroup {
            members = List.copyOf(members);
        }
    }

    /** A selected bucket's complete original Worker input grant, using original provider versions only. */
    static RetainedGroup retainedGroup(FileStoreTable table, Snapshot parent,
            PaimonSnapshotCommitPolicy.VerifiedDynamicHash verified, int bucket,
            int maxFiles, long maxBytes, Runnable checkpoint) throws IOException {
        var original = verified.selected();
        var scope = verified.publication().root().scope();
        if (!(table.fileIO() instanceof PaimonSharedObjectFileIO retained)) {
            throw new IOException("Dynamic Paimon grant requires the original immutable shared FileIO");
        }
        retained.requireRetainedScope(scope);
        var group = requireGroup(table, parent, original, bucket, maxFiles, maxBytes, checkpoint);
        var selected = new ArrayList<CatalogObjectMembership.Required>();
        for (var member : original.dataByBucket().get(bucket)) {
            checkpoint.run();
            selected.addAll(member.alignedObjects());
        }
        selected.addAll(original.bucketIndexes().get(bucket));
        selected.sort(Comparator.comparing(CatalogObjectMembership.Required::uri));
        var seen = new HashSet<String>();
        var receipts = new ArrayList<CatalogObjectMembership.ExactReceipt>(selected.size());
        long bytes = 0;
        for (var object : selected) {
            checkpoint.run();
            var member = retained.admittedMember(object.uri());
            verified.requireOriginalVersion(object.uri(), member);
            var receipt = new CatalogObjectMembership.ExactReceipt(object.uri(), member.revision(), member.sha256());
            long actual = receipt.toMembershipReceipt(scope).bytes();
            if (!seen.add(object.uri()) || actual != object.expectedBytes()) {
                throw new IOException("Dynamic Paimon grant differs from its original exact input sizes");
            }
            bytes = accumulate(bytes, actual, maxBytes);
            receipts.add(receipt);
        }
        var wire = PaimonCompactionGroupCodec.encodeDynamicHash(parent, group);
        checkpoint.run();
        return new RetainedGroup(group, wire, receipts, bytes);
    }

    private static void requireOriginal(FileStoreTable table, Snapshot parent,
            PaimonManifestClosure.DynamicHashSelection original, int maxFiles, long maxBytes) throws IOException {
        if (table.bucketMode() != BucketMode.HASH_DYNAMIC || table.coreOptions().bucket() != -1
                || !original.tableRoot().equals(table.location().toString()) || original.snapshotId() != parent.id()
                || !original.snapshotUuid().equals(parent.uuid()) || maxFiles < 2
                || maxFiles > PaimonCompactionStageMessage.MAX_FILES || maxBytes <= 0) {
            throw new IOException("Dynamic Paimon grouping differs from the original qualified layout or budget");
        }
    }

    private static Optional<PaimonCompactionInputGroup> group(PaimonManifestClosure.DynamicHashSelection original,
            int bucket, int maxFiles, long maxBytes, Runnable checkpoint) throws IOException {
        var members = original.dataByBucket().get(bucket);
        if (members == null || members.size() < 2) return Optional.empty();
        var indexes = original.bucketIndexes().get(bucket);
        if (indexes == null || indexes.isEmpty() || members.size() > maxFiles - indexes.size()) {
            throw new IOException("Dynamic Paimon bucket and its hash index exceed the original object bound");
        }
        long bytes = 0;
        for (var index : indexes) {
            checkpoint.run();
            bytes = accumulate(bytes, index.expectedBytes(), maxBytes);
        }
        var files = new ArrayList<DataFileMeta>(members.size());
        for (var member : members) {
            checkpoint.run();
            if (!BinaryRow.EMPTY_ROW.equals(member.partition()) || member.totalBuckets() != -1
                    || member.rows() <= 0 || member.alignedObjects().size() != 1) {
                throw new IOException("Dynamic Paimon member lacks its original bounded hash bucket");
            }
            bytes = accumulate(bytes, member.bytes(), maxBytes);
            files.add(original.sdkFiles().get(member.uri()));
        }
        files.sort(Comparator.comparingLong(DataFileMeta::minSequenceNumber)
                .thenComparingLong(DataFileMeta::maxSequenceNumber).thenComparing(DataFileMeta::fileName));
        return Optional.of(new PaimonCompactionInputGroup(BinaryRow.EMPTY_ROW, bucket, -1, files));
    }

    private static long accumulate(long bytes, long addition, long limit) throws IOException {
        if (addition <= 0 || addition > limit - bytes) {
            throw new IOException("Dynamic Paimon bucket and its hash index exceed the original byte bound");
        }
        return bytes + addition;
    }
}
