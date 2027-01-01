package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogBaselineComplete;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogRecord;
import org.pangrova.protocol.meta.v1.WorkerReadCut;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;

import static org.pangrova.metastore.client.WorkerRegistryIntentCodec.require;

/** Complete verified fixed remote catalog roster. It does not assert that local catalog handles were installed. */
@Internal
public final class VerifiedCoordinatorCatalogBaseline {
    private static final byte[] ROSTER_DOMAIN =
            "PANGROVA-META-CURRENT-CATALOG-ROSTER-V1\0".getBytes(StandardCharsets.US_ASCII);
    private static final int MAX_RELATIVE_KEY_BYTES = 4096;
    private static final int MAX_CELL_BYTES = 64 * 1024 + 24 + 32;
    private static final int GENERATION_PREFIX_BYTES = 9;
    private final WorkerReadCut cut;
    private final List<CoordinatorCatalogRecord> records;
    private final CoordinatorCatalogBaselineComplete complete;
    private final long localReadEpoch;
    private final MetaCallDeadline workflowDeadline;

    VerifiedCoordinatorCatalogBaseline(WorkerReadCut cut, Roster roster,
            CoordinatorCatalogBaselineComplete complete, MetaCallDeadline workflowDeadline) {
        this(MetaWireCodec.snapshot(cut, WorkerReadCut.parser()), roster.records,
                MetaWireCodec.snapshot(complete, CoordinatorCatalogBaselineComplete.parser()), 0, workflowDeadline);
    }

    private VerifiedCoordinatorCatalogBaseline(WorkerReadCut cut, List<CoordinatorCatalogRecord> records,
            CoordinatorCatalogBaselineComplete complete, long localReadEpoch, MetaCallDeadline workflowDeadline) {
        this.cut = cut;
        this.records = List.copyOf(records);
        this.complete = complete;
        this.localReadEpoch = localReadEpoch;
        this.workflowDeadline = workflowDeadline;
    }

    VerifiedCoordinatorCatalogBaseline boundToReadEpoch(long epoch) {
        if (epoch <= 0 || localReadEpoch != 0) {
            throw new IllegalArgumentException("Invalid local baseline read identity");
        }
        return new VerifiedCoordinatorCatalogBaseline(cut, records, complete, epoch, workflowDeadline);
    }

    public void requireLive() {
        workflowDeadline.requireLive();
    }

    /** Same original fixed monotonic workflow, narrowed to authenticated cut expiry. */
    public MetaCallDeadline workflowDeadline() { return workflowDeadline; }

    long localReadEpoch() { return localReadEpoch; }

    public WorkerReadCut cut() { return cut.toBuilder().build(); }

    public List<CoordinatorCatalogRecord> records() { return records; }

    CoordinatorCatalogBaselineComplete complete() { return complete.toBuilder().build(); }

    /** One streaming computation of the original exact server roster digest. */
    static final class Roster {
        private final int maximumRecords;
        private final long maximumBytes;
        private final ArrayList<CoordinatorCatalogRecord> records = new ArrayList<>();
        private final HashSet<String> names = new HashSet<>();
        private final MessageDigest digest = org.pangrova.common.crypto.Sha256Digests.sha256();
        private ByteString previous;
        private long storageBytes;
        private long messageBytes;

        Roster(int maximumRecords, long maximumBytes) {
            this.maximumRecords = maximumRecords;
            this.maximumBytes = maximumBytes;
            digest.update(ROSTER_DOMAIN);
        }

        int size() { return records.size(); }

        void add(CoordinatorCatalogRecord supplied, WorkerReadCut cut) {
            // Additional protobuf fields are preserved. They must fit across the whole read, not just one page.
            int encoded = supplied.getSerializedSize();
            require(records.size() < maximumRecords && encoded <= maximumBytes - messageBytes,
                    "Complete catalog roster exceeds local message bounds");
            var record = MetaWireCodec.snapshot(supplied, CoordinatorCatalogRecord.parser());
            var cell = record.getCanonicalCatalogCell();
            require(!record.getCatalogName().isBlank() && !record.getCatalogIncarnation().isBlank()
                    && record.hasDescriptorRevision() && record.getDescriptorRevision() > 0
                    && !cell.isEmpty() && cell.size() <= MAX_CELL_BYTES,
                    "Missing original exact current catalog cell");
            CoordinatorMembershipIntentCodec.nonzeroDigest(record.getDescriptorSha256());
            var verified = CatalogCellVerifier.verify(record);
            require(Long.compareUnsigned(verified.recordRevision(), cut.getApplied().getIndex()) <= 0,
                    "Catalog cell revision exceeds selected applied log");
            ByteString relative = verified.relativeCurrentKey();
            require(!relative.isEmpty() && relative.size() <= MAX_RELATIVE_KEY_BYTES
                    && names.add(record.getCatalogName())
                    && (previous == null || ByteString.unsignedLexicographicalComparator()
                            .compare(previous, relative) < 0),
                    "Duplicate or unordered exact current catalog cell");
            long stored = (long) GENERATION_PREFIX_BYTES + relative.size() + cell.size();
            require(stored <= maximumBytes - storageBytes, "Complete catalog roster exceeds local storage bounds");
            messageBytes += encoded;
            storageBytes += stored;
            frame(relative);
            frame(cell);
            previous = relative;
            records.add(record);
        }

        private void frame(ByteString value) {
            digest.update(ByteBuffer.allocate(Integer.BYTES).putInt(value.size()).array());
            for (var buffer : value.asReadOnlyByteBufferList()) digest.update(buffer);
        }

        ByteString finish() {
            digest.update(ByteBuffer.allocate(Long.BYTES).putLong(records.size()).array());
            return ByteString.copyFrom(digest.digest());
        }
    }
}
