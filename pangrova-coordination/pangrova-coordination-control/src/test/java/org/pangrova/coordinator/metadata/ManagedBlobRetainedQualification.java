package org.pangrova.coordinator.metadata;

import com.google.protobuf.ByteString;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetControlPlane;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.CatalogExecutionBinding;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.ScanPartitionDetail;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.security.DigestOutputStream;
import java.util.HexFormat;
import java.util.List;
import java.util.OptionalLong;

/** Test-only ordinary read of the fixture's SDK-stable rows, after its snapshot hold. */
public final class ManagedBlobRetainedQualification {
    private static final int WINDOW_BYTES = 32 * 1024;

    public record RangeRead(long offset, long bytes, String sha256) {}

    public record Read(long bytes, String sha256, List<RangeRead> ranges, long partitionId) {
        public Read {
            ranges = List.copyOf(ranges);
        }
    }

    private ManagedBlobRetainedQualification() {}

    public static Read read(NativeDatasetControlPlane nativeControl, ConnectorSession session, SourceTableKey key,
            SnapshotPinOwner owner, AcceptedSourceSnapshot snapshot, int fieldId) throws IOException {
        return read(nativeControl, session, key, owner, snapshot, fieldId, 0, 1);
    }

    /** Read a selected initial or appended stable row through the actual retained SDK snapshot. */
    public static Read read(NativeDatasetControlPlane nativeControl, ConnectorSession session, SourceTableKey key,
            SnapshotPinOwner owner, AcceptedSourceSnapshot snapshot, int fieldId, int stableRowId,
            int expectedFragments) throws IOException {
        if (!(nativeControl instanceof WorkerNativeDatasetControl worker)) {
            throw new IllegalStateException("Independent Blob fixture requires the actual Worker control plane");
        }
        var budget = org.pangrova.connector.api.metadata.SplitPlanningBudget.standard();
        long originalGrant = budget.encodedMetadata().remainingBytes();
        var page = worker.scanPartitions(
                session, snapshot, OptionalLong.empty(), Math.max(2, expectedFragments), budget);
        // This helper runs against the genuine packaged Native SDK and
        // retained provider, never against a fabricated byte receipt.
        long consumed = originalGrant - budget.encodedMetadata().remainingBytes();
        if (consumed < snapshot.manifestSize()
                || consumed > org.pangrova.protocol.catalog.NativeRetainedManifestScan.MAX_METADATA_BYTES) {
            throw new IllegalStateException("Retained manifest scan did not settle its actual stage byte grant");
        }
        if (page.totalPartitions() != expectedFragments || page.partitions().size() != expectedFragments
                || page.nextAfter().isPresent() || page.partitions().stream().anyMatch(part -> part.physicalRows() != 1)
                || stableRowId < 0 || stableRowId >= expectedFragments) {
            throw new IllegalStateException("Managed Blob fixture requires exact one-row SDK fragments");
        }
        var partition = page.partitions().get(stableRowId);
        var catalog = CatalogExecutionBinding.parseFrom(page.serializedCatalogBinding());
        var descriptor = ScanPartitionDetail.newBuilder().setPartitionId(partition.id())
                .setPhysicalRows(partition.physicalRows()).setManifestSha256(checksum(page.manifestSha256()))
                .setPhysicalSchemaSha256(checksum(page.schemaFingerprint()))
                .setAcceptedSnapshot(SourceSnapshotCodec.encode(snapshot, catalog)).build();
        // Each generation appends a single fragment in the official stable-row-ID domain.
        // Native descriptor planning independently confirms the row identity; never infer it from the Blob bytes.
        var cell = worker.openRetainedBlobCell(session, key, owner, snapshot, descriptor, 0, stableRowId, fieldId);
        return verifyRanges(cell,session,partition.id());
    }

    /** Same stream/partial/seek assertions using the actually held foreground Meta reader and original Native plan. */
    public static Read readOriginal(WorkerNativeDatasetControl.OriginalExtentReader reader,ConnectorSession session,int field,
            int stableRow,int fragments)throws IOException {
        var w=new org.pangrova.protocol.catalog.NativeDatasetReadReceiptPort.BlobWindow("payload",stableRow,0,0);
        var cell=reader.logicalCell(w,fragments);
        if(cell.field()!=field)throw new IllegalStateException("Not the selected original physical column");
        return verifyRanges(cell,session,cell.partition());
    }

    private static Read verifyRanges(WorkerNativeDatasetControl.QualifiedRangeCell cell,ConnectorSession session,long partition)throws IOException {
        if (cell.isNull()) throw new IllegalStateException("Published fixture Blob is null");
        // These deliberately non-aligned, out-of-order media windows exercise
        // the ordinary exact seek/read path in the separately packaged Native SDK.
        // The fixture's full media remains 4 windows, above the inline cutoff.
        if (cell.size() != 4L * WINDOW_BYTES) {
            throw new IllegalStateException("Retained media fixture has a different original size");
        }
        long tailOffset = cell.size() - WINDOW_BYTES - 17;
        var tail = digestRange(cell, session, tailOffset, WINDOW_BYTES + 17);
        long middleOffset = WINDOW_BYTES - 13;
        var middle = readResumedRange(cell, session, middleOffset, 2L * WINDOW_BYTES + 31, 4099);
        var seek = readAfterSkip(cell, session, 2L * WINDOW_BYTES + 11, WINDOW_BYTES / 2 + 7);
        var random = readRandomRange(cell, session, seek.offset(), seek.bytes());
        if (!random.equals(seek)) {
            throw new IllegalStateException("Independent seekable Blob range differs from the original bytes");
        }

        var digest = Sha256Digests.sha256();
        long prefixSize = Math.min(cell.size(), WINDOW_BYTES);
        if (cell.transfer(session, 0, prefixSize, WINDOW_BYTES, OutputStream.nullOutputStream()) != prefixSize) {
            throw new IllegalStateException("Retained Blob pushed prefix differs");
        }
        // A prefix consumer can close without materializing or draining the rest of the media.
        if (cell.size() > 0) {
            try (var prefix = cell.openStream(session, 0, cell.size(), WINDOW_BYTES)) {
                if (prefix.read() < 0) throw new IllegalStateException("Retained Blob prefix differs");
            }
        }
        long copied;
        try (var stream = cell.openStream(session, 0, cell.size(), WINDOW_BYTES);
             var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            copied = stream.transferTo(sink);
            if (copied != cell.size()) throw new IllegalStateException("Retained Blob extent differs");
        }
        return new Read(copied, HexFormat.of().formatHex(digest.digest()), List.of(tail, middle, seek), partition);
    }

    /**
     * Same-version private qualification only; the caller needs the actual
     * accepted source hold, manifest partition and registered read Worker.
     * Unlike the original S3 fixture this never borrows a generic scan lease.
     */
    public static Read readQualifiedOss(NativeDatasetControlPlane nativeControl, ConnectorSession session,
            SourceTableKey key, SnapshotPinOwner owner, AcceptedSourceSnapshot snapshot,
            ScanPartitionDetail partition, int rowOffset, long stableRowId, int fieldId,
            WorkerInfo qualifiedWorker) throws IOException {
        if (!(nativeControl instanceof WorkerNativeDatasetControl worker)) {
            throw new IllegalStateException("Independent Blob fixture requires the actual Worker control plane");
        }
        var cell = worker.openQualifiedOssBlobCell(session, key, owner, snapshot, partition,
                rowOffset, stableRowId, fieldId, qualifiedWorker);
        if (cell.isNull()) throw new IllegalStateException("Retained fixture media must have a physical extent");
        var digest = Sha256Digests.sha256();
        long copied;
        try (var stream = cell.openStream(session, 0, cell.size(), WINDOW_BYTES);
             var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            copied = stream.transferTo(sink);
        }
        if (copied != cell.size()) throw new IllegalStateException("Retained Blob extent differs");
        return new Read(copied, HexFormat.of().formatHex(digest.digest()), List.of(), partition.getPartitionId());
    }

    private static RangeRead digestRange(WorkerNativeDatasetControl.QualifiedRangeCell cell, ConnectorSession session,
            long offset, long bytes) throws IOException {
        var digest = Sha256Digests.sha256();
        long copied;
        try (var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            copied = cell.transfer(session, offset, bytes, WINDOW_BYTES, sink);
        }
        if (copied != bytes) throw new IllegalStateException("Retained seek range extent differs");
        return new RangeRead(offset, copied, HexFormat.of().formatHex(digest.digest()));
    }

    private static RangeRead readResumedRange(WorkerNativeDatasetControl.QualifiedRangeCell cell, ConnectorSession session,
            long offset, long bytes, int resume) throws IOException {
        var digest = Sha256Digests.sha256();
        long copied;
        try (var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            // Close after a partial application read and reopen precisely the
            // remaining original interval; there is no implicit full-media replay.
            try (var stream = cell.openStream(session, offset, bytes, WINDOW_BYTES)) {
                byte[] prefix = stream.readNBytes(resume);
                if (prefix.length != resume) throw new IllegalStateException("Retained seek prefix differs");
                sink.write(prefix);
            }
            try (var remainder = cell.openStream(session, offset + resume, bytes - resume, WINDOW_BYTES)) {
                copied = resume + remainder.transferTo(sink);
            }
        }
        if (copied != bytes) throw new IllegalStateException("Retained seek resumed extent differs");
        return new RangeRead(offset, copied, HexFormat.of().formatHex(digest.digest()));
    }

    private static RangeRead readAfterSkip(WorkerNativeDatasetControl.QualifiedRangeCell cell, ConnectorSession session,
            long offset, long bytes) throws IOException {
        var digest = Sha256Digests.sha256();
        long copied;
        try (var stream = cell.openStream(session, 0, offset + bytes, WINDOW_BYTES);
                var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest)) {
            // A normal media decoder advances its local cursor. Only the
            // subsequent exact range contributes bytes to this digest.
            stream.skipNBytes(offset);
            copied = stream.transferTo(sink);
        }
        if (copied != bytes) throw new IllegalStateException("Retained seek-after-skip extent differs");
        return new RangeRead(offset, copied, HexFormat.of().formatHex(digest.digest()));
    }

    private static RangeRead readRandomRange(WorkerNativeDatasetControl.QualifiedRangeCell cell, ConnectorSession session,
            long offset, long bytes) throws IOException {
        var digest = Sha256Digests.sha256();
        long copied = 0;
        try (var channel = cell.openChannel(session, 0, cell.size(), WINDOW_BYTES)) {
            // An ordinary media decoder reads a header, rewinds in the cached
            // window, visits another offset, then reads the selected payload.
            var header = ByteBuffer.allocate(17);
            channel.position(offset);
            if (channel.read(header) != header.capacity()) {
                throw new IllegalStateException("Retained random media header differs");
            }
            var rewind = ByteBuffer.allocate(4);
            channel.position(offset + 3);
            if (channel.read(rewind) != rewind.capacity()) {
                throw new IllegalStateException("Retained random media rewind differs");
            }
            for (int index = 0; index < rewind.capacity(); index++) {
                if (rewind.array()[index] != header.array()[index + 3]) {
                    throw new IllegalStateException("Retained cached rewind differs from the original header");
                }
            }
            channel.position(0);
            if (channel.read(ByteBuffer.allocate(1)) != 1) {
                throw new IllegalStateException("Retained random media prefix differs");
            }
            channel.position(offset);
            var buffer = ByteBuffer.allocate(4096);
            while (copied < bytes) {
                buffer.clear();
                buffer.limit((int) Math.min(buffer.capacity(), bytes - copied));
                int count = channel.read(buffer);
                if (count <= 0) throw new IllegalStateException("Retained random media extent differs");
                digest.update(buffer.array(), 0, count);
                copied += count;
            }
            channel.position(channel.size());
            if (channel.read(ByteBuffer.allocate(1)) != -1) {
                throw new IllegalStateException("Retained random media EOF differs");
            }
        }
        return new RangeRead(offset, copied, HexFormat.of().formatHex(digest.digest()));
    }

    private static Checksum checksum(byte[] digest) {
        return Checksum.newBuilder().setAlgorithm(Checksum.Algorithm.ALGORITHM_SHA256)
                .setDigest(ByteString.copyFrom(digest)).build();
    }
}
