package org.pangrova.metastore.client;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.metastore.client.codec.MetaWireCodec;
import org.pangrova.protocol.meta.v1.CoordinatorCatalogInvalidationRecord;
import org.pangrova.protocol.meta.v1.WorkerWatchPosition;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.security.MessageDigest;

/** Same selected WatchEvent envelope, catalog-only typed change. No catalog
 * provider pointer, permission, or cache-ready grant can be inferred here.
 */
@Internal
public final class CatalogEventVerifier {
    private static final int WATCH_EVENT_KIND = 29;
    private static final long CATALOG_WATCH_FEATURES = 32 | 256;
    private static final int MAX_CATALOG_EVENT_PAYLOAD = 8 + 24 + 1 + 2 * (2 + 2048) + 8 + 32;
    private static final int CATALOG_CHANGE_TAG = 2;

    private CatalogEventVerifier() {}

    public static final class VerifiedCatalogEvent {
        private final WorkerWatchPosition position;
        private final String name;
        private final String incarnation;
        private final long descriptorRevision;
        private final ByteString descriptorSha256;

        private VerifiedCatalogEvent(WorkerWatchPosition position, String name, String incarnation,
                long descriptorRevision, ByteString descriptorSha256) {
            this.position = MetaWireCodec.snapshot(position, WorkerWatchPosition.parser());
            this.name = name;
            this.incarnation = incarnation;
            this.descriptorRevision = descriptorRevision;
            this.descriptorSha256 = descriptorSha256;
        }

        public WorkerWatchPosition position() { return position.toBuilder().build(); }
        public String name() { return name; }
        public String incarnation() { return incarnation; }
        public long descriptorRevision() { return descriptorRevision; }
        public ByteString descriptorSha256() {
            return MetaWireCodec.snapshot(descriptorSha256);
        }
    }

    /** Require the exact original canonical event and complete producing LogId. */
    public static VerifiedCatalogEvent verify(CoordinatorCatalogInvalidationRecord wire) {
        if (!wire.hasPosition() || !wire.hasDescriptorRevision() || wire.getDescriptorRevision() <= 0) {
            throw invalid();
        }
        try {
            var envelope = CatalogCellVerifier.readEnvelope(wire.getCanonicalEvent(),
                    WATCH_EVENT_KIND, CATALOG_WATCH_FEATURES, MAX_CATALOG_EVENT_PAYLOAD);
            try (var in = new DataInputStream(new ByteArrayInputStream(envelope.payload()))) {
                long sequence = in.readLong();
                long term = in.readLong();
                long node = in.readLong();
                long index = in.readLong();
                var position = wire.getPosition();
                requirePosition(position, sequence, term, node, index, envelope.revision());
                if (in.readUnsignedByte() != CATALOG_CHANGE_TAG) throw invalid();
                String name = CatalogCellVerifier.text(in);
                String incarnation = CatalogCellVerifier.text(in);
                long revision = in.readLong();
                ByteString sha = ByteString.copyFrom(CatalogCellVerifier.exact(in, 32));
                if (in.read() != -1 || revision != wire.getDescriptorRevision()
                        || !name.equals(wire.getCatalogName()) || !incarnation.equals(wire.getCatalogIncarnation())
                        || MessageDigest.isEqual(sha.toByteArray(), new byte[32])
                        || !MessageDigest.isEqual(sha.toByteArray(), wire.getDescriptorSha256().toByteArray())) {
                    throw invalid();
                }
                return new VerifiedCatalogEvent(position, name, incarnation, revision, sha);
            }
        } catch (IOException | IllegalArgumentException malformed) {
            throw invalid();
        }
    }

    private static void requirePosition(WorkerWatchPosition position, long sequence, long term, long node,
            long index, long envelopeRevision) {
        var log = position.getProducingLog();
        if (!position.hasSequence() || !position.hasProducingLog() || !log.hasTerm() || !log.hasNodeId()
                || !log.hasIndex() || sequence == 0 || index == 0 || index != envelopeRevision
                || position.getSequence() != sequence || log.getTerm() != term || log.getNodeId() != node
                || log.getIndex() != index) {
            throw invalid();
        }
    }

    private static IllegalArgumentException invalid() {
        return new IllegalArgumentException("Invalid exact Meta catalog invalidation event");
    }
}
