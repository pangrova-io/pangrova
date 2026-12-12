package org.pangrova.connector.api.data;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.common.cdc.CdcEventIdentity;
import org.pangrova.common.cdc.CdcSourceIncarnation;
import org.pangrova.common.crypto.Sha256Digests;

import java.nio.ByteBuffer;
import java.util.Objects;
import java.util.UUID;

/** A connector's task-bound, private immutable event staging role, not a publication authority. */
@Experimental
public interface RealtimeCdcEventStage extends AutoCloseable {

    /** Synchronously stores the exact IPC fragment and returns its durable format-owned locator receipt. */
    byte[] stage(Batch batch);

    /** Returns the typed empty receipt for the existing fully traversed zero-event task. */
    byte[] empty();

    /** Releases only this task's staging resources; publication and acknowledgement belong to the journal. */
    @Override
    void close();

    /** An immutable stream of source-positioned events from one admitted source partition. */
    final class Batch {
        private final CdcSourceIncarnation source;
        private final String topic;
        private final int partition;
        private final UUID shardId;
        private final long firstOffset;
        private final long lastOffsetExclusive;
        private final int rows;
        private final byte[] ipc;
        private final String sha256;

        /** Copies the complete bounded IPC fragment and derives its exact byte identity. */
        public Batch(CdcSourceIncarnation source, String topic, int partition, UUID shardId,
                long firstOffset, long lastOffsetExclusive, int rows, byte[] ipc) {
            this.source = Objects.requireNonNull(source, "Observed source record incarnation");
            this.shardId = Objects.requireNonNull(shardId, "Source shard");
            if (topic == null || topic.isBlank() || partition < 0 || firstOffset < 0
                    || lastOffsetExclusive <= firstOffset || rows <= 0 || ipc == null || ipc.length == 0) {
                throw new IllegalArgumentException("Realtime staging requires a complete source event fragment");
            }
            if (!shardId.equals(CdcEventIdentity.shardId(source, topic, partition))) {
                throw new IllegalArgumentException("Realtime fragment differs from its observed source partition");
            }
            this.topic = topic;
            this.partition = partition;
            this.firstOffset = firstOffset;
            this.lastOffsetExclusive = lastOffsetExclusive;
            this.rows = rows;
            this.ipc = ipc.clone();
            this.sha256 = Sha256Digests.sha256Hex(this.ipc);
        }

        public CdcSourceIncarnation source() { return source; }
        public String topic() { return topic; }
        public int partition() { return partition; }
        public UUID shardId() { return shardId; }
        public long firstOffset() { return firstOffset; }
        public long lastOffsetExclusive() { return lastOffsetExclusive; }
        public int rows() { return rows; }
        public ByteBuffer ipc() { return ByteBuffer.wrap(ipc).asReadOnlyBuffer(); }
        public String sha256() { return sha256; }
    }
}
