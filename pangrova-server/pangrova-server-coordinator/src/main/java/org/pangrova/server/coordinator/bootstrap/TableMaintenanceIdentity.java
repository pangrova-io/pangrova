package org.pangrova.server.coordinator.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.protocol.meta.v1.CoordinatorProcessFence;
import org.pangrova.protocol.meta.v1.TableMaintenanceTarget;

import java.nio.ByteBuffer;
import java.util.UUID;

/** Canonical table and attempt identities at the DistributedLease string boundary. */
final class TableMaintenanceIdentity {
    private TableMaintenanceIdentity() {}

    static ByteString parse(String value, String prefix) {
        if (!value.startsWith(prefix)) throw new IllegalArgumentException("Expected a table maintenance identity");
        String suffix = value.substring(prefix.length());
        var id = UUID.fromString(suffix);
        if (!suffix.equals(id.toString()) || id.equals(new UUID(0, 0))) {
            throw new IllegalArgumentException("Expected a canonical nonzero UUID");
        }
        return ByteString.copyFrom(ByteBuffer.allocate(16).putLong(id.getMostSignificantBits())
                .putLong(id.getLeastSignificantBits()).flip());
    }

    static UUID uuid(ByteString bytes) {
        var buffer = bytes.asReadOnlyByteBuffer();
        return new UUID(buffer.getLong(), buffer.getLong());
    }

    static TableMaintenanceTarget target(ByteString table, CoordinatorProcessFence process, String holder) {
        return TableMaintenanceTarget.newBuilder().setTableId(table)
                .setAttemptId(parse(holder, process.getIdentity().getCoordinatorId() + ":")).build();
    }
}
