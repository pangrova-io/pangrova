package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.protocol.checksum.ProtocolChecksums;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;

import java.util.UUID;

import static org.pangrova.protocol.catalog.LiteralInsertTask.PREFIX_BYTES;
import static org.pangrova.protocol.catalog.LiteralInsertTask.digest;
import static org.pangrova.protocol.catalog.LiteralInsertTask.text;

/** One sealed, source-free INSERT into a selected existing managed Iceberg snapshot. */
@Internal
public final class IcebergWriteTaskContract {
    private IcebergWriteTaskContract() {}

    /** Select only the exact source-free Iceberg output and plan. */
    public static ByteString prefix(TaskRequest task) {
        return LiteralInsertTask.prefix(task, "iceberg", SubmitTaskRequest.ICEBERG_WRITE_PREFIX);
    }

    // An impossible UTF-8 tenant frame length distinguishes the inventory from the unchanged singleton.
    public static final ByteString PARTITION_INVENTORY = ByteString.copyFrom(new byte[]{(byte)0xff, 'I', 'P', 'W'});

    public static ByteString partitionInventoryExtension(ByteString frozenRoster) {
        if (frozenRoster.size() < 9 || frozenRoster.size() > 65536
                || frozenRoster.asReadOnlyByteBuffer().getInt() != 0x50495057) throw denied();
        return PARTITION_INVENTORY.concat(ProtocolChecksums.sha256(frozenRoster).getDigest());
    }

    /** Verify the physical task before sending its exact admission seal to Meta. */
    public static TaskAdmissionSealRequest require(TaskRequest task, ByteString approval) {
        if (!approval.startsWith(prefix(task))) throw denied();
        selected(task, approval);
        return CanonicalTaskAdmissionSeals.create(task);
    }

    /** Supplied by the Worker-only authenticated selection, never by the detached HTTP request. */
    public record Head(String tableLocation, String metadataLocation, int formatVersion,
            ExactObjectRevision metadata, String metadataSha256) {
        public Head {
            var provider = StorageObjectScope.requireRemoteProvider(tableLocation);
            if (metadata.provider() != provider || formatVersion < 1 || formatVersion > 3
                    || !Sha256Digests.isSha256Hex(metadataSha256) || metadata.sizeBytes() <= 0
                    || !metadataLocation.startsWith(tableLocation + "/metadata/")
                    || !metadata.matchesLocation(metadataLocation, metadata.sizeBytes())) {
                throw denied();
            }
            StorageObjectScope.object(provider.name().toLowerCase(java.util.Locale.ROOT),
                    tableLocation, metadataLocation);
        }
    }

    /** Used after connector decode to recheck the connector-owned identity before creating a sink. */
    public record Target(UUID tableUuid, long baseSnapshot, String schema, String table) {}

    /** This parser supplies no authority. The Worker additionally requires the live Meta proof over all bytes. */
    public static Target selected(TaskRequest task, ByteString approval) {
        if (!approval.startsWith(SubmitTaskRequest.ICEBERG_WRITE_PREFIX)
                || approval.size() > SubmitTaskRequest.MAX_WRITE_APPROVAL_BYTES
                || approval.size() <= PREFIX_BYTES + 6 * Long.BYTES + 2 * 32) throw denied();
        return parse(task, approval);
    }

    private static Target parse(TaskRequest task, ByteString approval) {
        var bytes = approval.asReadOnlyByteBuffer();
        bytes.position(PREFIX_BYTES);
        var write = task.getExecutionOptions().getWrite();
        var deployment = write.getOutputBinding().getConnector().getCatalog();
        long snapshot = bytes.getLong();
        long authorization = bytes.getLong();
        long revision = bytes.getLong();
        var uuid = new UUID(bytes.getLong(), bytes.getLong());
        long head = bytes.getLong();
        digest(bytes);
        digest(bytes);
        String catalog = text(bytes);
        String incarnation = text(bytes);
        String schema = text(bytes);
        String table = text(bytes);
        var output = digest(bytes);
        // Only Meta has the write authorization record. Its digest must be nonzero and covered
        // by the verified approval, including the canonical request and this exact output.
        digest(bytes);
        if(bytes.remaining()>=4 && bytes.getInt(bytes.position())==0xff495057) {
            bytes.position(bytes.position()+4);
            digest(bytes);
        }
        var security = task.getSecurity();
        if (snapshot <= 0 && snapshot != -1 || authorization <= 0 || head <= 0 || uuid.equals(new UUID(0, 0))
                || revision != deployment.getCatalogRevision() || !catalog.equals(deployment.getCatalogName())
                || !incarnation.equals(deployment.getCatalogIncarnationId())
                || !String.join(".", catalog, schema, table).equals(write.getTargetTable())
                || !output.equals(ProtocolChecksums.sha256(write.getOutputBinding().toByteString()).getDigest())
                || !text(bytes).equals(security.getTenantId()) || !text(bytes).equals(security.getPrincipal())
                || bytes.remaining() <= 32) {
            throw denied();
        }
        return new Target(uuid, snapshot, schema, table);
    }

    private static IllegalArgumentException denied() {
        return new IllegalArgumentException("Expected one approved managed Iceberg literal INSERT");
    }
}
