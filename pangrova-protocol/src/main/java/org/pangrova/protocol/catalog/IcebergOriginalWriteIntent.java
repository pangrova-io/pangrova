package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;

import java.util.List;
import java.util.Objects;

/** Immutable original journal identity and elected SDK winner bytes; no private SDK or host persistence type. */
@Internal
public record IcebergOriginalWriteIntent(String catalogName, String tableName, String writeMode,
        DistributedWriteCommitContext commitContext, List<ByteString> winners) {
    public IcebergOriginalWriteIntent {
        Objects.requireNonNull(catalogName);
        Objects.requireNonNull(tableName);
        Objects.requireNonNull(writeMode);
        Objects.requireNonNull(commitContext);
        winners = List.copyOf(winners);
        if (catalogName.isBlank() || tableName.isBlank() || commitContext.publicationClaim() != null) {
            throw new IllegalArgumentException("Expected original durable Iceberg write identity");
        }
    }

    /** Borrow only the original immutable identity and already elected bytes. */
    public static IcebergOriginalWriteIntent of(String catalogName, String tableName, String mode,
            DistributedWriteCommitContext context, List<byte[]> fragments) {
        return new IcebergOriginalWriteIntent(catalogName, tableName, mode, context,
                fragments.stream().map(ByteString::copyFrom).toList());
    }

    public String queryId() { return commitContext.executionId(); }
    public String tenantId() { return commitContext.tenantId(); }
    public String principal() { return commitContext.principal(); }
    public String commitFingerprint() { return commitContext.commitFingerprint(); }
    public org.pangrova.connector.api.commit.WriteAuthorizationReceipt authorizationReceipt() {
        return commitContext.authorizationReceipt();
    }
    public long baseSnapshotId() { return commitContext.baseSnapshotId(); }
    public byte[] writeOutputBinding() { return commitContext.writeOutputBinding(); }
    public org.pangrova.common.file.CopyFileCommitClaim copyFile() { return commitContext.copyFile(); }
    public org.pangrova.connector.api.commit.CdcSourceCommitIdentity cdcSource() { return commitContext.cdcSource(); }
    public List<byte[]> fragments() { return winners.stream().map(ByteString::toByteArray).toList(); }
}
