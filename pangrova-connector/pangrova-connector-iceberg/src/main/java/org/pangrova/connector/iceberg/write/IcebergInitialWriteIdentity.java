package org.pangrova.connector.iceberg.write;

import java.nio.charset.StandardCharsets;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.iceberg.PartitionSpecParser;
import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.SortOrderParser;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.write.InitialWriteIdentity;
import org.pangrova.connector.iceberg.handle.IcebergDeclarationProperties;

/** Captures the current empty native writer layout from a single immutable SDK metadata object. */
@Internal
public final class IcebergInitialWriteIdentity {
    private static final int MAX_LOCATION_BYTES = 8192;

    private IcebergInitialWriteIdentity() {}

    /** Captures the exact empty native writer layout, or empty when the metadata is not an initial table. */
    public static Optional<InitialWriteIdentity> capture(SchemaTableName name, TableMetadata m) {
        if (m.formatVersion() != 2 || m.currentSnapshot() != null || !m.snapshots().isEmpty()
                || !m.refs().isEmpty() || !m.encryptionKeys().isEmpty() || m.lastSequenceNumber() != 0
                || m.location().length() > MAX_LOCATION_BYTES
                || m.location().getBytes(StandardCharsets.UTF_8).length > MAX_LOCATION_BYTES) {
            return Optional.empty();
        }
        try {
            UUID id = UUID.fromString(m.uuid());
            if (!id.toString().equals(m.uuid())
                    || (id.getMostSignificantBits() == 0 && id.getLeastSignificantBits() == 0)) {
                return Optional.empty();
            }
        } catch (IllegalArgumentException invalid) {
            return Optional.empty();
        }
        var digest = Sha256Digests.sha256();
        for (String field : List.of("pangrova.iceberg.initial-insert", name.schema(), name.table(), m.uuid(),
                m.location(), Integer.toString(m.formatVersion()), SchemaParser.toJson(m.schema()),
                PartitionSpecParser.toJson(m.spec()), SortOrderParser.toJson(m.sortOrder()))) {
            Sha256Digests.updateUtf8Frame(digest, field);
        }
        new TreeMap<>(IcebergDeclarationProperties.capture(m.properties())).forEach((k, v) -> {
            Sha256Digests.updateUtf8Frame(digest, k);
            Sha256Digests.updateUtf8Frame(digest, v);
        });
        return Optional.of(new InitialWriteIdentity(HexFormat.of().formatHex(digest.digest())));
    }
}
