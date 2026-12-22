package org.pangrova.connector.iceberg.handle;

import org.apache.iceberg.SchemaParser;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.TableMetadata;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.TableVersionToken;

/** Canonical physical Iceberg table identity and version used by read and maintenance paths. */
@Internal
public final class IcebergTableIdentity {
    private IcebergTableIdentity() {}

    /** Returns the physical identity for the metadata's current schema. */
    public static TableIdentity of(TableMetadata metadata) {
        return of(metadata, SchemaParser.toJson(metadata.schema()));
    }

    /** Returns the physical identity for the exact selected schema JSON. */
    public static TableIdentity of(TableMetadata metadata, String schemaJson) {
        return new TableIdentity("ICEBERG", metadata.uuid(), metadata.location(), Sha256Digests.sha256Hex(schemaJson));
    }

    /** Returns the version observed from one immutable SDK metadata object. */
    public static TableVersionToken currentVersion(TableMetadata metadata) {
        return versionAt(metadata, metadata.currentSnapshot(), metadata.spec().specId());
    }

    /** The immutable original snapshot may precede a later partition-spec policy revision. */
    public static boolean matchesRetainedVersion(TableMetadata metadata, Snapshot snapshot, TableVersionToken version) {
        return metadata.specs().stream()
                .anyMatch(spec -> version.equals(versionAt(metadata, snapshot, spec.specId())));
    }

    private static TableVersionToken versionAt(TableMetadata metadata, Snapshot snapshot, int specId) {
        return TableVersionToken.of("ICEBERG", metadata.uuid(),
                snapshot == null ? "EMPTY" : Long.toString(snapshot.snapshotId()),
                snapshot == null ? "0" : Long.toString(snapshot.sequenceNumber()),
                Integer.toString(metadata.schema().schemaId()), Integer.toString(specId));
    }
}
