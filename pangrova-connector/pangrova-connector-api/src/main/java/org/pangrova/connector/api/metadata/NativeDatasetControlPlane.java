package org.pangrova.connector.api.metadata;

import org.pangrova.connector.api.commit.DistributedWriteCommitContext;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.protocol.v2.SchemaEvolutionOperation;

import java.util.List;
import java.util.Objects;
import java.util.OptionalLong;

/**
 * Metadata-only control of a Native dataset through authenticated Worker execution.
 * Implementations must not load JNI in the coordinator or transfer data rows.
 */
@Experimental
public interface NativeDatasetControlPlane {
    /**
     * Returns the Native storage schema's SHA-256 for these exact ordered columns.
     * A logical/JSON schema hash is not a substitute for the physical storage schema.
     */
    byte[] schemaFingerprint(ConnectorSession session, List<ConnectorTableMetadata.Column> columns);

    /** Enumerates bounded physical partitions from one immutable dataset manifest, without rows. */
    NativeDatasetScanPage scanPartitions(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            OptionalLong afterPartitionId, int pageSize);

    /** Executes only an exact authoritative deletion batch and returns after actual SDK deletion joins. */
    void cleanupSourceObjects(ConnectorSession session, SourcePublicationReservation reservation);

    /** Prepares one immutable SDK manifest at the real PG reservation; UNKNOWN retains it for exact replay. */
    NativeWritePreparation prepareWrite(ConnectorSession session, ConnectorOutputTableHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context, SourcePublicationReservation reservation);

    /**
     * Prepares one bounded stable-row-ID deletion against the accepted manifest.
     * The Worker builds deletion vectors through the Lance SDK and returns the
     * prepared transaction for the catalog to persist and publish.
     */
    default PreparedRowDeletion prepareRowDelete(ConnectorSession session, AcceptedSourceSnapshot snapshot,
            List<Long> stableRowIds) {
        throw new UnsupportedOperationException("Row deletion requires the Native control-plane port");
    }

    /**
     * Prepared deletion transaction from the Native SDK. The coordinator must persist
     * the transaction bytes and publish the new manifest version atomically.
     */
    record PreparedRowDeletion(byte[] transactionBytes, byte[] newManifestSha256, long newVersion) {
        public PreparedRowDeletion {
            Objects.requireNonNull(transactionBytes, "transactionBytes");
            Objects.requireNonNull(newManifestSha256, "newManifestSha256");
            if (transactionBytes.length == 0 || transactionBytes.length > 64 * 1024 * 1024) {
                throw new IllegalArgumentException("Row deletion transaction is empty or oversized");
            }
            if (newManifestSha256.length != 32) {
                throw new IllegalArgumentException("Row deletion manifest digest must be exact SHA-256");
            }
            transactionBytes = transactionBytes.clone();
            newManifestSha256 = newManifestSha256.clone();
        }
    }

    /**
     * Prepares one bounded schema evolution against the accepted manifest.
     * The Worker applies the operation through the Lance SDK and returns the
     * prepared transaction for the catalog to persist and publish.
     */
    default PreparedSchemaEvolution prepareSchemaEvolution(ConnectorSession session,
            AcceptedSourceSnapshot snapshot, SchemaEvolutionOperation operation,
            List<String> columnNames, byte[] newFieldSchema) {
        throw new UnsupportedOperationException(
                "Schema evolution requires the Native control-plane port");
    }

    /**
     * Prepared schema evolution transaction from the Native SDK. The coordinator must
     * persist the transaction bytes and publish the new manifest version atomically.
     */
    record PreparedSchemaEvolution(byte[] transactionBytes, byte[] newManifestSha256, long newVersion) {
        public PreparedSchemaEvolution {
            Objects.requireNonNull(transactionBytes, "transactionBytes");
            Objects.requireNonNull(newManifestSha256, "newManifestSha256");
            if (transactionBytes.length == 0 || transactionBytes.length > 64 * 1024 * 1024) {
                throw new IllegalArgumentException(
                        "Schema evolution transaction is empty or oversized");
            }
            if (newManifestSha256.length != 32) {
                throw new IllegalArgumentException(
                        "Schema evolution manifest digest must be exact SHA-256");
            }
            transactionBytes = transactionBytes.clone();
            newManifestSha256 = newManifestSha256.clone();
        }
    }
}
