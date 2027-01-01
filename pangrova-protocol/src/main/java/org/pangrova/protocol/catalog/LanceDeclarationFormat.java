package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMetadata;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;

import java.util.Optional;
import java.util.function.Function;

/** Only the installed Lance format interprets its original column declaration and FILE storage modes. */
@Internal
public interface LanceDeclarationFormat {
    /** Validate managed columns before the caller obtains the real Native schema fingerprint. */
    SourceTableState declare(String catalog, String tenant, String physicalId, String uri,
            ConnectorTableMetadata table, Function<NativeDatasetSchemaProfile, byte[]> fingerprint);

    /** Only an authenticated Native Blob target observation may supply the initial Blob schema fence. */
    default SourceTableState declareForPublication(String catalog, String tenant, String physicalId, String uri,
            ConnectorTableMetadata table, Function<NativeDatasetSchemaProfile, byte[]> ordinary,
            Function<java.util.List<String>, org.pangrova.connector.api.metadata.NativeDatasetInputSchema> blob) {
        return declare(catalog, tenant, physicalId, uri, table, ordinary);
    }

    /** Decode the authorized columns-only projection without creating a native handle. */
    ConnectorTableMetadata describe(org.pangrova.connector.api.metadata.table.SchemaTableName name, byte[] columns);

    /** Decode an original schema under its exact catalog, tenant, physical identity and native fingerprint. */
    ConnectorTableMetadata restore(String catalog, SourceTableState original);

    /** Read-only native capability; source statistics and a writable handle are never implied. */
    boolean stableTakeEligible(String catalog, SourceTableState original, long selectedVersion);

    /** Only the held original event declaration may be projected to its first nonempty generation. */
    org.pangrova.connector.api.metadata.ConnectorSnapshotMetadata.RealtimeMergeTarget realtimeSuccessor(
            String catalog, SourceTableState declaration, AcceptedSourceSnapshot base, long rows);

    /** Project an exact committed head from its original immutable declaration. */
    SourceTableState project(String catalog, SourceTableState declaration, long version, long rows);

    /** Rejoin the physical field IDs and the original managed declaration. Quality can only see scalar fields. */
    default org.pangrova.connector.api.metadata.table.ConnectorReadSelection qualitySelection(String catalog,
            SourceTableState original, AcceptedSourceSnapshot snapshot, long rows,
            java.util.Map<String,Integer> fields, java.util.OptionalInt blobField) {
        throw new UnsupportedOperationException("No quality declaration owner");
    }

    /** SQL policy compilation only: this selection contains no physical read or writer authorization. */
    default org.pangrova.connector.api.metadata.table.ConnectorReadSelection originalBlobSelection(String catalog,
            SourceTableState selected,AcceptedSourceSnapshot snapshot,String column,long stableRow) {
        throw new UnsupportedOperationException("No original managed Blob schema");
    }

    /** The original managed FILE declaration for SELECT compilation, without a physical read grant. */
    default org.pangrova.connector.api.metadata.table.ConnectorReadSelection originalFileSelection(
            String catalog, SourceTableState selected, AcceptedSourceSnapshot snapshot, String field) {
        throw new UnsupportedOperationException("No managed FILE declaration");
    }

    /** The name selected by Meta alongside its immutable original. This carries no writer permission. */
    record NameBinding(String originalTable, String currentTable, long appliedRevision, String originalPayloadSha256) {
        public NameBinding {
            if (originalTable.isBlank() || currentTable.isBlank() || appliedRevision <= 0
                    || !org.pangrova.common.crypto.Sha256Digests.isSha256Hex(originalPayloadSha256)
                    || originalPayloadSha256.matches("0{64}")) {
                throw new IllegalArgumentException("Invalid Lance name binding");
            }
        }
    }

    /** Only a recorded manifest version can be supplied for an APPEND. */
    ConnectorMetadata insert(String catalog, SourceTableState head, Optional<NameBinding> binding,
            Optional<AcceptedSourceSnapshot> parent,
            Optional<ExactObjectRevision> manifest, ConnectorSession session, Runnable revalidate);

    /** The explicitly declared format alone recognizes a managed Blob. No APPEND or retained-input fallback. */
    default Optional<ConnectorMetadata> genesisInsert(String catalog, SourceTableState original, ConnectorSession session,
            Runnable requireCurrent, Runnable requireQualified,
            Function<java.util.List<String>, org.pangrova.connector.api.metadata.NativeDatasetInputSchema> observation) {
        return Optional.empty();
    }

    /** Positive native Blob parent only; never reuse an ordinary publication or a CREATE selection. */
    default ConnectorMetadata extentAppend(String catalog, SourceTableState head, AcceptedSourceSnapshot snapshot,
            ConnectorSession session, Runnable requireCurrent, Runnable requireQualified,
            Function<java.util.List<String>, org.pangrova.connector.api.metadata.NativeDatasetInputSchema> observation) {
        throw new UnsupportedOperationException("This format cannot append to an accepted Blob extent");
    }

    /** A real declared, versioned S3 Blob selected only within its original controlled expiry. */
    default ConnectorMetadata retention(String catalog, SourceTableState head, AcceptedSourceSnapshot snapshot,
            ConnectorSession session, LanceBlobRetention.Controller controller, Runnable revalidate) {
        throw new UnsupportedOperationException("The installed format does not own an expiration selection");
    }

    /** Only the original event publisher may allocate a write against this accepted event head. */
    ConnectorMetadata events(org.pangrova.connector.api.metadata.table.SchemaTableName name,
            AcceptedSourceSnapshot base, long rows, String store, ConnectorSession session,
            org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl control, Runnable revalidate);
}
