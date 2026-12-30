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

    /** Decode an original schema under its exact catalog, tenant, physical identity and native fingerprint. */
    ConnectorTableMetadata restore(String catalog, SourceTableState original);

    /** Project an exact committed head from its original immutable declaration. */
    SourceTableState project(String catalog, SourceTableState declaration, long version, long rows);

    /** Only a recorded manifest version can be supplied for an APPEND. */
    ConnectorMetadata insert(String catalog, SourceTableState head, Optional<AcceptedSourceSnapshot> parent,
            Optional<ExactObjectRevision> manifest, ConnectorSession session, Runnable revalidate);

    /** The explicitly declared format alone recognizes a managed Blob. No APPEND or retained-input fallback. */
    default Optional<ConnectorMetadata> genesisInsert(String catalog, SourceTableState original, ConnectorSession session,
            Runnable requireCurrent, Runnable requireQualified,
            Function<java.util.List<String>, org.pangrova.connector.api.metadata.NativeDatasetInputSchema> observation) {
        return Optional.empty();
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
