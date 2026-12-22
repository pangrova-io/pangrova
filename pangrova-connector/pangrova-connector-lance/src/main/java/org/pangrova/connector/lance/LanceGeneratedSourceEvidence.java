package org.pangrova.connector.lance;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.FieldIdStability;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.NativeDatasetOriginalField;
import org.pangrova.connector.api.metadata.table.ConnectorReadSchemaIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.GeneratedValueReadEvidence;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;

import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.OptionalInt;

/** The independent format evidence of the exact original Lance publication, never a rewritten declaration. */
final class LanceGeneratedSourceEvidence {
    private LanceGeneratedSourceEvidence() {}

    static GeneratedValueReadEvidence capture(LanceSnapshotResolver.Selection accepted, ConnectorReadSelection read,
            List<NativeDatasetOriginalField> observed) {
        LanceReadSelection.requireSame(accepted, read);
        var publication = accepted.publication().orElseThrow();
        var table = accepted.table();
        if (!publication.datasetUri().startsWith("s3://")
                || !Sha256Digests.isSha256Hex(publication.exactRevisionScopeSha256())
                || !publication.tenant().equals(table.tenantId())
                || !publication.deployment().catalog().equals(table.catalog())
                || !publication.tableId().equals(table.tableId())
                || !publication.datasetUri().equals(table.datasetUri())
                || publication.version() != table.version()
                || !Sha256Digests.equalSha256(HexFormat.of().formatHex(publication.schemaSha256()),
                        HexFormat.of().formatHex(table.schemaFence()))) {
            throw new IllegalArgumentException("Generated Lance source differs from its accepted exact manifest");
        }
        var declared = read.declaration().requireExactDeclaration().typedColumns();
        var roster = List.copyOf(observed);
        if (declared.size() != roster.size() || declared.isEmpty() || declared.size() > 256) {
            throw new IllegalArgumentException("Original Lance field roster differs from its declaration");
        }
        var fields = new ArrayList<ConnectorTableMetadata.Column>(declared.size());
        for (int position = 0; position < declared.size(); position++) {
            var column = declared.get(position);
            var field = roster.get(position);
            if (!field.name().equals(column.name())) {
                throw new IllegalArgumentException("Original Lance field order differs from its declaration");
            }
            fields.add(new ConnectorTableMetadata.Column(column.name(), column.type(), OptionalInt.of(field.fieldId()),
                    column.parameterizedType(), column.writeDefault()));
        }
        var owner = physicalOwner(publication);
        var schema = new ConnectorReadSchemaIdentity(table.tableIdentity().orElseThrow(),
                "lance-physical-fields-v1:" + owner.identity(), fields, FieldIdStability.SELECTED_SOURCE);
        return new GeneratedValueReadEvidence(schema, owner).requireSelection(read);
    }

    static PhysicalSourceOwner physicalOwner(AcceptedSourceSnapshot accepted) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "lance-accepted-physical-owner-v1");
        Sha256Digests.updateUtf8Frame(digest, accepted.deployment().catalog());
        Sha256Digests.updateUtf8Frame(digest, accepted.deployment().incarnation());
        Sha256Digests.updateUtf8Frame(digest, Long.toString(accepted.deployment().revision()));
        Sha256Digests.updateUtf8Frame(digest, accepted.tenant());
        Sha256Digests.updateUtf8Frame(digest, accepted.tableId());
        Sha256Digests.updateUtf8Frame(digest, Long.toString(accepted.generation()));
        Sha256Digests.updateUtf8Frame(digest, accepted.datasetUri());
        Sha256Digests.updateUtf8Frame(digest, accepted.exactRevisionScopeSha256());
        return new PhysicalSourceOwner(HexFormat.of().formatHex(digest.digest()));
    }
}
