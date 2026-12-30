package org.pangrova.connector.api.metadata;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.enums.ConnectorFormat;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.TableIdentity;

import java.util.Objects;
import java.util.UUID;

/** Authorized unpublished native declaration at one Meta cut. It is not a snapshot, file or task grant. */
@Internal
public interface EmptyPaimonReadProof extends EmptySelectedRead {
    /** A serializable statement of what was observed is not the query's live read permit. */
    record Declaration(String tenant, String principal, long authorizationRevision, SourceCatalogDeployment deployment,
            QualifiedTableName name, TableIdentity identity, UUID emptyReference, long schemaRevision,
            String schemaSha256, String declarationSha256, long observedAt) {
        public Declaration {
            Objects.requireNonNull(emptyReference);
            Sha256Digests.requireSha256(schemaSha256, "Paimon schema");
            Sha256Digests.requireSha256(declarationSha256, "Paimon declaration");
            Sha256Digests.requireSha256(identity.schemaFingerprint(), "Paimon schema fingerprint");
            if (tenant.isBlank() || principal.isBlank() || authorizationRevision <= 0
                    || !deployment.catalog().equals(name.catalog())
                    || !ConnectorFormat.PAIMON.formatName().equals(identity.format()) || !identity.hasFormatUuid()
                    || !UUID.fromString(identity.formatTableUuid()).toString().equals(identity.formatTableUuid())
                    || !identity.location().endsWith("/pg-" + identity.formatTableUuid())
                    || schemaRevision <= 0 || observedAt < schemaRevision) {
                throw new IllegalArgumentException("Incomplete original empty Paimon declaration");
            }
        }
    }

    Declaration declaration();

    @Override default String tenant() { return declaration().tenant(); }
    @Override default String principal() { return declaration().principal(); }
    @Override default long authorizationRevision() { return declaration().authorizationRevision(); }
    @Override default SourceCatalogDeployment deployment() { return declaration().deployment(); }
    @Override default QualifiedTableName name() { return declaration().name(); }
    @Override default TableIdentity identity() { return declaration().identity(); }

    static String sourceIdentity(UUID uuid, UUID reference, String fingerprint) {
        return "paimon-empty-v1:" + uuid + ":" + reference + ":" + fingerprint;
    }

    default void requireBinding(ConnectorReadSelection binding) {
        var original = declaration();
        var identity = original.identity();
        var table = new SchemaTableName(original.name().schema(), original.name().table());
        if (binding.state() != ReadSnapshotState.EMPTY || binding.snapshotId().isPresent()
                || !binding.declaration().requireExactDeclaration().table().equals(table)
                || !binding.schemaIdentity().orElseThrow().tableIdentity().equals(identity)
                || !sourceIdentity(UUID.fromString(identity.formatTableUuid()), original.emptyReference(),
                        identity.schemaFingerprint()).equals(binding.sourceIdentity()) || binding.physicalOwner().isPresent()
                || binding.statistics().rowCount() != 0 || binding.statistics().dataSize() != 0
                || binding.statistics().sourceWorkUnits() != 0) {
            throw new IllegalArgumentException("Native empty read differs from its original Meta declaration");
        }
    }
}
