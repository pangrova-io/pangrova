package org.pangrova.protocol.catalog;

import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

/** Catalog-scoped port for query reads of exclusively enrolled Paimon main-branch publications. */
public interface PaimonServingCatalog {
    interface Provider {
        PaimonServingCatalog paimonServingCatalog();
    }

    record Selected(PaimonRetainedPublication publication, PaimonInitialSchema seed,
            SourceCatalogDeclaration declaration) {}

    /** An original registered schema and empty head, not a manufactured publication or object owner. */
    record Initial(PaimonRetainedPublication.Root root, java.util.UUID revision,
            PaimonInitialSchema seed, SourceCatalogDeclaration declaration) {
        public Initial {
            java.util.Objects.requireNonNull(root);
            java.util.Objects.requireNonNull(revision);
            java.util.Objects.requireNonNull(seed);
            java.util.Objects.requireNonNull(declaration);
            if (!root.deployment().equals(declaration.deployment())
                    || !root.schemaFingerprint().equals(seed.fingerprint())) {
                throw new IllegalArgumentException("Paimon initial declaration differs from its registered owner");
            }
        }
    }

    Optional<Selected> select(SourceTableKey key, OptionalLong snapshot);

    /** Metadata-only empty observation; the same host must revalidate it before planning the first write. */
    default Optional<Initial> initial(SourceTableKey key) { return Optional.empty(); }
    List<SchemaTableName> tables(String tenant);
    void pin(PaimonRetainedPublication publication, SnapshotPinOwner owner);
    void validate(PaimonRetainedPublication publication, SnapshotPinOwner owner);
    void revoke(PaimonRetainedPublication publication, SnapshotPinOwner owner);
    PaimonAcceptedRequest acceptedRequest(PaimonRetainedPublication publication, SnapshotPinOwner owner);
    List<CatalogObjectMembership.Receipt> members(PaimonRetainedPublication publication, SnapshotPinOwner owner,
            long start, int limit);
    /** Resolve one bounded original SDK candidate cohort in its original order. */
    List<PaimonRetainedFileRead> requireFiles(PaimonRetainedPublication publication, SnapshotPinOwner owner,
            List<PaimonRetainedFileRead.Candidate> candidates);
}
