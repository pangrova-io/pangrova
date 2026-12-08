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

    Optional<Selected> select(SourceTableKey key, OptionalLong snapshot);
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
