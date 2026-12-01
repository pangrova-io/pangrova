package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.types.value.TypedRow;

import java.nio.file.Path;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;

/** Internal bundled format SPI. The host owns journals/authorization; the implementation alone knows the SDK. */
@Internal
public interface PaimonCatalogFormat {
    /** Immutable projection of the already locked and authenticated journal, never client-supplied authority. */
    record JournalIntent(String tableName, String writeMode, long baseSnapshotId, byte[] outputWire,
            String commitFingerprint, boolean ordinary) {
        public JournalIntent {
            Objects.requireNonNull(tableName);
            Objects.requireNonNull(writeMode);
            Objects.requireNonNull(outputWire);
            if (baseSnapshotId < -1 || outputWire.length == 0 || !Sha256Digests.isSha256Hex(commitFingerprint)) {
                throw new IllegalArgumentException("Invalid Paimon journal target");
            }
            outputWire = outputWire.clone();
        }

        @Override public byte[] outputWire() { return outputWire.clone(); }
    }

    PaimonInitialSchema initialSchema(ConnectorTableMetadata definition, String tableRoot);

    /** Pure route proof; no provider is opened for metadata admission or transactional checks. */
    CatalogObjectMembership.Scope scope(Map<String, String> catalog, String tableRoot);

    /** Build the existing canonical journaled output handle from an authoritative SDK seed and selected head. */
    byte[] planOutput(SourceCatalogDeclaration declaration, PaimonRetainedPublication.Root root,
            long snapshot, PaimonInitialSchema seed);

    /** The original output must describe the SDK row declaration that the authoritative seed actually contains. */
    void requireSeedOutput(JournalIntent intent, PaimonInitialSchema seed);

    /** Allocate the actual bound original NETWORK request against the selected authoritative parent and seed. */
    PaimonIssuedWrite allocateWorker(org.pangrova.protocol.v2.TaskRequest request,
            SourceCatalogDeclaration declaration, PaimonRetainedPublication.Root root, java.util.UUID revision,
            long snapshot, PaimonInitialSchema seed);

    void verifyPlannedAppend(JournalIntent intent, SourceCatalogDeclaration declaration,
            PaimonRetainedPublication.Root root, long snapshot);

    void verifyTarget(JournalIntent intent, PaimonCatalogProposal proposal, SourceCatalogDeclaration declaration,
            long schemaId, String schemaFingerprint);

    @FunctionalInterface
    interface Publisher {
        boolean publish(PaimonCatalogCommit request);
    }

    void append(PaimonStagedObject.Plan plan, PaimonInitialSchema seed, Iterator<TypedRow> rows,
            PaimonAppendAuthority authority, Map<String, String> resolvedCatalog, Path drafts, Publisher publisher)
            throws Exception;

    void appendIssued(PaimonStagedObject.Plan plan, PaimonInitialSchema seed, PaimonAppendAuthority authority,
            Map<String, String> resolvedCatalog, Path drafts, Publisher publisher) throws Exception;

    boolean retry(PaimonStagedObject.Plan plan, PaimonAppendAuthority.Preparations authority, Publisher publisher)
            throws Exception;

    /** Pure selected declaration from already-authorized accepted metadata, with unknown physical work statistics. */
    ConnectorReadSelection metadataSelection(PaimonRetainedPublication publication, PaimonInitialSchema seed);

    /**
     * Exact retained schema and already admitted physical file candidates, not an ordinary task or row read.
     * The host must confirm each emitted ordinal against the same publication owner and only use a complete result.
     */
    ConnectorReadSelection inspect(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            Map<String, String> resolvedCatalog, SourceCatalogDeclaration declaration,
            Consumer<PaimonRetainedPublication> requireOwner,
            Consumer<PaimonRetainedFileRead.Candidate> visitor) throws Exception;

    /** Complete immutable file scan; the caller's retained owner is checked by the actual SDK session. */
    void read(PaimonAcceptedRequest accepted, Iterator<CatalogObjectMembership.Receipt> members,
            Map<String, String> resolvedCatalog, Consumer<PaimonRetainedPublication> requireOwner,
            Consumer<TypedRow> consumer) throws Exception;
}
