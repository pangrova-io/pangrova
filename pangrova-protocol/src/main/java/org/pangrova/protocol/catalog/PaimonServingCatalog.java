package org.pangrova.protocol.catalog;

import org.pangrova.connector.api.plugin.ConnectorContext;
import org.pangrova.connector.api.session.ConnectorSession;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.connector.api.metadata.SourceCatalogDeclaration;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.SnapshotPinProvider;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.PhysicalSourceOwner;
import org.pangrova.connector.api.metadata.table.SchemaTableName;

/** Catalog-scoped port for query reads of exclusively enrolled Paimon main-branch publications. */
public interface PaimonServingCatalog {
    /** One authenticated statement with a pinned parent and no publication capability. */
    interface InsertContext extends PaimonServingCatalog, ConnectorContext {
        void requireSession(ConnectorSession session);
    }

    interface Provider {
        PaimonServingCatalog paimonServingCatalog();
    }

    /** Managed scalar construction attempts retain the original publication independently of SDK tags. */
    default Optional<SnapshotPinProvider> scalarIndexPins(String tenant) {
        return Optional.empty();
    }

    /** Stable evidence shared by exact read selection and the durable construction ledger. */
    static PhysicalSourceOwner physicalOwner(PaimonRetainedPublication.Root root) {
        var digest = Sha256Digests.sha256();
        Sha256Digests.updateUtf8Frame(digest, "paimon-accepted-physical-owner-v1");
        Sha256Digests.updateUtf8Frame(digest, root.deployment().catalog());
        Sha256Digests.updateUtf8Frame(digest, root.deployment().incarnation());
        Sha256Digests.updateUtf8Frame(digest, Long.toString(root.deployment().revision()));
        Sha256Digests.updateUtf8Frame(digest, root.tenant());
        Sha256Digests.updateUtf8Frame(digest, root.tableUuid().toString());
        Sha256Digests.updateUtf8Frame(digest, root.branch());
        Sha256Digests.updateUtf8Frame(digest, root.scope().namespaceId());
        Sha256Digests.updateUtf8Frame(digest, root.scope().tableRoot());
        return new PhysicalSourceOwner(HexFormat.of().formatHex(digest.digest()));
    }

    record Selected(PaimonRetainedPublication publication, PaimonInitialSchema seed,
            SourceCatalogDeclaration declaration, Optional<PaimonInitialSchema> pendingAddition) {
        public Selected(PaimonRetainedPublication publication, PaimonInitialSchema seed,
                SourceCatalogDeclaration declaration) {
            this(publication, seed, declaration, Optional.empty());
        }

        public Selected physical() {
            return pendingAddition.isEmpty() ? this : new Selected(publication, seed, declaration);
        }

        /** Binds the next writer to an admitted addition while preserving the parent's physical schema. */
        public PaimonRetainedPublication.Root targetRoot() {
            var root = publication.root();
            if (pendingAddition.isEmpty()) return root;
            var next = pendingAddition.orElseThrow();
            var target = new PaimonRetainedPublication.Root(root.deployment(), root.tenant(), root.tableUuid(),
                    root.branch(), root.schema(), root.table(), root.scope(), 1, next.fingerprint());
            if (!target.followsOriginal(root) || !root.schemaFingerprint().equals(seed.fingerprint())
                    || !next.objectUri().equals(root.scope().tableRoot() + "/schema/schema-1")) {
                throw new IllegalStateException("Paimon schema declaration differs from its accepted parent");
            }
            return target;
        }
    }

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

    /** Session-bound selection for hosts whose authorization depends on the live query owner. */
    default Optional<Selected> select(ConnectorSession session, SourceTableKey key, OptionalLong snapshot) {
        return select(key, snapshot);
    }

    int MAX_HISTORY_PAGE = 64;

    /** A forward page bounded by one already selected committed publication, without granting a read hold. */
    default List<PaimonRetainedPublication> historyPage(SourceTableKey key, PaimonRetainedPublication boundary,
            long after, int limit) {
        throw new UnsupportedOperationException("Paimon retained snapshot history is unsupported");
    }

    /** Session-bound history page for hosts that reauthorize the original query owner. */
    default List<PaimonRetainedPublication> historyPage(ConnectorSession session, SourceTableKey key,
            PaimonRetainedPublication boundary, long after, int limit) {
        return historyPage(key, boundary, after, limit);
    }

    /** Exact publication qualification for the retained history lane. Ordinary reads do not qualify it. */
    default boolean supportsSnapshotHistory(Selected boundary) { return false; }

    /** Independently signed S3 logical READ. Maintenance and metadata grants never satisfy it. */
    default boolean supportsLookupMorRead(Selected boundary) { return false; }

    /** Manifest metadata has independently signed placement scopes for FILES and PARTITIONS. */
    default boolean supportsManifestMetadata(Selected boundary, MetadataTableKind kind) { return false; }

    /** Independent registered Native role; original publication permissions continue to be checked separately. */
    default boolean supportsOssLogicalRead(PaimonOssLogicalReadSource source) { return false; }

    /** Metadata-only empty observation; the same host must revalidate it before planning the first write. */
    default Optional<Initial> initial(SourceTableKey key) { return Optional.empty(); }

    /** Session-bound empty observation; the original query owner is still required before any write. */
    default Optional<Initial> initial(ConnectorSession session, SourceTableKey key) {
        return initial(key);
    }

    /** Reopen only the already observed original empty declaration, never a first-write permission. */
    default Optional<Initial> initialForRead(SourceTableKey key, Initial observed) {
        return initial(key).filter(observed::equals);
    }

    /** Session-bound read-only reopen of an already observed original empty declaration. */
    default Optional<Initial> initialForRead(ConnectorSession session, SourceTableKey key, Initial observed) {
        return initial(session, key).filter(observed::equals);
    }
    /** Look up only an existing active generation hold, never acquire a new owner or use the current head. */
    default Optional<PaimonRetainedPublication> retainedGenerationOutput(SourceTableKey key,
            RetainedGenerationOutput.Receipt receipt) {
        throw new UnsupportedOperationException("Paimon generation retention is unsupported");
    }

    /** Session-bound generation retention lookup. */
    default Optional<PaimonRetainedPublication> retainedGenerationOutput(ConnectorSession session,
            SourceTableKey key, RetainedGenerationOutput.Receipt receipt) {
        return retainedGenerationOutput(key, receipt);
    }

    /**
     * Existing immutable publication of this independently retained generated owner, including its
     * terminal tombstone for idempotent release. This is never permission to acquire another root.
     */
    default Optional<PaimonRetainedPublication> retainedGeneratedValuePublication(SourceTableKey key, long snapshot,
            SnapshotPinOwner owner, org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        throw new UnsupportedOperationException("Paimon generated snapshot retention is unsupported");
    }

    /** Session-bound generated snapshot retention lookup. */
    default Optional<PaimonRetainedPublication> retainedGeneratedValuePublication(ConnectorSession session,
            SourceTableKey key, long snapshot, SnapshotPinOwner owner,
            org.pangrova.connector.api.metadata.table.TableIdentity identity) {
        return retainedGeneratedValuePublication(key, snapshot, owner, identity);
    }

    /** Paimon journal publication records the original SDK request digest, not the membership digest. */
    static PaimonRetainedPublication requireGenerationReceipt(SourceTableKey key,
            RetainedGenerationOutput.Receipt receipt, PaimonRetainedPublication publication) {
        var root = publication.root();
        if (!key.table().equals(receipt.table()) || !root.tenant().equals(key.tenant())
                || !root.schema().equals(key.table().schema()) || !root.table().equals(key.table().table())
                || receipt.version() != publication.snapshot()
                || !Sha256Digests.equalSha256(receipt.fingerprint(), publication.fingerprint())
                || !Sha256Digests.equalSha256(receipt.manifestSha256(), publication.requestSha256())) {
            throw new IllegalStateException("Paimon generation differs from its original accepted SDK receipt");
        }
        return publication;
    }

    List<SchemaTableName> tables(String tenant);

    /** Session-bound table listing under the caller's current catalog authority. */
    default List<SchemaTableName> tables(ConnectorSession session, String tenant) {
        return tables(tenant);
    }

    void pin(PaimonRetainedPublication publication, SnapshotPinOwner owner);

    /** Session-bound hold acquisition; the host still verifies the exact publication and owner. */
    default void pin(ConnectorSession session, PaimonRetainedPublication publication, SnapshotPinOwner owner) {
        pin(publication, owner);
    }

    void validate(PaimonRetainedPublication publication, SnapshotPinOwner owner);

    /** Session-bound revalidation of an existing hold. */
    default void validate(ConnectorSession session, PaimonRetainedPublication publication, SnapshotPinOwner owner) {
        validate(publication, owner);
    }

    void revoke(PaimonRetainedPublication publication, SnapshotPinOwner owner);

    /** Session-bound release of an existing hold. */
    default void revoke(ConnectorSession session, PaimonRetainedPublication publication, SnapshotPinOwner owner) {
        revoke(publication, owner);
    }

    PaimonAcceptedRequest acceptedRequest(PaimonRetainedPublication publication, SnapshotPinOwner owner);

    /** Session-bound original accepted request lookup. */
    default PaimonAcceptedRequest acceptedRequest(ConnectorSession session,
            PaimonRetainedPublication publication, SnapshotPinOwner owner) {
        return acceptedRequest(publication, owner);
    }

    List<CatalogObjectMembership.Receipt> members(PaimonRetainedPublication publication, SnapshotPinOwner owner,
            long start, int limit);

    /** Session-bound original membership page. */
    default List<CatalogObjectMembership.Receipt> members(ConnectorSession session,
            PaimonRetainedPublication publication, SnapshotPinOwner owner, long start, int limit) {
        return members(publication, owner, start, limit);
    }

    /** Resolve one bounded original SDK candidate cohort in its original order. */
    List<PaimonRetainedFileRead> requireFiles(PaimonRetainedPublication publication, SnapshotPinOwner owner,
            List<PaimonRetainedFileRead.Candidate> candidates);

    /** Session-bound resolution of one bounded original SDK candidate cohort. */
    default List<PaimonRetainedFileRead> requireFiles(ConnectorSession session,
            PaimonRetainedPublication publication, SnapshotPinOwner owner,
            List<PaimonRetainedFileRead.Candidate> candidates) {
        return requireFiles(publication, owner, candidates);
    }
}
