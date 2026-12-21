package org.pangrova.connector.lance;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RetainedGenerationOutput;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.metadata.table.TableIdentity;
import org.pangrova.connector.api.metadata.table.ConnectorReadSelection;
import org.pangrova.connector.api.session.ConnectorSession;

import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/** Owns the existing exact accepted Lance generation hold, never a training Dataset or index pin. */
final class LanceGenerationOutputRetention implements RetainedGenerationOutput {
    private final String catalog;
    private final LanceMetadata metadata;
    private final ConnectorSession session;
    private final Supplier<LanceCatalogStore> store;

    LanceGenerationOutputRetention(String catalog, LanceMetadata metadata, ConnectorSession session,
            Supplier<LanceCatalogStore> store) {
        this.catalog = Objects.requireNonNull(catalog);
        this.metadata = Objects.requireNonNull(metadata);
        this.session = Objects.requireNonNull(session);
        this.store = Objects.requireNonNull(store);
    }

    @Override
    public void acquire(Receipt receipt) {
        var existing = restore(receipt);
        if (existing.isPresent()) return;
        var handle = metadata.getPhysicalTableHandle(session, receipt.table());
        if (handle == null) throw new IllegalStateException("Committed generation physical table is absent");
        var selected = metadata.bindRead(session, handle.withTimeTravelSnapshot(Long.toString(receipt.version())));
        var original = metadata.retainedPublication(session, selected).orElseThrow(() ->
                new IllegalStateException("Committed generation lacks its exact accepted Lance receipt"));
        requireReceipt(receipt, original);
        var identity = metadata.getTableIdentity(session, selected.handle()).orElseThrow();
        if (!identity.equals(tableIdentity(original))) {
            throw new IllegalStateException("Committed generation schema differs from its exact accepted publication");
        }
        metadata.getRetainedSnapshotPinProvider(session).orElseThrow().pinRetainedSnapshot(
                catalog, receipt.table().schema(), receipt.table().table(), Long.toString(receipt.version()),
                receipt.owner(), identity);
        restore(receipt).orElseThrow(() -> new IllegalStateException("Committed generation hold was not retained"));
    }

    @Override
    public Optional<Selection> restore(Receipt receipt) {
        return find(receipt).map(snapshot -> {
            var original = snapshot.reference();
            requireReceipt(receipt, original);
            metadata.getRetainedSnapshotPinProvider(session).orElseThrow().validateRetainedSnapshot(
                    catalog, receipt.table().schema(), receipt.table().table(), Long.toString(receipt.version()),
                    receipt.owner(), tableIdentity(original));
            return new Selection(original.version(), LanceSnapshotResolver.acceptedReadIdentity(original));
        });
    }

    @Override
    public void requireSelection(Receipt receipt, ConnectorReadSelection selected) {
        var original = find(receipt).orElseThrow(() ->
                new IllegalStateException("Original retained generation owner is absent")).reference();
        requireReceipt(receipt, original);
        var actual = metadata.retainedPublication(session, selected).orElseThrow(() ->
                new IllegalStateException("Selected output lacks its original accepted Lance publication"));
        requireReceipt(receipt, actual);
        if (!original.deployment().equals(actual.deployment()) || !original.tenant().equals(actual.tenant())
                || !original.tableId().equals(actual.tableId()) || original.generation() != actual.generation()
                || !original.datasetUri().equals(actual.datasetUri())
                || !SourceRetentionIdentity.from(original).equals(SourceRetentionIdentity.from(actual))
                || !sameScope(original, actual)
                || !selected.sourceIdentity().equals(LanceSnapshotResolver.acceptedReadIdentity(original))) {
            throw new IllegalStateException("Selected output differs from its immutable Lance generation");
        }
    }

    private static boolean sameScope(AcceptedSourceSnapshot original, AcceptedSourceSnapshot actual) {
        return original.exactRevisionScopeSha256().isEmpty()
                ? actual.exactRevisionScopeSha256().isEmpty()
                : Sha256Digests.equalSha256(original.exactRevisionScopeSha256(), actual.exactRevisionScopeSha256());
    }

    @Override
    public void release(Receipt receipt) {
        // The original V168 ledger contains the full immutable accepted publication even after the
        // visible table has retired. A retry never selects live HEAD or creates a new hold.
        find(receipt).ifPresent(snapshot -> {
            var original = snapshot.reference();
            requireReceipt(receipt, original);
            store.get().retentionAuthority().unpinRetainedSnapshot(
                    key(receipt), SourceRetentionIdentity.from(original), receipt.owner());
        });
    }

    @Override
    public boolean finishRetirementWithoutHead(Receipt receipt) {
        var authority = store.get().retentionAuthority();
        var originalKey = key(receipt);
        var proof = authority.generationOutputRetirement(originalKey, receipt).orElse(null);
        if (proof == null) return false;
        var original = proof.snapshot().reference();
        requireReceipt(receipt, original);
        if (proof.released()) return true;
        authority.unpinRetainedSnapshot(originalKey, SourceRetentionIdentity.from(original), receipt.owner());
        return authority.generationOutputRetirement(originalKey, receipt)
                .filter(state -> state.released()
                        && SourceRetentionIdentity.from(original).equals(
                                SourceRetentionIdentity.from(state.snapshot().reference())))
                .isPresent();
    }

    private Optional<SourceSnapshot> find(Receipt receipt) {
        return store.get().retentionAuthority().retainedGenerationOutput(key(receipt), receipt);
    }

    private SourceTableKey key(Receipt receipt) {
        if (!session.getCatalog().filter(catalog::equals).isPresent()
                || !session.getSchema().filter(receipt.table().schema()::equals).isPresent()) {
            throw new IllegalArgumentException("Generation output differs from its original connector scope");
        }
        return new SourceTableKey(LanceSessionIdentity.tenant(session), receipt.table());
    }

    private static TableIdentity tableIdentity(AcceptedSourceSnapshot original) {
        return new TableIdentity("LANCE", original.tableId(), original.datasetUri(),
                HexFormat.of().formatHex(original.schemaSha256()));
    }

    private static void requireReceipt(Receipt receipt, AcceptedSourceSnapshot original) {
        if (receipt.version() != original.version()
                || !Sha256Digests.equalSha256(receipt.fingerprint(), original.membershipId())
                || !Sha256Digests.equalSha256(receipt.manifestSha256(),
                        HexFormat.of().formatHex(original.manifestSha256()))) {
            throw new IllegalStateException("Accepted generation differs from its original committed output");
        }
    }
}
