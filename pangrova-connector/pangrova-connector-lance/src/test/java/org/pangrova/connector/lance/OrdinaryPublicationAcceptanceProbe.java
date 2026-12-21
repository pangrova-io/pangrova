package org.pangrova.connector.lance;

import org.pangrova.connector.api.enums.SourceScalarIndexKind;
import org.pangrova.connector.api.enums.NativeWriteOperation;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ManagedSourceCatalog;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.metadata.SourceTableKey;
import org.pangrova.connector.api.index.SnapshotPinOwner;
import org.pangrova.protocol.catalog.LanceCompactionAuthority;

import static org.assertj.core.api.Assertions.assertThat;

/** Calls the actual private format transaction. Never publishes by inspecting or updating tables in the test. */
public final class OrdinaryPublicationAcceptanceProbe {
    private OrdinaryPublicationAcceptanceProbe() {}

    /** The actual already accepted Lance metadata supplies the new immutable index target state. */
    public static org.pangrova.protocol.catalog.LanceScalarIndexProposal scalarIndexProposal(
            ManagedSourceCatalog authority, LanceOutputHandle output, String executionId, int fieldId,
            org.pangrova.protocol.catalog.LanceScalarIndexProposal.Budget budget) {
        var store = new LanceCatalogStore(authority);
        var initial = output.table();
        var original = store.load(initial.catalog(), initial.tenantId(), initial.table());
        var accepted = store.loadSnapshot(original);
        var target = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                original.tableId(), original.datasetUri(), original.columns(), original.properties(),
                original.schemaFence(), original.version() + 1, original.revision() + 1, original.rowCount());
        var source = new org.pangrova.connector.api.metadata.SourceSnapshot(
                LanceCatalogStore.state(original), accepted.reference());
        var exact = (org.pangrova.protocol.catalog.SourceExactClosureAuthority) authority;
        var closure = exact.acceptedExactClosure(source.reference()).orElseThrow();
        var members = new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        exact.visitAcceptedExactMembers(source.reference(), members::add);
        return new org.pangrova.protocol.catalog.LanceScalarIndexProposal(executionId, "alice", source,
                LanceCatalogStore.state(target), closure, members, fieldId, "id", "scalar_id", SourceScalarIndexKind.BTREE, budget);
    }

    /** Actual format-owned typed column reconstruction, including declared vector dimensions. */
    public static org.pangrova.connector.api.metadata.table.ConnectorTableMetadata.Column exactColumn(LanceColumn column) {
        return column.metadata();
    }

    /** Use the official original accepted catalog state, not locally invented data/field authority. */
    public static org.pangrova.protocol.catalog.LanceOfficialIndexProposal officialIndexProposal(
            ManagedSourceCatalog authority, LanceOutputHandle output, String executionId, int fieldId, String field,
            org.pangrova.protocol.v2.LanceOfficialIndexSpec spec,
            org.pangrova.protocol.catalog.LanceOfficialIndexProposal.Budget budget) {
        var store = new LanceCatalogStore(authority);
        var initial = output.table();
        var original = store.load(initial.catalog(), initial.tenantId(), initial.table());
        var accepted = store.loadSnapshot(original);
        var target = new LanceTableHandle(original.catalog(), original.tenantId(), original.table(),
                original.tableId(), original.datasetUri(), original.columns(), original.properties(),
                original.schemaFence(), original.version() + 1, original.revision() + 1, original.rowCount());
        var source = new org.pangrova.connector.api.metadata.SourceSnapshot(
                LanceCatalogStore.state(original), accepted.reference());
        var exact = (org.pangrova.protocol.catalog.SourceExactClosureAuthority) authority;
        var closure = exact.acceptedExactClosure(source.reference()).orElseThrow();
        var members = new java.util.ArrayList<org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt>();
        exact.visitAcceptedExactMembers(source.reference(), members::add);
        return new org.pangrova.protocol.catalog.LanceOfficialIndexProposal(executionId, "alice", source,
                LanceCatalogStore.state(target), closure, members, fieldId, field, "official_" + field, spec, budget);
    }

    /** Enumerate exactly the same physical manifest partitions as the ordinary connector. */
    public static java.util.List<org.pangrova.protocol.v2.DataSplit> originalSplits(ManagedSourceCatalog authority,
            LanceOutputHandle output, org.pangrova.connector.api.session.ConnectorSession session,
            AcceptedSourceSnapshot accepted, org.pangrova.connector.api.metadata.NativeDatasetControlPlane nativeControl) {
        var table = new LanceCatalogStore(authority).load(output.table().catalog(), output.table().tenantId(),
                output.table().table());
        var result = new java.util.ArrayList<org.pangrova.protocol.v2.DataSplit>();
        var splits = new LancePartitionSplitSource(table, session, java.util.Optional.of(nativeControl), accepted);
        try {
            while (!splits.isFinished()) {
                for (var split : splits.getNextBatch(64)) {
                    result.add(((org.pangrova.protocol.source.CanonicalConnectorSplit) split).toDataSplit());
                }
            }
        } finally {
            splits.close();
        }
        return java.util.List.copyOf(result);
    }

    /** Test-only exact readback of an already accepted ordinary OSS version. */
    public static SourceSnapshot reopenCurrentOss(ManagedSourceCatalog authority, LanceTableHandle table,
            AcceptedSourceSnapshot expected) {
        var key = new SourceTableKey(table.tenantId(), table.table());
        var compaction = ((LanceCompactionAuthority.Provider) authority).lanceCompactionAuthority();
        var reopened = compaction.findOriginalOssMaintenanceHead(key, table.tableId(), table.datasetUri())
                .orElseThrow();
        assertThat(SourceRetentionIdentity.from(reopened.reference()))
                .isEqualTo(SourceRetentionIdentity.from(expected));
        return reopened;
    }

    public static AcceptedSourceSnapshot acceptAndReopen(ManagedSourceCatalog authority, LanceOutputHandle output,
            SourcePublicationReservation reservation, PreparedSourcePublication sealed, long rows) {
        var connector = new LanceCatalogStore(authority);
        var base = output.table();
        var operation = output.allocation().operation();
        var original = operation == NativeWriteOperation.OVERWRITE ? connector.ordinaryAppendBase(base) : null;
        if (original != null) {
            assertThat(original.snapshot().reference().version()).isEqualTo(base.version());
            assertThat(original.manifest().revision()).isEqualTo(output.ordinaryBaseManifestRevision());
        }
        var first = connector.accept(output, reservation, sealed, rows);
        boolean oss = LanceCompactionAuthority.usesOss(base.tableIdentity().orElseThrow());
        long totalRows = operation == NativeWriteOperation.APPEND ? Math.addExact(base.rowCount(), rows) : rows;
        AcceptedSourceSnapshot accepted;
        if (oss) {
            var reopened = reopenCurrentOss(authority, base, first.reference());
            assertThat(reopened.table().rows()).isEqualTo(totalRows);
            accepted = reopened.reference();
        } else {
            var reopened = connector.load(base.catalog(), base.tenantId(), base.table());
            assertThat(reopened.rowCount()).isEqualTo(totalRows);
            accepted = connector.loadSnapshot(reopened).reference();
        }
        assertThat(accepted.version()).isEqualTo(first.reference().version());
        assertThat(accepted.manifestSha256()).containsExactly(first.reference().manifestSha256());
        if (original != null) {
            var originalReference = original.snapshot().reference();
            var historicalReference = oss ? reopenRetainedOss(authority, base, originalReference)
                    : connector.loadSnapshot(base).reference();
            assertThat(historicalReference.version()).isEqualTo(originalReference.version());
            assertThat(historicalReference.version()).isLessThan(accepted.version());
            assertThat(historicalReference.manifestSha256()).containsExactly(originalReference.manifestSha256());
            assertThat(historicalReference.membershipId()).isEqualTo(originalReference.membershipId());
            var exact = (org.pangrova.protocol.catalog.SourceExactClosureAuthority) authority;
            var historicalSeal = exact.acceptedExactClosure(historicalReference).orElseThrow();
            assertThat(historicalSeal.manifest().revision()).isEqualTo(original.manifest().revision());
        }
        var replay = connector.accept(output, reservation, sealed, rows);
        assertThat(replay.reference().manifestSha256()).containsExactly(accepted.manifestSha256());
        assertThat(replay.reference().membershipId()).isEqualTo(accepted.membershipId());
        return accepted;
    }
    private static AcceptedSourceSnapshot reopenRetainedOss(ManagedSourceCatalog authority, LanceTableHandle base,
            AcceptedSourceSnapshot expected) {
        var key = new SourceTableKey(base.tenantId(), base.table());
        var publication = SourceRetentionIdentity.from(expected);
        var owner = SnapshotPinOwner.forTrainingDataset(expected.membershipId());
        authority.pinRetainedSnapshot(key, publication, owner);
        try {
            return authority.validateRetainedSnapshot(key, expected.version(), base.tableIdentity().orElseThrow(), owner)
                    .reference();
        } finally {
            authority.unpinRetainedSnapshot(key, publication, owner);
        }
    }

}
