package org.pangrova.coordinator.testinfra;

import org.pangrova.security.api.enums.AuthorizedReadMode;
import org.pangrova.security.api.authorization.DeferredAuthorizationScope;
import org.pangrova.security.codec.authorization.DeferredAuthorizationScopeCodec;
import org.pangrova.security.api.enums.Privilege;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.commit.CdcSourceCommitIdentity;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.commit.WriteDeclarationSnapshot;

import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.persistence.query.api.commit.WriteCommitFingerprint;
import org.pangrova.persistence.query.api.enums.WriteCommitState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;
import org.pangrova.streaming.api.checkpoint.StreamState;

import javax.sql.DataSource;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/** Explicit immutable receipt for coordinator redo contracts, not authorization or execution proof. */
public final class CoordinatorWriteReceiptFixtures {
    private CoordinatorWriteReceiptFixtures() {}

    /** Creates a canonical ordinary receipt without provisioning any role, grant or tenant. */
    public static WriteAuthorizationReceipt receipt() {
        var table = new QualifiedTableName("fixture", "schema", "table");
        var declaration = new WriteDeclarationSnapshot(table, "0".repeat(64), "0".repeat(64), false);
        var permission = new DeferredAuthorizationScope.TablePermission(table, Set.of(), Privilege.INSERT,
                AuthorizedReadMode.NONE, DeferredAuthorizationScope.PolicySnapshot.empty());
        return DeferredAuthorizationScopeCodec.encodeWriteReceipt(new DeferredAuthorizationScope(List.of(permission),
                Optional.of(new DeferredAuthorizationScope.DefinitionSnapshot(declaration, List.of()))));
    }

    /** Test-only exact journal intent, not a connector publication or execution proof. */
    public static WriteCommitEntry cdcIntent(StreamState stream, CdcSourceCommitIdentity source) {
        String id = "receipt-" + UUID.randomUUID();
        var authority = receipt();
        byte[] output = {42};
        var fragments = List.of(new byte[]{1});
        String fingerprint = WriteCommitFingerprint.compute(new WriteCommitFingerprint.Intent(id, stream.tenantId(),
                "fixture", "schema.table", "INSERT", 1L, output, stream.creatorIdentity(), authority, null, source),
                fragments);
        return new WriteCommitEntry(id, "fixture", "schema.table", WriteCommitState.PENDING, System.currentTimeMillis(),
                fragments, "INSERT", fingerprint, stream.tenantId(), stream.creatorIdentity(), authority,
                1L, output, fingerprint, null, null, 0L, null, null, source);
    }

    /** Test-only compact receipt produced through the actual journal's ordinary lifecycle. */
    public static String committedCdc(DataSource db, StreamState stream,
            List<CdcSourceCommitIdentity.OffsetRange> ranges) {
        var intent = cdcIntent(stream, new CdcSourceCommitIdentity(stream.streamName(), stream.checkpointId(),
                ranges, Optional.empty(), Optional.empty()));
        var journal = new JdbcWriteCommitJournal(db);
        journal.recordIntent(intent);
        journal.markCommitted(intent.queryId());
        return intent.commitFingerprint();
    }
}
