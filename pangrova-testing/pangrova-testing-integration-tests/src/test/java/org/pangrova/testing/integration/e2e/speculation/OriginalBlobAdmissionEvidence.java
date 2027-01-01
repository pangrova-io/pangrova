package org.pangrova.testing.integration.e2e.speculation;

import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectLocation;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.server.coordinator.bootstrap.MetaWriteAdmissionFixture;

import java.io.DataInputStream;
import java.io.IOException;
import java.time.Duration;
import java.util.concurrent.Executors;

/** Reopen only the committed query's original admission under its current issuer and provider. */
record OriginalBlobAdmissionEvidence(byte[] writeOutputBinding, byte[] authorizationScope,
        String fingerprint, long base, String catalog, String table, ProcessMetaAuthority.OriginalWriteReceipt receipt) {
    static OriginalBlobAdmissionEvidence read(IndependentLocalProcesses processes, String id) throws IOException {
        var authority = processes.stageAuthority();
        return authority.meta().committed(authority.coordinator(), id);
    }

    static OriginalBlobAdmissionEvidence receive(ObjectLocation route, String execution, DataInputStream replies)
            throws IOException {
        if (!execution.equals(replies.readUTF())) throw new IOException("Unexpected execution");
        String owner = replies.readUTF();
        String incarnation = replies.readUTF();
        long fence = replies.readLong();
        String fingerprint = replies.readUTF();
        var kind = org.pangrova.protocol.meta.v1.SourceIntentKind.forNumber(replies.readInt());
        var table = java.util.UUID.fromString(replies.readUTF());
        long expected = replies.readLong();
        long committed = replies.readLong();
        if (kind == null || expected <= 0 || committed <= 0) throw new IOException("Invalid original source CAS");
        var receipt = new ProcessMetaAuthority.OriginalWriteReceipt(execution, fingerprint,
                org.pangrova.persistence.query.api.enums.WriteCommitState.COMMITTED, kind, table, expected, committed);
        int length = replies.readInt();
        if (length <= 0 || length > 1024 * 1024) throw new IOException("Invalid event length");
        byte[] header = replies.readNBytes(length);
        var version = new ExactObjectRevision(StorageType.valueOf(replies.readUTF()), replies.readUTF(),
                replies.readUTF(), replies.readUTF(), replies.readLong());
        String sha = replies.readUTF();
        long nanos = replies.readLong();
        long start = System.nanoTime();
        if (nanos <= 0 || !version.scopeSha256().equals(route.revisionScopeSha256())) {
            throw new IOException("Original journal custody unavailable");
        }
        route.requireRevisionPath(route.profile().type(), version);
        var cancellation = Executors.newSingleThreadScheduledExecutor();
        try (var provider = ObjectStoreProviders.openExplicit(route.profile())) {
            var raw = ExactObjectRangeTransfer.readVerifiedReserved(provider.accessor(route.profile()), route,
                    version, sha, version.sizeBytes(), bytes -> {
                        if (bytes != version.sizeBytes()) throw new IllegalStateException("Unexpected size");
                    }, () -> Duration.ofNanos(nanos - (System.nanoTime() - start)), cancellation, () -> {
                        if (System.nanoTime() - start >= nanos) throw new IllegalStateException("Expired proof");
                    });
            var entry = MetaWriteAdmissionFixture.admitted(header, raw, fingerprint, execution, owner,
                    incarnation, fence);
            if (!ProcessSecurityAuthority.TENANT.equals(entry.tenantId())
                    || !ProcessSecurityAuthority.USER.equals(entry.principal())) throw new IOException("Wrong subject");
            return new OriginalBlobAdmissionEvidence(entry.writeOutputBinding(),
                    entry.authorizationReceipt().authorizationScope(), entry.commitFingerprint(),
                    entry.baseSnapshotId(), entry.catalogName(), entry.tableName(), receipt);
        } finally {
            cancellation.shutdownNow();
        }
    }
}
