package org.pangrova.protocol.catalog;

import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceObjectPage;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Canonical private acknowledgment for a complete exact manifest/data closure. A qualified producer
 * must emit these bytes in its original joined response. This is not an existing Native response
 * codec, an authorization, or a way to upgrade an earlier acknowledgment by observing storage.
 */
public final class SourceExactClosureAck {
    public static final int PROTOCOL = 1;
    public static final long MAX_DATA_OBJECTS = (long) SourceObjectPage.MAX_PAGES * SourceObjectPage.MAX_PAGE_OBJECTS;

    private SourceExactClosureAck() { }

    /**
     * Domain-separated original response commitment for the durable joined invocation.
     * A read/CAS base is not
     * necessarily inherited data (OVERWRITE). The catalog must separately
     * verify the physical ancestry against the original durable reservation.
     */
    public static byte[] digest(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
            SourcePrepareInvocation invocation, ExactReceipt manifest, long count, String dataSha256) {
        Objects.requireNonNull(manifest);
        var base = reservation.base();
        var candidate = prepared.candidate();
        var scope = new CatalogObjectMembership.Scope(reservation.exactRevisionScopeSha256(), base.datasetUri());
        var receipt = manifest.toMembershipReceipt(scope);
        requireCandidate(reservation, prepared, invocation);
        requireClosure(reservation, prepared, receipt, count, dataSha256);
        var digest = Sha256Digests.sha256();
        var fields = new String[] {"pangrova-source-exact-closure-ack-v1",
                invocation.executionId(), invocation.fingerprint(), invocation.invocationId(),
                invocation.workerEndpoint(), invocation.afterPath(), prepared.inheritedMembership(),
                candidate.deployment().catalog(), candidate.deployment().incarnation(),
                candidate.tenant(), candidate.tableId(), scope.namespaceId(), scope.tableRoot(),
                candidate.manifestRelativePath(), candidate.namingScheme(),
                manifest.revision().provider().name(), manifest.revision().objectKey(),
                receipt.version(), receipt.sha256(), dataSha256};
        for (String field : fields) Sha256Digests.updateUtf8Frame(digest, field);
        digest.update(invocation.requestSha256());
        digest.update(candidate.schemaSha256());
        digest.update(prepared.objectsSha256());
        for (long value : new long[] {invocation.pageIndex(), candidate.acceptedOriginRevision(),
                candidate.generation(), candidate.version(), prepared.rows(), prepared.objectsCount(),
                receipt.bytes(), count}) {
            digest.update(ByteBuffer.allocate(Long.BYTES).putLong(value).array());
        }
        return digest.digest();
    }

    private static void requireCandidate(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
            SourcePrepareInvocation invocation) {
        var candidate = prepared.candidate();
        var base = reservation.base();
        if (!reservation.executionId().equals(invocation.executionId())
                || !reservation.fingerprint().equals(invocation.fingerprint())
                || !reservation.fingerprint().equals(candidate.membershipId())
                || !reservation.exactRevisionScopeSha256().equals(candidate.exactRevisionScopeSha256())
                || !candidate.datasetUri().equals(base.datasetUri())
                || !candidate.tenant().equals(base.key().tenant()) || !candidate.tableId().equals(base.tableId())
                || candidate.generation() != base.generation()
                || candidate.version() != Math.addExact(base.version(), 1)
                || candidate.acceptedOriginRevision() != candidate.deployment().revision()
                || !candidate.manifestRelativePath().equals(reservation.manifestRelativePath())
                || (!prepared.inheritedMembership().isEmpty()
                    && !Sha256Digests.equalSha256(prepared.inheritedMembership(), reservation.baseSnapshot()
                            .map(reference -> reference.membershipId()).orElse("")))) {
            throw new IllegalArgumentException("Incomplete exact source closure acknowledgment");
        }
    }

    private static void requireClosure(SourcePublicationReservation reservation, PreparedSourcePublication prepared,
            CatalogObjectMembership.Receipt receipt, long count, String dataSha256) {
        var candidate = prepared.candidate();
        if (!Arrays.equals(candidate.schemaSha256(), reservation.base().schemaSha256())
                || !receipt.uri().equals(reservation.base().datasetUri() + "/" + reservation.manifestRelativePath())
                || receipt.bytes() != candidate.manifestSize()
                || !Sha256Digests.equalSha256(receipt.sha256(), HexFormat.of().formatHex(candidate.manifestSha256()))
                || count < 0 || count > MAX_DATA_OBJECTS || (prepared.rows() > 0 && count == 0)
                || !Sha256Digests.isSha256Hex(dataSha256)) {
            throw new IllegalArgumentException("Incomplete exact source closure acknowledgment");
        }
    }
}
