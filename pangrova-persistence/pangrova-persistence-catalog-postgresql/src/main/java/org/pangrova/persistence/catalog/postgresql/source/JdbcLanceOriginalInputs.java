package org.pangrova.persistence.catalog.postgresql.source;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.persistence.query.api.commit.WriteCommitEntry;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.v2.LanceOriginalArrowInputFragment;
import org.pangrova.protocol.v2.LanceBlobStageInputRequest;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.write.OriginalArrowInputReceiptCodec;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;

/** Reopens the original elected producer input from the existing task and write commit journals. */
final class JdbcLanceOriginalInputs {
    private static final int MAX_WIRE = 16 * 1024 * 1024;
    private static final int MAX_WINNERS = 256;

    private JdbcLanceOriginalInputs() {}

    static LanceBlobStageInputRequest reopen(Connection c, WriteCommitEntry intent,
            SourcePublicationReservation reservation, LanceWriteBinding original,
            LanceBlobStageEvidence.Expected grant) throws SQLException {
        if (!original.hasOriginalInputAllocation() || original.hasOriginalInputTask()) {
            throw new IllegalStateException("Blob stage requires the durable original input allocation");
        }
        var allocation = original.getOriginalInputAllocation();
        var fragments = intent.fragments();
        if (fragments.isEmpty() || fragments.size() > MAX_WINNERS) {
            throw new IllegalStateException("Blob stage requires its complete bounded elected input cohort");
        }
        var winners = new ArrayList<LanceOriginalArrowInputFragment>();
        var partitions = new HashSet<String>();
        var taskIds = new HashSet<String>();
        var objectIds = new HashSet<String>();
        var locations = new HashSet<String>();
        long rows = 0;
        long bytes = 0;
        long wire = allocation.getSerializedSize();
        for (byte[] fragment : fragments) {
            wire += fragment.length;
            if (wire > MAX_WIRE) {
                throw new IllegalStateException("Original Arrow winner metadata exceeds the stage request");
            }
            var winner = decode(fragment);
            OriginalArrowInputReceiptCodec.reopen(original, winner);
            var attempt = winner.getTaskAttempt();
            if (!attempt.getQueryOrJobId().equals(intent.queryId())
                    || !taskIds.add(attempt.getTaskId())
                    || !partitions.add(attempt.getStageId() + ":" + attempt.getPartitionId())
                    || winner.getRowsWritten() > allocation.getMaximumRows() - rows
                    || winner.getInputBytes() > allocation.getMaximumTotalBytes() - bytes) {
                throw new IllegalStateException("Original Arrow winners differ from the elected input cohort");
            }
            JdbcOriginalWorkerIssuance.requireNativeInputEvent(c, attempt, inventory(intent, original, winner));
            for (var object : winner.getObjectsList()) {
                if (!locations.add(object.getOpaqueUri()) || !objectIds.add(object.getObjectId())
                        || locations.size() > allocation.getMaximumObjects()) {
                    throw new IllegalStateException("Original Arrow input object cohort is not unique and bounded");
                }
            }
            rows += winner.getRowsWritten();
            bytes += winner.getInputBytes();
            winners.add(winner);
        }
        // The write fingerprint covers an unordered multiset. Restore the
        // physical input order independently of Coordinator report arrival.
        winners.sort(Comparator.comparingInt((LanceOriginalArrowInputFragment value) ->
                value.getTaskAttempt().getStageId()).thenComparingInt(value ->
                        value.getTaskAttempt().getPartitionId()));
        var transaction = ByteBuffer.allocate(16).putLong(grant.transaction().getMostSignificantBits())
                .putLong(grant.transaction().getLeastSignificantBits()).array();
        var request = LanceBlobStageInputRequest.newBuilder()
                .setPublicationIntentSha256(ByteString.copyFrom(HexFormat.of().parseHex(reservation.fingerprint())))
                .setTransactionUuid(ByteString.copyFrom(transaction)).setTimestampNanos(grant.timestampNanos())
                .setStageBytes(grant.stageBytes()).setMetadataBytes(grant.metadataBytes())
                .setAllocation(allocation).addAllWinners(winners).setRows(rows).setInputObjectBytes(bytes).build();
        if (rows == 0 || request.getSerializedSize() > MAX_WIRE) {
            throw new IllegalStateException("Original Arrow input stage request is empty or exceeds its bound");
        }
        return request;
    }

    private static LanceOriginalArrowInputFragment decode(byte[] bytes) {
        try {
            var fragment = LanceOriginalArrowInputFragment.parseFrom(bytes);
            if (!Arrays.equals(bytes, fragment.toByteArray())) {
                throw new IllegalArgumentException("Original Arrow winner is not its canonical retained receipt");
            }
            return fragment;
        } catch (InvalidProtocolBufferException invalid) {
            throw new IllegalArgumentException("Malformed original Arrow winner receipt", invalid);
        }
    }

    private static PhysicalWriteIssuance inventory(WriteCommitEntry intent, LanceWriteBinding original,
            LanceOriginalArrowInputFragment winner) {
        var catalog = original.getCatalog();
        var issued = winner.getIssuedTask();
        var hex = HexFormat.of();
        return new PhysicalWriteIssuance(intent.tenantId(), catalog.getConnectorProvider(), catalog.getCatalogName(),
                catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(),
                intent.catalogName() + "." + intent.tableName(),
                hex.formatHex(original.getOutputHandle().getPayloadChecksum().getDigest().toByteArray()),
                original.getExpectedReadVersion(), original.getWriteId(), original.getGeneration(),
                issued.getObjectUris(0), hex.formatHex(winner.getAllocationSha256().getDigest().toByteArray()),
                issued.getObjectUrisCount() == 1 ? java.util.List.of() : issued.getObjectUrisList());
    }
}
