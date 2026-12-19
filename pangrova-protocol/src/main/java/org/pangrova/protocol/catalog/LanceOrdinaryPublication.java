package org.pangrova.protocol.catalog;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.TaskAttemptId;

import java.nio.ByteBuffer;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/** Original catalog owner's retained ordinary write cohort, after the Worker has finished. */
@Internal
public record LanceOrdinaryPublication(SourcePublicationReservation reservation,
        List<Winner> winners, long timestampMs, Optional<ExactReceipt> baseManifest, LanceWriteOperation operation) {
    public static final int MAX_MUTATION_ROWS = 4096;
    public static final int MAX_WINNERS = 256;
    public static final long MAX_METADATA_BYTES = 8L * 1024 * 1024;
    private static final long UUID_VERSION_MASK = 0xffffffffffff0fffL;
    private static final long UUID_VERSION = 0x0000000000004000L;
    private static final long UUID_VARIANT_MASK = 0x3fffffffffffffffL;
    private static final long UUID_VARIANT = 0x8000000000000000L;

    public record Winner(TaskAttemptId attempt, List<ExactReceipt> data, ExactReceipt transaction, long rows,
            long inputBytes, List<Long> updatedRowIds) {
        public Winner(TaskAttemptId attempt, List<ExactReceipt> data, ExactReceipt transaction, long rows,
                long inputBytes) {
            this(attempt, data, transaction, rows, inputBytes, List.of());
        }

        public Winner(TaskAttemptId attempt, ExactReceipt data, ExactReceipt transaction, long rows,
                long inputBytes) {
            this(attempt, List.of(data), transaction, rows, inputBytes);
        }

        public Winner {
            Objects.requireNonNull(attempt);
            data = List.copyOf(data);
            updatedRowIds = List.copyOf(updatedRowIds);
            Objects.requireNonNull(transaction);
            if (rows < 0 || inputBytes < 0 || (rows == 0) != data.isEmpty()
                    || (rows == 0 && inputBytes != 0) || transaction.revision().sizeBytes() <= 0
                    || data.size() > MAX_WINNERS
                    || data.stream().anyMatch(receipt -> receipt.uri().equals(transaction.uri())
                            || receipt.revision().sizeBytes() <= 0)) {
                throw new IllegalArgumentException("Ordinary winner requires its actual closed file cohort");
            }
        }
    }

    public LanceOrdinaryPublication {
        Objects.requireNonNull(reservation);
        Objects.requireNonNull(baseManifest);
        winners = List.copyOf(winners);
        var base = reservation.base();
        boolean admitted = switch (operation) {
            case LANCE_WRITE_OPERATION_CREATE -> base.version() == 0;
            case LANCE_WRITE_OPERATION_APPEND -> base.version() > 0;
            case LANCE_WRITE_OPERATION_OVERWRITE -> base.version() > 0;
            case LANCE_WRITE_OPERATION_UPDATE, LANCE_WRITE_OPERATION_MERGE -> base.version() > 0
                    && StorageObjectScope.remoteProvider(base.datasetUri()).filter(StorageType.S3::equals).isPresent();
            default -> false;
        };
        if (!admitted || (base.version() == 0) != baseManifest.isEmpty()
                || (base.version() == 0) != reservation.baseSnapshot().isEmpty()
                || reservation.receiptProtocol() != SourcePublicationReservation.WINNER_CHECKSUM_V3
                || StorageObjectScope.remoteProvider(base.datasetUri()).isEmpty()
                || winners.isEmpty() || winners.size() > MAX_WINNERS
                || timestampMs <= 0 || !Sha256Digests.isSha256Hex(reservation.fingerprint())
                || !Sha256Digests.isSha256Hex(reservation.exactRevisionScopeSha256())) {
            throw new IllegalArgumentException("Ordinary publication requires its exact original remote reservation");
        }
        var provider = StorageObjectScope.requireRemoteProvider(base.datasetUri());
        var scope = new CatalogObjectMembership.Scope(reservation.exactRevisionScopeSha256(), base.datasetUri());
        var attempts = new HashSet<String>();
        var partitions = new HashSet<String>();
        var locations = new HashSet<String>();
        var updated = new HashSet<Long>();
        long written = 0;
        long totalMetadata = 0;
        int totalData = 0;
        if (baseManifest.isPresent()) {
            var accepted = reservation.baseSnapshot().orElseThrow();
            var receipt = baseManifest.orElseThrow();
            if (!accepted.exactRevisionScopeSha256().equals(reservation.exactRevisionScopeSha256())
                    || !receipt.uri().equals(base.datasetUri() + "/" + accepted.manifestRelativePath())
                    || receipt.revision().provider() != provider
                    || receipt.revision().sizeBytes() != accepted.manifestSize()
                    || !receipt.sha256().equals(HexFormat.of().formatHex(accepted.manifestSha256()))) {
                throw new IllegalArgumentException("Ordinary write differs from the exact accepted manifest");
            }
            receipt.toMembershipReceipt(scope);
            locations.add(receipt.uri());
            totalMetadata = receipt.revision().sizeBytes();
        }
        for (var winner : winners) {
            LanceOrdinaryTerminalWinners.requireUpdatedRows(operation, winner.rows(), winner.updatedRowIds(), updated);
            written = Math.addExact(written, winner.rows());
            var attempt = winner.attempt();
            if (!attempt.getQueryOrJobId().equals(reservation.executionId()) || !attempts.add(attempt.getTaskId())
                    || !partitions.add(attempt.getStageId() + ":" + attempt.getPartitionId())) {
                throw new IllegalArgumentException("Ordinary publication differs from its unique elected cohort");
            }
            var receipts = java.util.stream.Stream.concat(winner.data().stream(),
                    java.util.stream.Stream.of(winner.transaction())).toList();
            for (var receipt : receipts) {
                if (receipt.revision().provider() != provider || !locations.add(receipt.uri())) {
                    throw new IllegalArgumentException("Ordinary publication requires distinct original remote keys");
                }
                receipt.toMembershipReceipt(scope);
            }
            totalMetadata = Math.addExact(totalMetadata, winner.transaction().revision().sizeBytes());
            totalData = Math.addExact(totalData, winner.data().size());
        }
        if (updated.size() > base.rows() || (updatesStableRows(operation) && written > MAX_MUTATION_ROWS)) {
            throw new IllegalArgumentException("Ordinary mutation exceeds its accepted base or changed row bound");
        }
        if (totalMetadata > MAX_METADATA_BYTES || totalData > MAX_WINNERS) {
            throw new IllegalArgumentException("Ordinary publication exceeds the original bounded metadata cohort");
        }
    }

    /** Stable final SDK transaction identity, derived from the original immutable commit fingerprint. */
    public UUID transactionId() {
        var bytes = ByteBuffer.wrap(HexFormat.of().parseHex(reservation.fingerprint()));
        return new UUID((bytes.getLong() & UUID_VERSION_MASK) | UUID_VERSION,
                (bytes.getLong() & UUID_VARIANT_MASK) | UUID_VARIANT);
    }

    public String transactionRelativePath() {
        return "_transactions/" + reservation.base().version() + "-" + transactionId() + ".txn";
    }

    public static boolean updatesStableRows(LanceWriteOperation operation) {
        return operation == LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE
                || operation == LanceWriteOperation.LANCE_WRITE_OPERATION_MERGE;
    }

    private boolean inheritsBase() {
        return operation == LanceWriteOperation.LANCE_WRITE_OPERATION_APPEND || updatesStableRows(operation);
    }

    /** Physical ancestry is distinct from the exact snapshot used to fence a replacement. */
    public String inheritedMembership() {
        return inheritsBase()
                ? reservation.baseSnapshot().orElseThrow().membershipId() : "";
    }

    public long rows() {
        return inheritsBase()
                ? Math.addExact(reservation.base().rows(), appendedRows()) : appendedRows();
    }

    /** A stable-row replacement keeps its original logical row, including a matched MERGE. */
    public long appendedRows() {
        return winners.stream().mapToLong(winner -> winner.rows() - winner.updatedRowIds().size())
                .reduce(0, Math::addExact);
    }
}
