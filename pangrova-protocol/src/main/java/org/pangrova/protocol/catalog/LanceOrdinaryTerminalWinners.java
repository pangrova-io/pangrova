package org.pangrova.protocol.catalog;

import java.util.Optional;
import java.util.Comparator;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.PhysicalWriteIssuance;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.storage.ObjectRevisionCodec;
import org.pangrova.protocol.source.SourceSnapshotCodec;
import org.pangrova.protocol.v2.AcceptedSourceSnapshotRef;
import org.pangrova.protocol.v2.Checksum;
import org.pangrova.protocol.v2.LanceWriteBinding;
import org.pangrova.protocol.v2.LanceWriteFragment;
import org.pangrova.protocol.v2.LanceWriteOperation;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.protocol.v2.WriteOutputBinding;

import java.util.Arrays;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.Set;
import java.util.List;

/** Canonical original ordinary winner projection. SQL stores only the decoded domain facts. */
@Internal
public final class LanceOrdinaryTerminalWinners {
    private LanceOrdinaryTerminalWinners() {}

    public record Intent(String queryId, String tenantId, String catalogName, String tableName,
            String ownerId, String ownerIncarnation, long executionFencingToken, String writeMode,
            long baseSnapshotId, byte[] writeOutputBinding, List<byte[]> fragments) {
        public Intent {
            writeOutputBinding = writeOutputBinding.clone();
            fragments = fragments.stream().map(byte[]::clone).toList();
        }

        @Override public byte[] writeOutputBinding() { return writeOutputBinding.clone(); }
        @Override public List<byte[]> fragments() { return fragments.stream().map(byte[]::clone).toList(); }
    }

    private static LanceWriteBinding binding(Intent intent) {
        try {
            var output = WriteOutputBinding.parseFrom(intent.writeOutputBinding());
            return output.hasLance() ? output.getLance() : LanceWriteBinding.getDefaultInstance();
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalStateException("Malformed durable source output", malformed);
        }
    }

    public static boolean ordinary(Intent intent) {
        return ordinary(binding(intent));
    }

    private static boolean ordinary(LanceWriteBinding lance) {
        return lance.hasOrdinaryFile() && StorageObjectScope.remoteProvider(lance.getDatasetUri()).isPresent();
    }

    /** A retained attestation, not a capability to read or delete the object. */
    public record WinningSidecar(org.pangrova.protocol.v2.TaskAttemptId attempt, long rows, ExactReceipt object) {}

    /** Read only the original Winner sidecars from an already verified complete ordinary INSERT redo. */
    public static List<WinningSidecar> originalSidecars(Intent intent) {
        var lance = binding(intent);
        if (!ordinary(lance) || !"INSERT".equals(intent.writeMode())
                || !LanceOrdinaryFilePlan.matchesMode(lance, intent.writeMode())
                || lance.getExpectedReadVersion() != intent.baseSnapshotId()
                || intent.fragments.isEmpty() || intent.fragments.size() > LanceOrdinaryPublication.MAX_WINNERS) {
            throw new IllegalArgumentException("Expected a bounded original ordinary INSERT cohort");
        }
        var seen = new HashSet<String>();
        var revisions = new HashSet<org.pangrova.common.file.ExactObjectRevision>();
        var sidecars = new java.util.ArrayList<WinningSidecar>(intent.fragments.size());
        for (var bytes : intent.fragments) {
            var winner = parse(bytes);
            requireFragment(intent, lance, winner);
            var original = transaction(lance, winner);
            if (!seen.add(winner.getTaskAttempt().getTaskId()) || !revisions.add(original.revision())) {
                throw new IllegalArgumentException("Duplicate elected original winner or sidecar");
            }
            sidecars.add(new WinningSidecar(winner.getTaskAttempt(), winner.getRowsWritten(), original));
        }
        return List.copyOf(sidecars);
    }

    /** Decode the complete bounded original terminal winner cohort. */
    public static List<Winner> require(Intent intent, SourcePublicationReservation reservation) {
        var lance = binding(intent);
        var base = reservation.base();
        var expectedBase = reservation.baseSnapshot().map(value -> SourceSnapshotCodec.encode(value,
                lance.getCatalog())).orElse(AcceptedSourceSnapshotRef.getDefaultInstance());
        if (!ordinary(lance) || !LanceOrdinaryFilePlan.matchesMode(lance, intent.writeMode())
                || intent.baseSnapshotId() != base.version()
                || lance.getExpectedReadVersion() != base.version() || !lance.getBaseSnapshot().equals(expectedBase)
                || lance.hasBaseSnapshot() != reservation.baseSnapshot().isPresent()
                || lance.getOrdinaryFile().hasBaseManifest() != reservation.baseSnapshot().isPresent()
                || lance.hasOriginalInputAllocation()
                || lance.hasOriginalInputTask() || lance.getOrdinaryFile().hasTaskAttempt()
                || !lance.getOrdinaryFile().getDataUri().isEmpty() || lance.getOrdinaryFile().getDataUrisCount() != 0
                || !lance.getDatasetUri().equals(base.datasetUri())
                || !Arrays.equals(base.schemaSha256(), lance.getSchemaFenceSha256().getDigest().toByteArray())
                || intent.fragments.isEmpty() || intent.fragments.size() > LanceOrdinaryPublication.MAX_WINNERS) {
            throw new IllegalStateException("Ordinary finalizer requires its bounded original write");
        }
        var updated = new HashSet<Long>();
        var winners = new java.util.ArrayList<Winner>();
        long written = 0;
        for (var bytes : intent.fragments) {
            var fragment = parse(bytes);
            requireFragment(intent, lance, fragment);
            requireUpdatedRows(fragment, updated);
            written = Math.addExact(written, fragment.getRowsWritten());
            winners.add(new Winner(intent, lance, fragment));
        }
        if (updated.size() > base.rows() || (LanceOrdinaryPublication.updatesStableRows(lance.getOperation())
                && written > LanceOrdinaryPublication.MAX_MUTATION_ROWS)) {
            throw new IllegalArgumentException("Ordinary mutation exceeds its accepted base or changed row bound");
        }
        return List.copyOf(winners);
    }

    /** Validate the replacement prefix of one winner against the whole cohort's stable row IDs. */
    public static long requireUpdatedRows(LanceWriteFragment fragment, Set<Long> updatedRowIds) {
        return requireUpdatedRows(fragment.getOperation(), fragment.getRowsWritten(),
                fragment.getUpdatedRowIdsList(), updatedRowIds);
    }

    static long requireUpdatedRows(LanceWriteOperation operation, long rows, List<Long> ids, Set<Long> updatedRowIds) {
        boolean mutation = LanceOrdinaryPublication.updatesStableRows(operation);
        if (rows < 0 || ids.size() > rows || (!mutation && !ids.isEmpty())
                || (mutation && rows > LanceOrdinaryPublication.MAX_MUTATION_ROWS)
                || (operation == LanceWriteOperation.LANCE_WRITE_OPERATION_UPDATE && rows != ids.size())) {
            throw new IllegalArgumentException("Ordinary winner rows differ from the replacement prefix");
        }
        for (long id : ids) {
            if (id < 0 || !updatedRowIds.add(id) || updatedRowIds.size() > LanceOrdinaryPublication.MAX_MUTATION_ROWS) {
                throw new IllegalArgumentException("Invalid or duplicate stable row ID in ordinary winner cohort");
            }
        }
        return ids.size();
    }

    private static LanceWriteFragment parse(byte[] bytes) {
        try {
            if (bytes.length == 0 || bytes.length > 64 * 1024) {
                throw new IllegalArgumentException("Ordinary terminal winner exceeds its original bound");
            }
            var result = LanceWriteFragment.parseFrom(bytes);
            if (!Arrays.equals(bytes, result.toByteArray())) {
                throw new IllegalArgumentException("Ordinary terminal winner is not its canonical receipt");
            }
            return result;
        } catch (InvalidProtocolBufferException malformed) {
            throw new IllegalArgumentException("Malformed ordinary terminal winner", malformed);
        }
    }

    /** Only the task that was actually elected can contribute its transaction. */
    public static void requireIssued(TaskRequest task, byte[] bytes) {
        LanceOrdinaryFilePlan.require(task);
        var winner = parse(bytes);
        if (!winner.getTaskAttempt().equals(task.getAttempt())) {
            throw new SecurityException("Lance winner differs from the issued Worker attempt");
        }
        var binding = task.getExecutionOptions().getWrite().getOutputBinding().getLance();
        var attempt = task.getAttempt();
        var owner = attempt.getExecutionOwner();
        requireFragment(attempt.getQueryOrJobId(), owner.getOwnerId(), owner.getOwnerIncarnation(),
                owner.getFencingToken(), task.getSecurity().getTenantId(), binding, winner);
        requireUpdatedRows(winner, new HashSet<>());
        transaction(binding, winner);
    }

    private static void requireFragment(Intent intent, LanceWriteBinding lance, LanceWriteFragment winner) {
        requireFragment(intent.queryId(), intent.ownerId(), intent.ownerIncarnation(), intent.executionFencingToken(),
                intent.tenantId(), lance, winner);
    }

    private static void requireFragment(String queryId, String ownerId, String incarnation, long token, String tenant,
            LanceWriteBinding lance, LanceWriteFragment winner) {
        var attempt = winner.getTaskAttempt();
        var reference = winner.getTransaction();
        if (!winner.getUnknownFields().asMap().isEmpty() || !reference.getUnknownFields().asMap().isEmpty()
                || winner.getContractVersion() != 2 || !winner.hasTaskAttempt()
                || !attempt.hasWorkerExecutionIdentity() || !attempt.hasExecutionOwner()
                || !attempt.getQueryOrJobId().equals(queryId)
                || !attempt.getExecutionOwner().getOwnerId().equals(ownerId)
                || !attempt.getExecutionOwner().getOwnerIncarnation().equals(incarnation)
                || attempt.getExecutionOwner().getFencingToken() != token
                || !winner.getWriteId().equals(lance.getWriteId())
                || !winner.getDatasetUri().equals(lance.getDatasetUri())
                || winner.getOperation() != lance.getOperation()
                || winner.getReadVersion() != lance.getExpectedReadVersion()
                || !winner.getSchemaFenceSha256().equals(lance.getSchemaFenceSha256().getDigest())
                || winner.getRowsWritten() < 0 || winner.getInputBytes() < 0
                || (winner.getRowsWritten() == 0 && winner.getInputBytes() != 0)
                || !winner.hasTransaction() || !reference.hasExactRevision() || !reference.getS3VersionId().isEmpty()
                || !reference.getTaskAttempt().equals(attempt) || !reference.getTenantId().equals(tenant)
                || !reference.getWriteId().equals(lance.getWriteId())
                || !reference.getGeneration().equals(lance.getGeneration())
                || reference.getSha256().getAlgorithm() != Checksum.Algorithm.ALGORITHM_SHA256
                || reference.getSha256().getDigest().size() != 32 || reference.getSizeBytes() <= 0
                || reference.getSizeBytes() > lance.getOrdinaryFile().getMaximumTransactionBytes()) {
            throw new IllegalStateException("Ordinary winner differs from its durable original write");
        }
    }

    private static ExactReceipt transaction(LanceWriteBinding lance, LanceWriteFragment winner) {
        var reference = winner.getTransaction();
        var digest = HexFormat.of().formatHex(reference.getSha256().getDigest().toByteArray());
        var prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), winner.getTaskAttempt());
        String relative = prefix + "/transaction-" + digest + ".pb";
        var revision = ObjectRevisionCodec.decode(reference.getExactRevision());
        if (!relative.equals(reference.getRelativeObjectKey()) || reference.getSizeBytes() != revision.sizeBytes()) {
            throw new IllegalArgumentException("Unexpected Lance transaction location or size");
        }
        return new ExactReceipt(lance.getDatasetUri() + "/" + relative, revision, digest);
    }

    public record Admission(PhysicalWriteIssuance allocation, String fingerprint, long deadlineMs,
            long maximumFileBytes) {}

    public static final class Winner {
        private final Intent intent;
        private final LanceWriteBinding lance;
        private final LanceWriteFragment fragment;

        private Winner(Intent intent, LanceWriteBinding lance, LanceWriteFragment fragment) {
            this.intent = intent;
            this.lance = lance;
            this.fragment = fragment;
        }

        public LanceWriteOperation operation() { return lance.getOperation(); }

        /** Retain the original task order and operation from this elected output. */
        public LanceOrdinaryPublication publication(SourcePublicationReservation reservation,
                List<LanceOrdinaryPublication.Winner> winners, long timestampMs, Optional<ExactReceipt> baseManifest) {
            var ordered = winners.stream().sorted(Comparator.comparingInt((LanceOrdinaryPublication.Winner value) ->
                    value.attempt().getStageId()).thenComparingInt(value -> value.attempt().getPartitionId())).toList();
            return new LanceOrdinaryPublication(reservation, ordered, timestampMs, baseManifest, operation());
        }

        /** Compare the original read receipt to the separately reopened accepted catalog member. */
        public void requireBaseReceipt(ExactReceipt original) {
            var receipt = lance.getOrdinaryFile().getBaseManifest();
            if (!lance.hasBaseSnapshot() || !lance.getOrdinaryFile().hasBaseManifest()
                    || !receipt.getRelativePath().equals(lance.getBaseSnapshot().getManifestRelativePath())
                    || !receipt.getContentSha256().equals(lance.getBaseSnapshot().getManifestSha256())
                    || !original.uri().equals(lance.getDatasetUri() + "/" + receipt.getRelativePath())
                    || !original.sha256().equals(HexFormat.of().formatHex(
                            receipt.getContentSha256().getDigest().toByteArray()))
                    || !original.revision().equals(ObjectRevisionCodec.decode(receipt.getRevision()))) {
                throw new IllegalStateException("Original ordinary parent manifest differs from accepted membership");
            }
        }

        public String taskId() { return fragment.getTaskAttempt().getTaskId(); }
        public SourceCatalogDeployment deployment() {
            var catalog = lance.getCatalog();
            return new SourceCatalogDeployment(catalog.getCatalogName(), catalog.getCatalogIncarnationId(),
                    catalog.getCatalogRevision());
        }
        public String datasetUri() { return lance.getDatasetUri(); }
        public String dataUri() {
            var prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), fragment.getTaskAttempt());
            return datasetUri() + "/data/" + prefix.substring(prefix.lastIndexOf('/') + 1) + ".lance";
        }
        public long maximumFileBytes() { return lance.getOrdinaryFile().getMaximumFileBytes(); }
        public boolean empty() { return fragment.getRowsWritten() == 0; }

        /** Decode the actual admitted task and reconstruct its original physical extent. */
        public Admission requireAdmission(byte[] sealBytes, PhysicalWriteIssuance actual) {
            try {
                var seal = TaskAdmissionSealRequest.parseFrom(sealBytes);
                var attempt = fragment.getTaskAttempt();
                CanonicalTaskAdmissionSeals.validate(seal, taskId());
                if (!seal.getAttempt().equals(attempt)) {
                    throw new IllegalStateException("Ordinary winner differs from original admission attempt");
                }
                var catalog = lance.getCatalog();
                var prefix = NativeWriteBinder.attemptPrefix(lance.getAllocationStagingPrefix(), attempt);
                var file = LanceOrdinaryFilePlan.boundRoster(lance, lance.getOrdinaryFile(), attempt,
                        actual.locations().size());
                var expected = new PhysicalWriteIssuance(intent.tenantId(), catalog.getConnectorProvider(),
                        catalog.getCatalogName(), catalog.getCatalogIncarnationId(), catalog.getCatalogRevision(),
                        intent.catalogName() + "." + intent.tableName(),
                        HexFormat.of().formatHex(
                                lance.getOutputHandle().getPayloadChecksum().getDigest().toByteArray()),
                        lance.getExpectedReadVersion(), lance.getWriteId(), lance.getGeneration(), file.getDataUri(),
                        Sha256Digests.sha256Hex(file.toByteArray()), file.getDataUrisList(),
                        new PhysicalWriteIssuance.OrdinaryTransaction(datasetUri() + "/" + prefix,
                                file.getMaximumTransactionBytes()));
                return new Admission(expected, Sha256Digests.sha256Hex(sealBytes), seal.getDeadlineEpochMs(),
                        file.getMaximumFileBytes());
            } catch (InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("Malformed original ordinary terminal admission", malformed);
            }
        }

        public ExactReceipt expectedTransaction() { return transaction(lance, fragment); }

        /** Match the independently verified original transaction slot. */
        public void requireTransaction(ExactReceipt receipt) {
            if (!expectedTransaction().equals(receipt)) {
                throw new IllegalStateException("Original ordinary TRANSACTION differs from its elected receipt");
            }
        }

        public LanceOrdinaryPublication.Winner retained(List<ExactReceipt> data, ExactReceipt transaction) {
            return new LanceOrdinaryPublication.Winner(fragment.getTaskAttempt(), data, transaction,
                    fragment.getRowsWritten(), fragment.getInputBytes(), fragment.getUpdatedRowIdsList());
        }
    }
}
