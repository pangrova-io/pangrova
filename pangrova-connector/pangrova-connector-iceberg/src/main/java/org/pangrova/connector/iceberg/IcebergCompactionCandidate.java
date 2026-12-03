package org.pangrova.connector.iceberg;

import org.apache.iceberg.BaseTable;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.TableMetadata;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor;
import org.pangrova.connector.iceberg.write.IcebergCompactionExecutor.CompactionSummary;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.IcebergCatalogPublication;
import org.pangrova.common.text.Utf8Order;
import org.pangrova.protocol.catalog.IcebergCompactionAdmission;
import org.pangrova.protocol.catalog.IcebergCompactionTerminalEvidence;
import org.pangrova.protocol.catalog.CatalogWriteObjectReservation;
import org.pangrova.common.crypto.Sha256Digests;

import java.io.IOException;
import java.util.Map;
import java.util.Optional;

/** Stages a private SDK REPLACE using only the original parent and the admitted run's reserved FileIO. */
final class IcebergCompactionCandidate {
    record Candidate(String parentUri, String metadataUri, IcebergCatalogPublication.Evidence evidence,
            Map<String, CatalogObjectMembership.Receipt> inventory, CompactionSummary summary,
            IcebergCompactionTerminalEvidence terminalEvidence) {
        Candidate {
            inventory = Map.copyOf(inventory);
        }
    }

    private IcebergCompactionCandidate() {}

    static Optional<Candidate> stage(IcebergCompactionAdmission admission, IcebergReservedFileIO io)
            throws IOException {
        var plan = admission.plan();
        var run = admission.run();
        String parentUri = admission.parent().metadataUri();
        var statistics = new IcebergCompactionStatistics();
        var base = verifyOriginal(admission, plan, io, statistics);
        String candidateUri = IcebergWriteCandidate.candidateUri(plan, base);
        CompactionSummary fresh = null;
        if (!io.hasVerified(candidateUri)) {
            var table = new BaseTable(new IcebergWriteCandidate.CandidateOperations(io, base, candidateUri),
                    plan.qualifiedTable());
            fresh = IcebergCompactionExecutor.compact(table,
                    IcebergCompactionExecutor.DEFAULT_TARGET_FILE_SIZE_BYTES, run.runId());
            if (fresh.filesCompacted() == 0) {
                io.freeze();
                return Optional.empty();
            }
        }
        var candidate = IcebergPublicationMetadata.read(io, candidateUri);
        requireCandidate(run, base, candidate);
        var selected = new java.util.TreeMap<String, CatalogObjectMembership.Required>(Utf8Order::compareUnsigned);
        IcebergPublicationProof.verifyClosure(candidate, io,
                row -> IcebergPublicationProof.add(selected, row), statistics::candidate);
        var summary = statistics.summary();
        if (fresh != null && !fresh.equals(summary)) {
            throw new IllegalStateException("Iceberg compaction result differs from exact snapshot accounting");
        }
        var inventory = io.freeze();
        var evidence = IcebergPublicationProof.evidence(plan, candidate, selected, inventory);
        var terminalEvidence = IcebergCompactionTerminalEvidence.fromCandidate(admission, evidence,
                IcebergReadBinder.currentVersion(candidate).token());
        return Optional.of(new Candidate(parentUri, candidateUri, evidence, inventory, summary, terminalEvidence));
    }

    private static TableMetadata verifyOriginal(IcebergCompactionAdmission admission,
            CatalogWriteObjectReservation.Plan plan, IcebergReservedFileIO io, IcebergCompactionStatistics statistics)
            throws IOException {
        var run = admission.run();
        var parent = admission.parent();
        String parentUri = parent.metadataUri();
        if (!io.belongsTo(plan)) {
            throw new IllegalArgumentException("Iceberg compaction FileIO belongs to a different maintenance run");
        }
        io.requireRetainedMembers(parent.members());
        var base = IcebergPublicationMetadata.read(io, parentUri);
        if (base.formatVersion() != 2 || !base.uuid().equals(plan.tableUuid().toString())
                || !base.location().equals(plan.scope().tableRoot()) || !parentUri.equals(base.metadataFileLocation())
                || base.currentSnapshot() == null || base.currentSnapshot().snapshotId() != plan.baseSnapshot()
                || base.currentSnapshot().sequenceNumber() != parent.sequence()
                || !IcebergReadBinder.currentVersion(base).token().equals(run.versionBefore())) {
            throw new IllegalArgumentException("Iceberg compaction requires its observed exact version-2 parent");
        }
        // Prove the complete original closure before the SDK creates any new data or metadata objects.
        var original = new java.util.TreeMap<String, CatalogObjectMembership.Required>(Utf8Order::compareUnsigned);
        IcebergPublicationProof.verifyClosure(base, io,
                row -> IcebergPublicationProof.add(original, row), statistics::original);
        var originalEvidence = IcebergPublicationProof.evidence(plan, base, original, parent.members());
        if (original.size() != parent.members().size()
                || !Sha256Digests.equalSha256(originalEvidence.membershipDigest(), parent.digest())) {
            throw new IllegalStateException("Iceberg compaction parent differs from the accepted membership");
        }
        return base;
    }

    private static void requireCandidate(ConnectorMaintenanceRun run, TableMetadata base, TableMetadata next) {
        IcebergPublicationProof.requireUnchangedHistory(base, next);
        var parent = base.currentSnapshot();
        var snapshot = next.currentSnapshot();
        var log = next.previousFiles();
        if (!next.uuid().equals(base.uuid()) || !next.location().equals(base.location()) || snapshot == null
                || !Long.valueOf(parent.snapshotId()).equals(snapshot.parentId())
                || snapshot.sequenceNumber() != Math.addExact(base.lastSequenceNumber(), 1)
                || next.lastSequenceNumber() != snapshot.sequenceNumber() || log.isEmpty()
                || !log.get(log.size() - 1).file().equals(base.metadataFileLocation())
                || !DataOperations.REPLACE.equals(snapshot.operation())
                || !run.runId().toString().equals(snapshot.summary().get(IcebergCompactionExecutor.COMPACTION_RUN))) {
            throw new IllegalStateException("Iceberg compaction candidate differs from its run or original parent");
        }
    }
}
