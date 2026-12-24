package org.pangrova.protocol.catalog;

import com.google.protobuf.ByteString;
import com.google.protobuf.InvalidProtocolBufferException;
import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectReclaimEvidence;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.ConnectorMaintenanceRun;
import org.pangrova.connector.api.metadata.SourceSnapshot;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.v2.LanceSourceClosureProfile;

import java.util.List;
import java.util.Optional;

/** Exact Blob expiration under an admitted table-maintenance run. No caller selects a physical object. */
@Internal
public final class LanceBlobRetention {
    private static final int MAX_ORIGINAL_RETIREMENT_MEMBERS = 258;

    private LanceBlobRetention() {}

    public record Request(SourceSnapshot current, ConnectorMaintenanceRun run, String actor,
            long retainLast, long cutoffMillis, boolean dryRun, boolean extentRetirementQualified) {
        /** Historical connector and test callers cannot activate extent retirement. */
        public Request(SourceSnapshot current, ConnectorMaintenanceRun run, String actor,
                long retainLast, long cutoffMillis, boolean dryRun) {
            this(current, run, actor, retainLast, cutoffMillis, dryRun, false);
        }

        public Request {
            var table = current.table();
            var snapshot = current.reference();
            if (actor == null || actor.isBlank() || retainLast <= 0 || !table.datasetUri().startsWith("s3://")
                    || snapshot.exactRevisionScopeSha256().isEmpty()
                    || !snapshot.datasetUri().equals(table.datasetUri())
                    || snapshot.acceptedOriginRevision() != snapshot.deployment().revision()
                    || !snapshot.namingScheme().equals("V2")
                    || !java.util.Arrays.equals(snapshot.schemaSha256(), table.schemaSha256())
                    || !snapshot.tenant().equals(table.key().tenant()) || !snapshot.tableId().equals(table.tableId())
                    || snapshot.version() != table.version() || snapshot.generation() != table.generation()
                    || !LanceCompactionAuthority.version(table.tableId(), table.version(), table.revision())
                            .token().equals(run.versionBefore())) {
                throw new IllegalArgumentException("Blob expiration requires the admitted current S3 table");
            }
        }
    }

    /** The reservation comes from the immutable stage roster, never from SQL. */
    public record Member(String path, ExactObjectRevision revision, String sha256) {
        public Member {
            AcceptedSourceSnapshot.requireRelativePath(path);
            if (revision.provider() != StorageType.S3 || !Sha256Digests.isSha256Hex(sha256)
                    || revision.sizeBytes() <= 0 || !revision.objectKey().endsWith("/" + path)) {
                throw new IllegalArgumentException("Invalid Blob retirement receipt");
            }
        }

        public void requireEvidence(ExactObjectReclaimEvidence evidence) {
            if (!revision.equals(evidence.revision()) || !sha256.equals(evidence.checksumSha256())) {
                throw new IllegalArgumentException("Blob absence differs from its reserved revision");
            }
        }
    }

    public record Claim(String fingerprint, List<Member> members) {
        public Claim {
            members = List.copyOf(members);
            long segmentManifests = members.stream()
                    .filter(member -> member.path().startsWith("_pangrova/blob-segments/")).count();
            if (!Sha256Digests.isSha256Hex(fingerprint) || members.isEmpty()
                    || segmentManifests > 1 || members.size() - segmentManifests > MAX_ORIGINAL_RETIREMENT_MEMBERS
                    || members.stream().map(Member::path).distinct().count() != members.size()) {
                throw new IllegalArgumentException("Invalid immutable Blob retirement roster");
            }
        }
    }

    /** Join the already locked aborted pack receipt with its original producer and independent observer. */
    public static void requireOriginalAbortedExtent(AcceptedSourceSnapshot current, Claim claim,
            ExactObjectRevision exact, String checksum, long publishedVersion, byte[] rawInventory,
            byte[] rawObservation, byte[] selectionSha256, String observerId, byte[] observerRequest) {
        if (claim.members().size() != 1) throw invalidAbortedExtent();
        var member = claim.members().get(0);
        var inventory = LanceBlobExtentStageSeal.storedInventory(rawInventory);
        var root = inventory.getProducerExtentRoot();
        var pack = inventory.getMembers(inventory.getMembersCount() - 1);
        final LanceBlobCandidateObserveResult observed;
        try {
            observed = LanceBlobCandidateObserveResult.parseFrom(rawObservation);
        } catch (InvalidProtocolBufferException malformed) {
            throw invalidAbortedExtent();
        }
        var sourceScope = ByteString.copyFrom(LanceBlobExtentProfile.sourceScope(current));
        if (!member.revision().equals(exact) || !member.sha256().equals(checksum)
                || !inventory.hasProducerExtentRoot()
                || pack.getRole() != LanceBlobStageInventory.Member.Role.EXTENT_PACK
                || !root.getSourceScopeSha256().equals(sourceScope)
                || !root.getPublicationIntentSha256().equals(ByteString.fromHex(claim.fingerprint()))
                || root.getVersion() != publishedVersion
                || !pack.getRelativePath().equals(member.path()) || pack.getSizeBytes() != root.getPackBytes()
                || pack.getSizeBytes() != member.revision().sizeBytes()
                || !root.getPackSha256().equals(ByteString.fromHex(member.sha256()))
                || !pack.getSha256().equals(root.getPackSha256())) {
            throw invalidAbortedExtent();
        }
        if (!observed.getSdkJoined() || observed.getClosureProfileValue()
                        != LanceSourceClosureProfile.LANCE_SOURCE_CLOSURE_PROFILE_EXTENT_PACK_VALUE
                || !observed.getInventorySha256().equals(inventory.getInventorySha256())
                || !observed.getSelectionSha256().equals(ByteString.copyFrom(selectionSha256))
                || !observed.hasOriginalObserver()
                || !observed.getOriginalObserver().getInvocationId().equals(observerId)
                || !observed.getOriginalObserver().getRequestSha256().equals(ByteString.copyFrom(observerRequest))
                || observed.getRows() != root.getRows()
                || !observed.getPhysicalSchemaSha256().equals(inventory.getPhysicalSchemaSha256())
                || !observed.getSemanticSchemaSha256().equals(inventory.getSemanticSchemaSha256())
                || observed.getFieldRowsCount() != 1
                || observed.getFieldRows(0).getFieldId() != root.getBlobFieldId()
                || !observed.getFieldRows(0).hasExtentRoot()
                || !observed.getFieldRows(0).getExtentRoot().equals(root)) {
            throw invalidAbortedExtent();
        }
    }

    private static SecurityException invalidAbortedExtent() {
        return new SecurityException("Aborted extent pack lacks its exact original unreferenced receipt");
    }

    public interface Ledger {
        /** Dry runs return the same eligible roster and cannot create a retirement. */
        Optional<Claim> reserveBlobRetirement(Request request);
        void requireBlobRetirement(Request request, Claim original);
        void confirmBlobRetirement(Request request, Claim original, List<ExactObjectReclaimEvidence> evidence);
    }

    public record Outcome(boolean dryRun, int eligible, int absent) {
        public Outcome {
            if (eligible < 0 || absent < 0 || (dryRun ? absent != 0 : absent != eligible)) {
                throw new IllegalArgumentException("Inconsistent Blob expiration outcome");
            }
        }
    }

    public interface Controller {
        Outcome expireBlobs(ConnectorSession session, Request request, Runnable requireAuthority);
    }
}
