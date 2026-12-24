package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence.PackRegistration;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.StageGrant;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObservedCandidate;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.ExtentInput;
import org.pangrova.protocol.v2.LanceBlobCandidateObserveResult;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec;
import org.pangrova.protocol.catalog.LanceBlobCandidateCodec.OriginalSelection;
import org.pangrova.protocol.catalog.LanceBlobStageAuthority.Progress;
import org.pangrova.protocol.catalog.LanceBlobStageRetirement;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence;
import org.pangrova.protocol.catalog.LanceBlobStageEvidence.Expected;
import org.pangrova.protocol.catalog.LanceBlobExtentStageSeal;
import org.pangrova.protocol.catalog.LanceBlobStageMemberCodec;
import org.pangrova.protocol.v2.LanceBlobStageInventory;
import org.pangrova.protocol.catalog.enums.CatalogWriteObjectState;
import org.pangrova.persistence.query.postgresql.transaction.JdbcWriteCommitJournal;

import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Optional;
import java.util.List;
import java.util.HexFormat;
import java.util.function.IntFunction;
import java.util.UUID;

/** All methods run in the existing fenced managed source candidate transaction. */
final class JdbcLanceBlobStages {
    private JdbcLanceBlobStages() {}

    private record Stage(StageGrant issued, int protocol, String producerState, byte[] inventory, byte[] retirement,
            byte[] observation, byte[] selectionSha256, String observerEndpoint,
            Optional<SourcePrepareInvocation> observer) {}

    private record MemberFacts(LanceBlobStageInventory inventory, IntFunction<ExactObjectRevision.Target> targets) {
        int memberCount() { return inventory.getMembersCount(); }
        LanceBlobStageEvidence.MemberSummary member(int ordinal) {
            var value = inventory.getMembers(ordinal);
            return new LanceBlobStageEvidence.MemberSummary(value.getRole().name(), value.getRelativePath(),
                    value.getSizeBytes(), HexFormat.of().formatHex(value.getSha256().toByteArray()));
        }
        ExactObjectRevision.Target target(int ordinal) { return targets.apply(ordinal); }
    }

    private static MemberFacts facts(LanceBlobStageEvidence legacy) {
        return new MemberFacts(legacy.inventory(), legacy::target);
    }

    private static MemberFacts extentFacts(SourcePublicationReservation reservation, LanceBlobStageInventory wire) {
        return new MemberFacts(wire, ordinal -> LanceBlobStageMemberCodec.target(reservation.base().datasetUri(),
                reservation.exactRevisionScopeSha256(), wire.getMembers(ordinal)));
    }

    private record CandidateSelection(LanceBlobStageEvidence.Candidate candidate,
            OriginalSelection selection) {}

    private record Slot(int ordinal, ExactObjectRevision.Target target, String uri, String sha256,
            CatalogWriteObjectState state, Optional<ExactObjectRevision> revision) {
        ExactReceipt receipt(ExactObjectRevision actual, String digest) {
            if (!target.acknowledged(actual.versionId()).equals(actual)
                    || !Sha256Digests.equalSha256(sha256, digest)) {
                throw new IllegalArgumentException("Blob receipt differs from original sealed member");
            }
            return new ExactReceipt(uri, actual, sha256);
        }
    }

    static StageGrant issue(Connection c, SourceCatalogDeployment deployment, SourcePublicationReservation reservation,
            ExecutionAnchor owner, Expected expected, String endpoint, byte[] requestDigest) throws SQLException {
        return issue(c, deployment, reservation, owner, expected, endpoint, requestDigest, 1);
    }

    static StageGrant issueExtent(Connection c, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation, ExecutionAnchor owner, Expected expected,
            String endpoint, byte[] requestDigest) throws SQLException {
        return issue(c, deployment, reservation, owner, expected, endpoint, requestDigest, 2);
    }

    private static StageGrant issue(Connection c, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation, ExecutionAnchor owner, Expected expected,
            String endpoint, byte[] requestDigest, int protocol) throws SQLException {
        var existing = read(c, reservation);
        if (existing.isPresent()) {
            var issued = existing.orElseThrow().issued();
            var invocation = issued.invocation();
            if (existing.orElseThrow().protocol() != protocol || !issued.expected().equals(expected)
                    || !invocation.workerEndpoint().equals(endpoint)
                    || !MessageDigest.isEqual(invocation.requestSha256(), requestDigest)) {
                throw new IllegalArgumentException("Blob stage differs from original durable grant");
            }
            return issued;
        }
        if (protocol == 2) {
            if (reservation.base().version() == 0) {
                if (JdbcSourceExactClosures.originalClosureEnrollment(c, reservation) != 2) {
                    throw new IllegalStateException("Original extent CREATE must enroll before its stage issuance");
                }
            } else {
                JdbcSourceExactClosures.enrollExtent(c, deployment, reservation);
            }
        } else {
            if (reservation.base().version() > 0) {
                var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
                JdbcLanceBlobParents.original(c, reservation, intent.writeOutputBinding());
            }
            JdbcSourceExactClosures.enroll(c, deployment, reservation);
        }
        var invocation = JdbcSourcePreparationInvocations.issue(c, reservation, owner, 0, "", endpoint, requestDigest);
        try (var insert = c.prepareStatement("""
                INSERT INTO managed_lance_blob_stages(fingerprint,invocation_id,transaction_uuid,timestamp_nanos,
                    stage_bytes,metadata_bytes) VALUES(?,?,?,?,?,?)
                """)) {
            insert.setString(1, reservation.fingerprint());
            insert.setString(2, invocation.invocationId());
            insert.setObject(3, expected.transaction());
            insert.setLong(4, expected.timestampNanos());
            insert.setLong(5, expected.stageBytes());
            insert.setLong(6, expected.metadataBytes());
            insert.executeUpdate();
        }
        return new StageGrant(invocation, expected, true);
    }

    /** Reopen the actual V191/V269/V330 original OSS Blob closure, never an ordinary final-file seal. */
    static boolean hasOriginalOssSeal(Connection c, AcceptedSourceSnapshot reference, boolean accepted)
            throws SQLException {
        if (!reference.datasetUri().startsWith("oss://") || reference.version() <= 0
                || reference.exactRevisionScopeSha256().isBlank()) return false;
        JdbcSourceExactClosures.requireLegacySourceProfile(c, reference, accepted);
        try (var query = c.prepareStatement("""
                SELECT EXISTS(SELECT 1 FROM managed_lance_blob_stages WHERE fingerprint=?) AS enrolled,
                    EXISTS(SELECT 1 FROM managed_lance_blob_stages b
                        JOIN managed_source_publications p USING(fingerprint)
                        JOIN managed_source_exact_closure_intents i USING(fingerprint)
                        JOIN managed_source_exact_closure_seals s USING(fingerprint)
                        JOIN managed_source_prepare_invocations producer ON producer.invocation_id=b.invocation_id
                        JOIN managed_source_prepare_invocations observer
                            ON observer.invocation_id=b.candidate_observer_invocation_id
                        JOIN managed_source_exact_closure_receipts r ON r.fingerprint=s.fingerprint
                            AND r.relative_path=s.manifest_relative_path
                        WHERE b.fingerprint=? AND p.state IN ('PREPARED','ACCEPTED') AND (NOT ? OR p.state='ACCEPTED')
                            AND p.catalog_name=? AND p.catalog_incarnation=? AND p.catalog_revision=?
                            AND p.tenant_id=? AND p.table_id=? AND p.generation=? AND p.dataset_uri=?
                            AND p.base_version>=0 AND p.published_version=p.base_version+1 AND p.published_version=?
                            AND (p.base_version=0)=(p.inherited_membership IS NULL)
                            AND p.exact_receipt_protocol=3 AND p.exact_revision_scope_sha256=?
                            AND i.scope_sha256=p.exact_revision_scope_sha256
                            AND i.base_membership IS NOT DISTINCT FROM p.inherited_membership
                            AND p.manifest_relative_path=? AND p.manifest_sha256=? AND p.schema_sha256=?
                            AND p.manifest_size=? AND p.naming_scheme='V2'
                            AND r.provider='OSS' AND r.scope_sha256=i.scope_sha256
                            AND r.size_bytes=p.manifest_size AND r.content_sha256=encode(p.manifest_sha256,'hex')
                            AND b.retirement_bytes IS NOT NULL AND b.candidate_observation_bytes IS NOT NULL
                            AND producer.state='DRAINED' AND producer.fingerprint=p.fingerprint
                            AND producer.execution_id=p.execution_id AND s.invocation_id=b.invocation_id
                            AND producer.response_sha256=sha256(b.retirement_bytes)
                            AND s.response_sha256=sha256(b.retirement_bytes)
                            AND observer.state='DRAINED' AND observer.fingerprint=p.fingerprint
                            AND observer.execution_id=p.execution_id
                            AND observer.worker_endpoint=b.candidate_observer_endpoint
                            AND observer.worker_endpoint<>producer.worker_endpoint
                            AND observer.response_sha256=sha256(b.candidate_observation_bytes)
                            AND s.candidate_observation_sha256=sha256(b.candidate_observation_bytes)) AS sealed
                """)) {
            int index = 1;
            query.setString(index++, reference.membershipId());
            query.setString(index++, reference.membershipId());
            query.setBoolean(index++, accepted);
            query.setString(index++, reference.deployment().catalog());
            query.setString(index++, reference.deployment().incarnation());
            query.setLong(index++, reference.acceptedOriginRevision());
            query.setString(index++, reference.tenant());
            query.setString(index++, reference.tableId());
            query.setLong(index++, reference.generation());
            query.setString(index++, reference.datasetUri());
            query.setLong(index++, reference.version());
            query.setString(index++, reference.exactRevisionScopeSha256());
            query.setString(index++, reference.manifestRelativePath());
            query.setBytes(index++, reference.manifestSha256());
            query.setBytes(index++, reference.schemaSha256());
            query.setLong(index, reference.manifestSize());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Missing original OSS Blob closure observation");
                if (!row.getBoolean("enrolled")) return false;
                if (!row.getBoolean("sealed")) {
                    throw new IllegalStateException("Original OSS Blob closure lacks its exact independent seal");
                }
                return true;
            }
        }
    }

    static LanceBlobStageEvidence.AcceptedField acceptedField(Connection connection,
            AcceptedSourceSnapshot source) throws SQLException {
        JdbcSourceExactClosures.requireLegacySourceProfile(connection, source, true);
        try (var query = connection.prepareStatement("""
                SELECT b.inventory_bytes FROM managed_lance_blob_stages b
                JOIN managed_source_publications p USING (fingerprint)
                JOIN managed_source_exact_closure_seals s USING (fingerprint, invocation_id)
                WHERE b.fingerprint=? AND p.state='ACCEPTED' AND p.published_version=?
                    AND p.manifest_sha256=? AND b.candidate_observation_bytes IS NOT NULL
                    AND s.response_sha256=sha256(b.retirement_bytes)
                """)) {
            query.setString(1, source.membershipId());
            query.setLong(2, source.version());
            query.setBytes(3, source.manifestSha256());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalArgumentException("Missing accepted Blob inventory");
                var field = LanceBlobStageEvidence.acceptedField(source, row.getBytes(1));
                if (row.next()) throw new IllegalStateException("Ambiguous accepted Blob inventory");
                return field;
            }
        }
    }

    static Optional<StageGrant> reopen(Connection c, SourcePublicationReservation reservation) throws SQLException {
        return read(c, reservation).map(Stage::issued);
    }

    static Optional<StageGrant> reopenExtentStage(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        return reopenStage(c, reservation, 2);
    }

    static Optional<StageGrant> reopenLegacyStage(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        return reopenStage(c, reservation, 1);
    }

    private static Optional<StageGrant> reopenStage(Connection c, SourcePublicationReservation reservation,
            int protocol) throws SQLException {
        return read(c, reservation).map(stage -> {
            if (stage.protocol() != protocol) {
                throw new IllegalStateException("Original Blob stage uses a different closure profile");
            }
            return stage.issued();
        });
    }

    private static Optional<Stage> read(Connection c, SourcePublicationReservation reservation) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT s.*,x.protocol AS closure_protocol,i.state AS producer_state,
                    i.execution_id,i.worker_endpoint,i.request_sha256,i.page_index,i.after_path,
                    o.invocation_id AS observer_id,o.execution_id AS observer_execution,
                    o.worker_endpoint AS observer_worker,o.request_sha256 AS observer_sha,
                    o.page_index AS observer_page,o.after_path AS observer_after
                FROM managed_lance_blob_stages s JOIN managed_source_prepare_invocations i USING(invocation_id)
                JOIN managed_source_exact_closure_intents x ON x.fingerprint=s.fingerprint
                LEFT JOIN managed_source_prepare_invocations o ON o.invocation_id=s.candidate_observer_invocation_id
                WHERE s.fingerprint=? FOR UPDATE OF s
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var invocation = new SourcePrepareInvocation(row.getString("execution_id"),
                        reservation.fingerprint(), row.getString("invocation_id"), row.getInt("page_index"),
                        row.getString("after_path"), row.getString("worker_endpoint"), row.getBytes("request_sha256"));
                var expected = new Expected(row.getObject("transaction_uuid", UUID.class),
                        row.getLong("timestamp_nanos"), row.getLong("stage_bytes"), row.getLong("metadata_bytes"));
                String observerId = row.getString("observer_id");
                Optional<SourcePrepareInvocation> observer = observerId == null ? Optional.empty()
                        : Optional.of(new SourcePrepareInvocation(row.getString("observer_execution"),
                                reservation.fingerprint(), observerId, row.getInt("observer_page"),
                                row.getString("observer_after"), row.getString("observer_worker"),
                                row.getBytes("observer_sha")));
                return Optional.of(new Stage(new StageGrant(invocation, expected, false),
                        row.getInt("closure_protocol"),
                        row.getString("producer_state"), row.getBytes("inventory_bytes"),
                                row.getBytes("retirement_bytes"),
                        row.getBytes("candidate_observation_bytes"), row.getBytes("candidate_selection_sha256"),
                        row.getString("candidate_observer_endpoint"), observer));
            }
        }
    }

    static LanceBlobStageEvidence observe(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] response) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        var origin = stage.issued().invocation();
        requireInvocation(origin, invocation);
        if (stage.protocol() != 1) throw new IllegalStateException("Legacy Blob inventory cannot read extent profile");
        var evidence = LanceBlobStageEvidence.verify(reservation, stage.issued().expected(), response);
        if (stage.inventory() != null) {
            if (!Arrays.equals(stage.inventory(), response)) {
                throw new IllegalArgumentException("Blob stage differs from original stored inventory");
            }
            return evidence;
        }
        // Keep the original SDK invocation ISSUED. The inventory is not retirement
        // or drain of the live stage; marking DRAINED now would misstate the lifecycle.
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_stages SET inventory_bytes=?,member_count=? WHERE fingerprint=?
                """)) {
            update.setBytes(1, response);
            update.setInt(2, evidence.memberCount());
            update.setString(3, reservation.fingerprint());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Blob stage reservation lost");
        }
        reserveMembers(c, reservation, facts(evidence), 0);
        return evidence;
    }

    /** Initial P2 proof registers only the original prefix; provider versions are not predicted. */
    static LanceBlobExtentStageSeal.Initial observeExtentInitial(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobExtentStageSeal.Origin prior, byte[] response)
            throws SQLException {
        var stage = requireExtentStage(c, reservation, invocation);
        var initial = LanceBlobExtentStageSeal.initial(reservation, stage.issued().expected(), prior, response);
        if (stage.inventory() != null) {
            var stored = LanceBlobExtentStageSeal.storedInventory(stage.inventory());
            var original = stored.hasProducerExtentRoot()
                    ? LanceBlobExtentStageSeal.recoverInitial(reservation, stage.issued().expected(),
                            prior, stage.inventory())
                    : LanceBlobExtentStageSeal.initial(reservation, stage.issued().expected(), prior,
                            stage.inventory());
            if (!initial.rawSha256().equals(original.rawSha256())
                    || !initial.inventory().equals(original.inventory())) {
                throw new IllegalArgumentException("Original Blob extent prefix changed on replay");
            }
            return original;
        }
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_stages SET inventory_bytes=?,member_count=?
                WHERE fingerprint=? AND inventory_bytes IS NULL
                """)) {
            update.setBytes(1, response);
            update.setInt(2, initial.inventory().getMembersCount());
            update.setString(3, reservation.fingerprint());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Original Blob extent prefix lost its owner");
            }
        }
        reserveMembers(c, reservation, extentFacts(reservation, initial.inventory()), 0);
        return initial;
    }

    /** Fenced original stored P2 inventory; no flat receipt or new grant. */
    static Optional<LanceBlobStageInventory> reopenExtentInventory(Connection c,
            SourcePublicationReservation reservation) throws SQLException {
        var stage = read(c, reservation);
        if (stage.isEmpty()) return Optional.empty();
        if (stage.orElseThrow().protocol() != 2) {
            throw new IllegalStateException("Original Blob stage is not extent profile");
        }
        return Optional.ofNullable(stage.orElseThrow().inventory()).map(LanceBlobExtentStageSeal::storedInventory);
    }

    private static Stage requireExtentStage(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        requireInvocation(stage.issued().invocation(), invocation);
        if (stage.protocol() != 2 || !"ISSUED".equals(stage.producerState()) || stage.retirement() != null
                || stage.observation() != null || stage.selectionSha256() != null || stage.observerEndpoint() != null
                || stage.observer().isPresent()) {
            throw new IllegalStateException("Blob extent phase requires the same original live stage");
        }
        return stage;
    }

    record ExtentPrefix(LanceBlobExtentStageSeal.Initial initial, List<ExactReceipt> verified,
            Optional<LanceBlobStageInventory> terminal) {}

    static ExtentPrefix verifiedExtentPrefix(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobExtentStageSeal.Origin prior) throws SQLException {
        var stage = requireExtentStage(c, reservation, invocation);
        var wire = LanceBlobExtentStageSeal.storedInventory(stage.inventory());
        var initial = wire.hasProducerExtentRoot()
                ? LanceBlobExtentStageSeal.recoverInitial(reservation, stage.issued().expected(), prior,
                        stage.inventory())
                : LanceBlobExtentStageSeal.initial(reservation, stage.issued().expected(), prior, stage.inventory());
        var verified = verifiedMembers(c, reservation, extentFacts(reservation, wire),
                initial.inventory().getMembersCount());
        var terminal = wire.hasProducerExtentRoot()
                ? Optional.of(LanceBlobExtentStageSeal.finalInventory(reservation, stage.issued().expected(),
                        initial, prior, verified, stage.inventory())) : Optional.<LanceBlobStageInventory>empty();
        return new ExtentPrefix(initial, verified, terminal);
    }

    /** Freeze the one exact terminal member on the original row and reserve it atomically. */
    static LanceBlobStageInventory finalizeExtent(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobExtentStageSeal.Origin prior, byte[] response)
            throws SQLException {
        var stage = requireExtentStage(c, reservation, invocation);
        var prefix = verifiedExtentPrefix(c, reservation, invocation, prior);
        var terminal = LanceBlobExtentStageSeal.finalInventory(reservation, stage.issued().expected(),
                prefix.initial(), prior, prefix.verified(), response);
        if (prefix.terminal().isPresent()) {
            if (!Arrays.equals(stage.inventory(), response)) {
                throw new IllegalArgumentException("Original Blob extent terminal inventory changed on replay");
            }
            return terminal;
        }
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_stages SET inventory_bytes=?,member_count=?
                WHERE fingerprint=? AND inventory_bytes=? AND member_count=?
                """)) {
            update.setBytes(1, response);
            update.setInt(2, terminal.getMembersCount());
            update.setString(3, reservation.fingerprint());
            update.setBytes(4, stage.inventory());
            update.setInt(5, prefix.initial().inventory().getMembersCount());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Original Blob extent terminal lost its owner");
            }
        }
        reserveMembers(c, reservation, extentFacts(reservation, terminal), terminal.getMembersCount() - 1);
        return terminal;
    }

    private static void requireInvocation(SourcePrepareInvocation origin, SourcePrepareInvocation invocation) {
        if (!origin.executionId().equals(invocation.executionId())
                || !origin.fingerprint().equals(invocation.fingerprint())
                || !origin.invocationId().equals(invocation.invocationId())
                || !origin.workerEndpoint().equals(invocation.workerEndpoint())
                || origin.pageIndex() != invocation.pageIndex() || !origin.afterPath().equals(invocation.afterPath())
                || !MessageDigest.isEqual(origin.requestSha256(), invocation.requestSha256())) {
            throw new IllegalArgumentException("Blob stage inventory differs from its original invocation");
        }
    }

    static Progress progress(Connection c, SourcePublicationReservation reservation, int ordinal) throws SQLException {
        var slot = require(c, reservation, memberFacts(c, reservation), ordinal);
        return new Progress(slot.ordinal(), slot.state(), slot.revision());
    }

    static Optional<byte[]> retirement(Connection c, SourcePublicationReservation reservation) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        if (stage.retirement() == null) return Optional.empty();
        var invocation = stage.issued().invocation();
        LanceBlobStageRetirement.verify(invocation, stage.retirement());
        JdbcSourcePreparationInvocations.requireJoinedResponse(c, invocation,
                Sha256Digests.sha256().digest(stage.retirement()));
        return Optional.of(stage.retirement().clone());
    }

    static byte[] retire(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] response) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        requireInvocation(stage.issued().invocation(), invocation);
        LanceBlobStageRetirement.verify(invocation, response);
        if (stage.retirement() != null) {
            if (!Arrays.equals(stage.retirement(), response)) {
                throw new IllegalArgumentException("Blob stage retirement differs from original stored proof");
            }
            return retirement(c, reservation).orElseThrow();
        }
        // Reopen every individually verified exact provider receipt before
        // admitting actual local retirement. This cannot publish the source.
        verified(c, reservation);
        return persistRetirement(c, reservation, invocation, response);
    }

    /** The same original retirement, only after the exact terminal provider receipt joins. */
    static byte[] retireExtent(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobExtentStageSeal.Origin prior, byte[] response)
            throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        requireInvocation(stage.issued().invocation(), invocation);
        if (stage.protocol() != 2) throw new IllegalStateException("Original retirement is not extent profile");
        LanceBlobStageRetirement.verify(invocation, response);
        if (stage.retirement() != null) {
            if (!Arrays.equals(stage.retirement(), response)) {
                throw new IllegalArgumentException("Original extent retirement changed on replay");
            }
            return retirement(c, reservation).orElseThrow();
        }
        var prefix = verifiedExtentPrefix(c, reservation, invocation, prior);
        var terminal = prefix.terminal().orElseThrow(() ->
                new IllegalStateException("Original extent cannot retire without the terminal inventory"));
        verifiedMembers(c, reservation, extentFacts(reservation, terminal), terminal.getMembersCount());
        return persistRetirement(c, reservation, invocation, response);
    }

    private static byte[] persistRetirement(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] response) throws SQLException {
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_stages SET retirement_bytes=? WHERE fingerprint=?
                    AND retirement_bytes IS NULL
                """)) {
            update.setBytes(1, response);
            update.setString(2, reservation.fingerprint());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Original Blob retirement lost its owner");
        }
        JdbcSourcePreparationInvocations.acknowledge(c, reservation, invocation,
                Sha256Digests.sha256().digest(response));
        return response.clone();
    }

    /** The original private candidate is immutable; no accepted-source rows are constructed. */
    static Optional<org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObserverGrant> observer(
            Connection c, SourcePublicationReservation reservation) throws SQLException {
        return read(c, reservation).flatMap(Stage::observer).map(value ->
                new org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObserverGrant(value, false));
    }

    static org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObserverGrant issueObserver(
            Connection c, SourcePublicationReservation reservation, ExecutionAnchor current,
            LanceBlobCandidateCodec.OriginalObserverCall call, String endpoint) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        var selected = candidateSelection(c, reservation, stage);
        return issueOriginalObserver(c, reservation, current, call, endpoint, stage, selected.selection());
    }

    static org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObserverGrant issueExtentObserver(
            Connection c, SourcePublicationReservation reservation, ExecutionAnchor current,
            LanceBlobCandidateCodec.OriginalObserverCall call, String endpoint, ExtentInput input) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        return issueOriginalObserver(c, reservation, current, call, endpoint, stage,
                extentCandidateSelection(c, reservation, stage, input));
    }

    private static org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObserverGrant issueOriginalObserver(
            Connection c, SourcePublicationReservation reservation, ExecutionAnchor current,
            LanceBlobCandidateCodec.OriginalObserverCall call, String endpoint, Stage stage,
            OriginalSelection selected) throws SQLException {
        if (!call.matches(reservation, stage.issued(), selected)
                || stage.issued().invocation().workerEndpoint().equals(endpoint)) {
            throw new IllegalArgumentException("Original Blob observer differs from its durable retired candidate");
        }
        if (stage.observer().isPresent()) {
            // Even an identical pending call is not permission for another dispatch.
            return new org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObserverGrant(
                    stage.observer().orElseThrow(), false);
        }
        if (stage.observation() != null) {
            throw new IllegalStateException("Historical observed Blob cannot issue another observer");
        }
        var observer = JdbcSourcePreparationInvocations.issue(c, reservation, current, 0, "", endpoint, call.sha256());
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_stages SET candidate_observer_invocation_id=?
                WHERE fingerprint=? AND candidate_observer_invocation_id IS NULL
                    AND candidate_observation_bytes IS NULL
                """)) {
            update.setString(1, observer.invocationId());
            update.setString(2, reservation.fingerprint());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Original Blob observer lost its owner");
        }
        return new org.pangrova.protocol.catalog.LanceBlobStageAuthority.ObserverGrant(observer, true);
    }

    /** Only independently witnessed original producer and candidate reader permit an exact hold release. */
    static boolean originalReadersJoined(Connection c, SourcePublicationReservation reservation) throws SQLException {
        var loaded = read(c, reservation);
        if (loaded.isEmpty()) return false;
        var stage = loaded.orElseThrow();
        if (stage.retirement() == null || stage.observation() == null || stage.observer().isEmpty()) {
            // A historical, absent or unknown observer is not evidence of no read.
            return false;
        }
        retirement(c, reservation).orElseThrow();
        JdbcSourcePreparationInvocations.requireJoinedResponse(c, stage.observer().orElseThrow(),
                Sha256Digests.sha256().digest(stage.observation()));
        return true;
    }

    static Optional<ObservedCandidate> candidate(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        var existing = read(c, reservation);
        if (existing.isEmpty() || existing.orElseThrow().observation() == null) return Optional.empty();
        var stage = existing.orElseThrow();
        var selection = candidateSelection(c, reservation, stage);
        return Optional.of(reopenCandidate(c, stage, selection));
    }

    static ObservedCandidate observeCandidate(Connection c, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobCandidateCodec.OriginalObserverCall call,
            byte[] originalResponse) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        var observer = stage.observer().orElseThrow(() ->
                new IllegalStateException("Blob candidate requires its independently issued observer"));
        requireInvocation(observer, invocation);
        var retained = candidateSelection(c, reservation, stage);
        if (!call.matches(reservation, stage.issued(), retained.selection())) {
            throw new IllegalArgumentException("Blob candidate differs from original durable retired selection");
        }
        var receipt = LanceBlobCandidateCodec.observeOriginal(retained.candidate(), observer.workerEndpoint(),
                retained.selection(), originalResponse);
        LanceBlobCandidateCodec.requireResult(call.issue(observer), receipt.observation());
        if (stage.observation() != null) {
            if (!Arrays.equals(stage.observation(), originalResponse)) {
                throw new IllegalArgumentException("Blob candidate differs from original joined observation");
            }
            return reopenCandidate(c, stage, retained);
        }
        JdbcSourcePreparationInvocations.acknowledge(c, reservation, observer,
                Sha256Digests.sha256().digest(originalResponse));
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_stages SET candidate_observation_bytes=?,
                    candidate_selection_sha256=?,candidate_observer_endpoint=? WHERE fingerprint=?
                    AND candidate_observation_bytes IS NULL
                """)) {
            update.setBytes(1, originalResponse);
            update.setBytes(2, receipt.selectionSha256());
            update.setString(3, observer.workerEndpoint());
            update.setString(4, reservation.fingerprint());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Original Blob candidate observation lost its durable owner");
            }
        }
        return receipt;
    }

    /** Only the existing retired original extent stage can project its final selected receipts. */
    static OriginalSelection extentSelection(Connection c, SourcePublicationReservation reservation, ExtentInput input)
            throws SQLException {
        return extentCandidateSelection(c, reservation, read(c, reservation).orElseThrow(), input);
    }

    private static OriginalSelection extentCandidateSelection(Connection c, SourcePublicationReservation reservation,
            Stage stage, ExtentInput input) throws SQLException {
        if (stage.protocol() != 2) throw new IllegalStateException("Original stage is not extent profile");
        var proof = retirement(c, reservation).orElseThrow();
        var inventory = LanceBlobExtentStageSeal.storedInventory(stage.inventory());
        var initial = LanceBlobExtentStageSeal.recoverInitial(reservation, stage.issued().expected(),
                input.origin(), stage.inventory());
        var receipts = verifiedMembers(c, reservation, extentFacts(reservation, inventory),
                inventory.getMembersCount());
        LanceBlobExtentStageSeal.finalInventory(reservation, stage.issued().expected(), initial, input.origin(),
                receipts.subList(0, receipts.size() - 1), stage.inventory());
        if (input.origin() instanceof LanceBlobExtentStageSeal.Genesis) {
            return LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(), inventory,
                    input.request().wireRequest().getCreateReservation(), stage.issued().expected().metadataBytes(),
                    proof, receipts);
        }
        var allocation = input.request().wireRequest().getAllocation();
        var file = allocation.hasRetainedFile() ? Optional.of(allocation.getRetainedFile())
                : Optional.<org.pangrova.protocol.v2.OriginalArrowRetainedFileInput>empty();
        return LanceBlobCandidateCodec.extentSelection(reservation.base().datasetUri(), inventory,
                input.request().wireRequest().getAppendBase(), stage.issued().expected().metadataBytes(), proof,
                receipts, file);
    }

    static Optional<LanceBlobCandidateObserveResult> extentCandidate(Connection c,
            SourcePublicationReservation reservation, ExtentInput input) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        if (stage.observation() == null) return Optional.empty();
        return Optional.of(reopenExtentCandidate(c, stage, extentCandidateSelection(c, reservation, stage, input)));
    }

    private static LanceBlobCandidateObserveResult reopenExtentCandidate(Connection c, Stage stage,
            OriginalSelection retained) throws SQLException {
        var result = LanceBlobCandidateCodec.requireOriginalResult(retained, stage.observation());
        var observer = stage.observer().orElseThrow();
        LanceBlobCandidateCodec.requireStoredObserver(observer, result);
        if (!observer.workerEndpoint().equals(stage.observerEndpoint())
                || !MessageDigest.isEqual(result.getSelectionSha256().toByteArray(), stage.selectionSha256())) {
            throw new IllegalStateException("Original extent observer differs from its durable receipt");
        }
        JdbcSourcePreparationInvocations.requireJoinedResponse(c, observer,
                Sha256Digests.sha256().digest(stage.observation()));
        return result;
    }

    static LanceBlobCandidateObserveResult observeExtentCandidate(Connection c,
            SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, LanceBlobCandidateCodec.OriginalObserverCall call,
            byte[] originalResponse, ExtentInput input) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        var observer = stage.observer().orElseThrow();
        requireInvocation(observer, invocation);
        var retained = extentCandidateSelection(c, reservation, stage, input);
        if (!call.matches(reservation, stage.issued(), retained)) {
            throw new IllegalArgumentException("Original extent observer differs from its durable retired selection");
        }
        var result = LanceBlobCandidateCodec.requireOriginalResult(retained, originalResponse);
        LanceBlobCandidateCodec.requireResult(call.issue(observer), result);
        if (stage.observation() != null) {
            if (!Arrays.equals(stage.observation(), originalResponse)) {
                throw new IllegalArgumentException("Original extent observation changed on replay");
            }
            return reopenExtentCandidate(c, stage, retained);
        }
        JdbcSourcePreparationInvocations.acknowledge(c, reservation, observer,
                Sha256Digests.sha256().digest(originalResponse));
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_stages SET candidate_observation_bytes=?,
                    candidate_selection_sha256=?,candidate_observer_endpoint=? WHERE fingerprint=?
                    AND candidate_observation_bytes IS NULL
                """)) {
            update.setBytes(1, originalResponse);
            update.setBytes(2, result.getSelectionSha256().toByteArray());
            update.setString(3, observer.workerEndpoint());
            update.setString(4, reservation.fingerprint());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Original extent observation lost its durable owner");
            }
        }
        return result;
    }

    record ExtentPublicationEvidence(LanceBlobStageInventory inventory, List<ExactReceipt> receipts,
            LanceBlobCandidateObserveResult observation, byte[] retirement) {
        ExtentPublicationEvidence {
            receipts = List.copyOf(receipts);
            retirement = retirement.clone();
        }
        @Override public byte[] retirement() { return retirement.clone(); }
    }

    static ExtentPublicationEvidence extentPublication(Connection c, SourcePublicationReservation reservation,
            ExtentInput input) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        var selected = extentCandidateSelection(c, reservation, stage, input);
        if (stage.observation() == null) {
            throw new IllegalStateException("Original extent publication requires independent observation");
        }
        var result = reopenExtentCandidate(c, stage, selected);
        var inventory = selected.wireSelection().getInventory();
        var receipts = verifiedMembers(c, reservation, extentFacts(reservation, inventory),
                inventory.getMembersCount());
        return new ExtentPublicationEvidence(inventory, receipts, result, retirement(c, reservation).orElseThrow());
    }

    private static CandidateSelection candidateSelection(Connection c, SourcePublicationReservation reservation,
            Stage stage) throws SQLException {
        byte[] proof = retirement(c, reservation).orElseThrow(() ->
                new IllegalStateException("Blob candidate observation requires original durable retirement"));
        var candidate = inventory(c, reservation).orElseThrow().candidate(verified(c, reservation));
        if (reservation.base().version() == 0) {
            return new CandidateSelection(candidate,
                    LanceBlobCandidateCodec.selection(candidate, stage.issued().expected(), proof, Optional.empty()));
        }
        var intent = JdbcWriteCommitJournal.lockIntent(c, reservation.executionId());
        var binding = intent.writeOutputBinding();
        var parent = JdbcLanceBlobParents.original(c, reservation, binding);
        var media = org.pangrova.protocol.catalog.LanceOriginalInputCohort.retainedMedia(binding)
                .map(org.pangrova.protocol.catalog.LanceOriginalInputCohort.RetainedMedia::wire);
        var file = org.pangrova.protocol.catalog.LanceOriginalInputCohort.retainedFile(
                binding, intent.queryId(), intent.tenantId());
        return new CandidateSelection(candidate,
                LanceBlobCandidateCodec.selection(candidate, stage.issued().expected(), proof, parent, media, file));
    }

    private static ObservedCandidate reopenCandidate(Connection c, Stage stage, CandidateSelection retained)
            throws SQLException {
        var original = LanceBlobCandidateCodec.observeOriginal(retained.candidate(), stage.observerEndpoint(),
                retained.selection(), stage.observation());
        if (stage.observer().isPresent()) {
            var observer = stage.observer().orElseThrow();
            LanceBlobCandidateCodec.requireStoredObserver(observer, original.observation());
            JdbcSourcePreparationInvocations.requireJoinedResponse(c, observer, original.observationSha256());
        } else if (original.observation().hasOriginalObserver()) {
            throw new IllegalStateException("Original independent Blob response has no retained issuance");
        }
        if (!MessageDigest.isEqual(stage.selectionSha256(), original.selectionSha256())) {
            throw new IllegalStateException("Stored Blob observation selection digest differs");
        }
        return original;
    }

    private static void reserveMembers(Connection c, SourcePublicationReservation reservation,
            MemberFacts evidence, int first) throws SQLException {
        var packs = java.util.stream.IntStream.range(first, evidence.memberCount())
                .mapToObj(ordinal -> evidence.target(ordinal))
                .filter(target -> PackRegistration.reservedExtentPath(target.provider().name(), target.objectKey()))
                .map(target -> new PackRegistration(
                        target.provider().name(), target.objectKey(), null)).toList();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(c, packs);
        try (var insert = c.prepareStatement("""
                INSERT INTO managed_lance_blob_stage_members(fingerprint,ordinal,role,relative_path,
                    provider,scope_sha256,object_key,bytes,sha256) VALUES(?,?,?,?,?,?,?,?,?)
                """)) {
            for (int ordinal = first; ordinal < evidence.memberCount(); ordinal++) {
                var member = evidence.member(ordinal);
                var target = evidence.target(ordinal);
                insert.setString(1, reservation.fingerprint());
                insert.setInt(2, ordinal);
                insert.setString(3, member.role());
                insert.setString(4, member.relativePath());
                insert.setString(5, target.provider().name());
                insert.setString(6, target.scopeSha256());
                insert.setString(7, target.objectKey());
                insert.setLong(8, target.sizeBytes());
                insert.setString(9, member.sha256());
                insert.addBatch();
            }
            insert.executeBatch();
        }
    }

    static Optional<LanceBlobStageEvidence> inventory(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        return read(c, reservation).flatMap(stage -> {
            if (stage.protocol() != 1) {
                throw new IllegalStateException("Legacy Blob inventory cannot read extent profile");
            }
            return Optional.ofNullable(stage.inventory())
                    .map(bytes -> LanceBlobStageEvidence.verify(reservation, stage.issued().expected(), bytes));
        });
    }

    private static MemberFacts memberFacts(Connection c, SourcePublicationReservation reservation) throws SQLException {
        var stage = read(c, reservation).orElseThrow();
        if (stage.inventory() == null) throw new IllegalStateException("Original Blob inventory is absent");
        if (stage.protocol() == 1) {
            return facts(LanceBlobStageEvidence.verify(reservation, stage.issued().expected(), stage.inventory()));
        }
        if (stage.protocol() != 2) throw new IllegalStateException("Unknown original Blob closure profile");
        return extentFacts(reservation, LanceBlobExtentStageSeal.storedInventory(stage.inventory()));
    }

    static void start(Connection c, SourcePublicationReservation reservation, int ordinal) throws SQLException {
        var slot = require(c, reservation, memberFacts(c, reservation), ordinal);
        if (slot.state() != CatalogWriteObjectState.RESERVED) {
            throw new IllegalStateException("Blob stage member already started; no physical resubmission");
        }
        advance(c, reservation, slot, CatalogWriteObjectState.STARTED, null);
    }

    static void acknowledge(Connection c, SourcePublicationReservation reservation, int ordinal,
            ExactObjectRevision revision) throws SQLException {
        var slot = require(c, reservation, memberFacts(c, reservation), ordinal);
        slot.receipt(revision, slot.sha256());
        if (slot.state() == CatalogWriteObjectState.STARTED) {
            advance(c, reservation, slot, CatalogWriteObjectState.ACKNOWLEDGED, revision.versionId());
        } else if (!slot.revision().orElseThrow().equals(revision)) {
            throw new IllegalStateException("Blob member ACK differs from original provider version");
        }
    }

    static Optional<ExactObjectRevision> acknowledged(Connection c, SourcePublicationReservation reservation,
            int ordinal) throws SQLException {
        return require(c, reservation, memberFacts(c, reservation), ordinal).revision();
    }

    static ExactReceipt confirm(Connection c, SourcePublicationReservation reservation, int ordinal,
            ExactObjectRevision revision, String observedSha256) throws SQLException {
        var slot = require(c, reservation, memberFacts(c, reservation), ordinal);
        var receipt = slot.receipt(revision, observedSha256);
        if (!slot.revision().orElseThrow().equals(revision)) {
            throw new IllegalStateException("Blob member readback differs from original provider ACK");
        }
        if (slot.state() == CatalogWriteObjectState.ACKNOWLEDGED) {
            advance(c, reservation, slot, CatalogWriteObjectState.VERIFIED, revision.versionId());
        }
        return receipt;
    }

    static LanceBlobStageEvidence.StageReceipts verified(Connection c, SourcePublicationReservation reservation)
            throws SQLException {
        var evidence = inventory(c, reservation).orElseThrow();
        return evidence.verifyReceipts(verifiedMembers(c, reservation, facts(evidence),
                evidence.memberCount()).iterator());
    }

    private static List<ExactReceipt> verifiedMembers(Connection c, SourcePublicationReservation reservation,
            MemberFacts evidence, int count) throws SQLException {
        var receipts = new ArrayList<ExactReceipt>(count);
        try (var query = c.prepareStatement("""
                SELECT * FROM managed_lance_blob_stage_members WHERE fingerprint=? ORDER BY ordinal FOR UPDATE
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var rows = query.executeQuery()) {
                for (int ordinal = 0; ordinal < count; ordinal++) {
                    if (!rows.next()) {
                        throw new IllegalStateException("Blob stage requires every original verified member");
                    }
                    var slot = decodeSlot(rows, reservation, evidence, ordinal);
                    if (slot.state() != CatalogWriteObjectState.VERIFIED) {
                        throw new IllegalStateException("Blob stage requires every original verified member");
                    }
                    receipts.add(slot.receipt(slot.revision().orElseThrow(), slot.sha256()));
                }
                if (count < evidence.memberCount()) {
                    if (count != evidence.memberCount() - 1 || !rows.next()) {
                        throw new IllegalStateException("Missing original terminal Blob extent slot");
                    }
                    decodeSlot(rows, reservation, evidence, count);
                }
                if (rows.next()) throw new IllegalStateException("Unexpected Blob stage member");
            }
        }
        return List.copyOf(receipts);
    }

    private static Slot require(Connection c, SourcePublicationReservation reservation,
            MemberFacts evidence, int ordinal) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT * FROM managed_lance_blob_stage_members WHERE fingerprint=? AND ordinal=? FOR UPDATE
                """)) {
            query.setString(1, reservation.fingerprint());
            query.setInt(2, ordinal);
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Blob stage member is not reserved");
                return decodeSlot(row, reservation, evidence, ordinal);
            }
        }
    }

    private static Slot decodeSlot(ResultSet row, SourcePublicationReservation reservation,
            MemberFacts evidence, int ordinal) throws SQLException {
        var target = evidence.target(ordinal);
        var member = evidence.member(ordinal);
        var digest = member.sha256();
        if (row.getInt("ordinal") != ordinal
                || !member.role().equals(row.getString("role"))
                || !member.relativePath().equals(row.getString("relative_path"))
                || !target.provider().name().equals(row.getString("provider"))
                || !target.scopeSha256().equals(row.getString("scope_sha256"))
                || !target.objectKey().equals(row.getString("object_key"))
                || target.sizeBytes() != row.getLong("bytes")
                || !Sha256Digests.equalSha256(digest, row.getString("sha256"))) {
            throw new IllegalStateException("Blob member reservation differs from original inventory");
        }
        return new Slot(ordinal, target, reservation.base().datasetUri() + "/" + member.relativePath(), digest,
                CatalogWriteObjectState.valueOf(row.getString("state")),
                Optional.ofNullable(row.getString("version_id")).map(target::acknowledged));
    }

    private static void advance(Connection c, SourcePublicationReservation reservation, Slot slot,
            CatalogWriteObjectState state, String version) throws SQLException {
        try (var update = c.prepareStatement("""
                UPDATE managed_lance_blob_stage_members SET state=?,version_id=?
                WHERE fingerprint=? AND ordinal=? AND state=?
                """)) {
            update.setString(1, state.name());
            update.setString(2, version);
            update.setString(3, reservation.fingerprint());
            update.setInt(4, slot.ordinal());
            update.setString(5, slot.state().name());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Blob member reservation lost");
        }
    }
}
