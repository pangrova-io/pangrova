package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.persistence.jdbc.operation.JdbcObjectVersionCustodyFence;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.PreparedSourcePublication;
import org.pangrova.connector.api.metadata.SourceCatalogDeployment;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.connector.api.metadata.SourcePublicationReservation;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.connector.api.metadata.SourceTableState;
import org.pangrova.protocol.catalog.CatalogObjectMembership;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.CatalogObjectMembership.Required;
import org.pangrova.protocol.catalog.AcceptedSourceClosure;
import org.pangrova.protocol.catalog.NativeRowDeletionObservationCodec.QualifiedObservation;
import org.pangrova.protocol.catalog.SourceExactClosureAck;
import org.pangrova.protocol.catalog.SourceExactClosureAuthority;
import org.pangrova.protocol.catalog.LanceCompactionVerifiedClosure;
import org.pangrova.protocol.catalog.LanceScalarIndexAuthority;
import org.pangrova.protocol.catalog.LanceOfficialIndexAuthority;

import java.security.MessageDigest;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Iterator;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.function.Consumer;

/**
 * Private positive exact closure authority on the existing fenced candidate transaction.
 * No caller is activated until the real Native producer implements the original ACK codec.
 * Existing scoped sidecar receipts and old accepted snapshots are never promoted or backfilled.
 */
final class JdbcSourceExactClosures {
    private static final int FETCH_SIZE = 512;
    private static final String RECEIPT_COLUMNS =
            "provider,scope_sha256,object_key,version_id,size_bytes,content_sha256";

    private JdbcSourceExactClosures() { }

    /** Enrollment occurs before the first producer issuance or registered object. */
    static void enroll(Connection connection, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation) throws SQLException {
        requireTransaction(connection);
        requireReservation(connection, deployment, reservation);
        requireAcceptedBase(connection, reservation);
        try (var insert = connection.prepareStatement("INSERT INTO managed_source_exact_closure_intents "
                + "(fingerprint,scope_sha256,base_membership,protocol) VALUES(?,?,?,?) ON CONFLICT DO NOTHING")) {
            insert.setString(1, reservation.fingerprint());
            insert.setString(2, reservation.exactRevisionScopeSha256());
            insert.setString(3, reservation.baseSnapshot().map(AcceptedSourceSnapshot::membershipId).orElse(null));
            insert.setInt(4, SourceExactClosureAck.PROTOCOL);
            // ON CONFLICT is insufficient for replay: the BEFORE INSERT pre-issuance guard must not be bypassed.
            if (!enrolled(connection, reservation)) insert.executeUpdate();
        }
    }

    /** Original owner enrollment for a controlled first extent conversion, before any stage issuance. */
    static void enrollExtent(Connection connection, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation) throws SQLException {
        requireTransaction(connection);
        String inheritance = requireReservation(connection, deployment, reservation);
        if (inheritance.isEmpty() || !sameMembership(inheritance, baseMembership(reservation))) {
            throw new IllegalArgumentException("Original extent enrollment requires its exact APPEND ancestry");
        }
        if (JdbcLanceBlobExtentParents.originalIsExtent(connection, reservation)) {
            JdbcLanceBlobExtentParents.original(connection, reservation);
        } else {
            JdbcLanceBlobExtentParents.originalLegacyOrigins(connection, reservation);
        }
        insertExtentEnrollment(connection, reservation);
    }

    /** Explicit first CREATE, with no inherited source or accepted parent. */
    static void enrollExtentCreation(Connection connection, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation) throws SQLException {
        requireTransaction(connection);
        String inheritance = requireReservation(connection, deployment, reservation);
        if (!isExtentGenesis(reservation, inheritance)) {
            throw new IllegalArgumentException("Original extent CREATE requires its empty initial source");
        }
        insertExtentEnrollment(connection, reservation);
    }

    private static boolean isExtentGenesis(SourcePublicationReservation reservation, String inheritance) {
        return reservation.base().version() == 0 && reservation.base().rows() == 0
                && reservation.baseSnapshot().isEmpty() && inheritance.isEmpty()
                && reservation.receiptProtocol() == SourcePublicationReservation.WINNER_CHECKSUM_V3;
    }

    private static void insertExtentEnrollment(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        if (enrolledExtent(connection, reservation)) return;
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_exact_closure_intents
                    (fingerprint,scope_sha256,base_membership,protocol) VALUES(?,?,?,2)
                """)) {
            insert.setString(1, reservation.fingerprint());
            insert.setString(2, reservation.exactRevisionScopeSha256());
            insert.setString(3, reservation.baseSnapshot().map(AcceptedSourceSnapshot::membershipId).orElse(null));
            if (insert.executeUpdate() != 1) {
                throw new IllegalStateException("Original extent enrollment lost its owner");
            }
        }
    }

    static int originalClosureEnrollment(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        requireTransaction(connection);
        try (var query = connection.prepareStatement("""
                SELECT protocol,scope_sha256,base_membership FROM managed_source_exact_closure_intents
                WHERE fingerprint=?
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) return 0;
                int protocol = row.getInt("protocol");
                if ((protocol != 1 && protocol != 2)
                        || !reservation.exactRevisionScopeSha256().equals(row.getString("scope_sha256"))
                        || !sameMembership(baseMembership(reservation),
                                java.util.Objects.toString(row.getString("base_membership"), ""))) {
                    throw new IllegalArgumentException("Original closure enrollment differs from its reservation");
                }
                return protocol;
            }
        }
    }

    private static boolean enrolledExtent(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT protocol,scope_sha256,base_membership FROM managed_source_exact_closure_intents
                WHERE fingerprint=?
                """)) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) return false;
                if (row.getInt("protocol") != 2
                        || !reservation.exactRevisionScopeSha256().equals(row.getString("scope_sha256"))
                        || !sameMembership(baseMembership(reservation),
                                java.util.Objects.toString(row.getString("base_membership"), ""))) {
                    throw new IllegalArgumentException("Original extent enrollment differs");
                }
                return true;
            }
        }
    }

    /**
     * Admits the exact complete closure only after the original response has durably joined. Rows
     * are consumed incrementally; a failed validation rolls back the entire admission, including any partial rows.
     */
    static void admit(Connection connection, SourcePublicationReservation reservation,
            PreparedSourcePublication prepared,
            SourcePrepareInvocation invocation, ExactReceipt manifest, long count, String dataSha256,
            Iterator<Required> selected, Iterator<ExactReceipt> receipts) throws SQLException {
        requireTransaction(connection);
        String inheritance = requireReservation(connection, prepared.candidate().deployment(), reservation);
        requireAcceptedBase(connection, reservation);
        if (!enrolled(connection, reservation)) throw new IllegalStateException("Exact closure was not enrolled");
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        if (!sameMembership(inheritance, prepared.inheritedMembership())) {
            throw new IllegalStateException("Exact source closure differs from its physical ancestry");
        }
        byte[] ack = SourceExactClosureAck.digest(reservation, prepared, invocation, manifest, count, dataSha256);
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, invocation, ack);
        admitReceiptClosure(connection, reservation, invocation, manifest, count, dataSha256,
                selected, receipts, inheritance, ack);
    }

    /**
     * Adopt precisely the observed Lance rewrite membership after its independent Worker joined.
     * The original base is eligible only for exact retained members; do not copy its full roster.
     */
    static void adoptLanceMaintenanceClosure(Connection connection, SourcePublicationReservation reservation,
            PreparedSourcePublication prepared, SourcePrepareInvocation observer, byte[] joinedResponse,
            LanceCompactionVerifiedClosure.Result proof) throws SQLException {
        requireTransaction(connection);
        var candidate = prepared.candidate();
        String inheritance = requireReservation(connection, candidate.deployment(), reservation);
        requireAcceptedBase(connection, reservation);
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        var manifest = proof.finalMetadata().manifest();
        var identity = proof.finalMetadata().identity();
        if (!enrolled(connection, reservation) || !sameMembership(inheritance, prepared.inheritedMembership())
                || !inheritance.equals(baseMembership(reservation))
                || !identity.intentSha256().equals(reservation.fingerprint())
                || !identity.transactionId().toString().equals(reservation.executionId())
                || !identity.root().equals(reservation.base().datasetUri())
                || !identity.scopeSha256().equals(reservation.exactRevisionScopeSha256())
                || !candidate.membershipId().equals(reservation.fingerprint())
                || !candidate.manifestRelativePath().equals(reservation.manifestRelativePath())
                || candidate.version() != proof.observation().version() || prepared.rows() != proof.observation().rows()
                || candidate.manifestSize() != manifest.revision().sizeBytes()
                || !Sha256Digests.equalSha256(manifest.sha256(), java.util.HexFormat.of().formatHex(
                        candidate.manifestSha256()))) {
            throw new IllegalStateException("Lance maintenance exact closure differs from its original publication");
        }
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, observer, joinedResponse);
        var selected = proof.members().stream()
                .map(receipt -> new Required(receipt.uri(), receipt.revision().sizeBytes())).iterator();
        admitReceiptClosure(connection, reservation, observer, manifest, proof.members().size(),
                proof.membershipSha256(), selected, proof.members().iterator(), inheritance, joinedResponse);
    }

    /** Only the original observed physical BTree can lose coverage during a stable row rewrite. */
    private static List<String> retiredBtree(Connection connection,
            org.pangrova.protocol.catalog.LanceOrdinaryPublication publication, AcceptedSourceSnapshot base)
            throws SQLException {
        if (!org.pangrova.protocol.catalog.LanceOrdinaryPublication.updatesStableRows(publication.operation())) {
            return List.of();
        }
        if (StorageObjectScope.requireRemoteProvider(base.datasetUri()) == StorageType.OSS) {
            // The ordinary OSS role has no index retirement authority. Only an original DATA-only
            // parent may inherit its retained files. Never ask the S3 index owner to interpret OSS.
            requireOrdinaryOssParent(connection, base);
            return List.of();
        }
        var original = JdbcAcceptedLanceIndex.completeBtree(connection, publication.reservation().base().key(), base);
        if (original.isEmpty()) return List.of();
        var coverage = original.orElseThrow();
        int segments = coverage.segments().size();
        if ((segments != 1 && segments != 3) || !coverage.residualSha256().isEmpty()
                || coverage.indexMembers().isEmpty()) {
            throw new IllegalStateException(
                    "Stable mutation requires one fully covered single- or three-segment BTree");
        }
        var retained = selectAcceptedMembers(connection, base, coverage.requiredMembers());
        coverage.requireOriginalMembers(retained.receipts());
        return coverage.indexMembers().stream().map(member -> relativePath(base.datasetUri(), member)).toList();
    }

    static boolean isObservedOssBtree(Connection connection, AcceptedSourceSnapshot source) throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM managed_source_publications p
                 WHERE p.fingerprint=? AND p.dataset_uri=? AND p.exact_revision_scope_sha256=?
                   AND p.catalog_revision=? AND p.published_version=? AND oss_lance_observed_btree(p)
                """)) {
            query.setString(1, source.membershipId());
            query.setString(2, source.datasetUri());
            query.setString(3, source.exactRevisionScopeSha256());
            query.setLong(4, source.deployment().revision());
            query.setLong(5, source.version());
            try (var row = query.executeQuery()) {
                return row.next();
            }
        }
    }

    static void requireOrdinaryOssParent(Connection connection, AcceptedSourceSnapshot base)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT 1 FROM managed_source_publications p
                WHERE p.fingerprint=? AND p.dataset_uri=? AND p.exact_revision_scope_sha256=?
                    AND p.catalog_revision=? AND p.published_version=? AND oss_lance_row_parent(p)
                """)) {
            query.setString(1, base.membershipId());
            query.setString(2, base.datasetUri());
            query.setString(3, base.exactRevisionScopeSha256());
            query.setLong(4, base.deployment().revision());
            query.setLong(5, base.version());
            try (var row = query.executeQuery()) {
                if (!row.next()) {
                    throw new IllegalStateException("Stable OSS mutation requires an ordinary DATA-only parent");
                }
            }
        }
    }

    private static void copyRetainedData(Connection connection, String fingerprint, String invocation,
            String inheritance, List<String> retiredIndex, long retained) throws SQLException {
        var retired = connection.createArrayOf("text", retiredIndex.toArray(String[]::new));
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_exact_closure_members(fingerprint,relative_path,receipt_fingerprint)
                SELECT ?,m.relative_path,m.receipt_fingerprint FROM managed_source_exact_closure_members m
                JOIN managed_source_prepare_invocations i ON i.invocation_id=? AND i.fingerprint=?
                WHERE m.fingerprint=? AND m.relative_path<>ALL(i.removed_data_paths)
                    AND m.relative_path<>ALL(?::text[])
                """)) {
            insert.setString(1, fingerprint);
            insert.setString(2, invocation);
            insert.setString(3, fingerprint);
            insert.setString(4, inheritance);
            insert.setArray(5, retired);
            if (insert.executeLargeUpdate() != retained) {
                throw new IllegalStateException("Original ordinary inherited count differs");
            }
        } finally {
            retired.free();
        }
    }

    /** The actual ordinary SDK response is retained separately from the final owner provider receipts. */
    static void admitOriginalOrdinary(Connection connection,
            org.pangrova.protocol.catalog.LanceOrdinaryPublicationInvocation original,
            PreparedSourcePublication prepared, ExactReceipt manifest, long count, String dataSha256,
            Iterator<Required> selected, Iterator<ExactReceipt> receipts, byte[] joinedCandidateSha256,
            List<String> removedDataPaths) throws SQLException {
        var reservation = original.publication().reservation();
        requireTransaction(connection);
        String inheritance = requireReservation(connection, prepared.candidate().deployment(), reservation);
        requireAcceptedBase(connection, reservation);
        if (StorageObjectScope.remoteProvider(reservation.base().datasetUri()).isEmpty()
                || !inheritance.equals(original.publication().inheritedMembership())
                || (inheritance.isEmpty() && !removedDataPaths.isEmpty())
                || !enrolled(connection, reservation) || !prepared.inheritedMembership().equals(inheritance)
                || !manifest.uri().equals(reservation.base().datasetUri() + "/" + reservation.manifestRelativePath())
                || manifest.revision().provider()
                        != StorageObjectScope.requireRemoteProvider(reservation.base().datasetUri())
                || manifest.revision().sizeBytes() != prepared.candidate().manifestSize()
                || !manifest.sha256().equals(java.util.HexFormat.of().formatHex(
                        prepared.candidate().manifestSha256()))) {
            throw new IllegalStateException("Original ordinary closure differs from its enrolled final owner");
        }
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.issuance(), joinedCandidateSha256);
        if (inheritance.isEmpty()) {
            if (reservation.baseSnapshot().isPresent()) {
                var parent = JdbcLanceOrdinaryFinalSlots.appendParent(
                        connection, reservation.baseSnapshot().orElseThrow());
                if (!original.publication().baseManifest().equals(Optional.of(parent.manifest()))) {
                    throw new IllegalStateException("Ordinary replacement differs from the accepted manifest");
                }
            }
            admitReceiptClosure(connection, reservation, original.issuance(), manifest, count, dataSha256,
                    selected, receipts, "", joinedCandidateSha256);
        } else {
            var base = reservation.baseSnapshot().orElseThrow();
            var old = JdbcLanceOrdinaryFinalSlots.appendParent(connection, base);
            if (!original.publication().baseManifest().equals(Optional.of(old.manifest()))) {
                throw new IllegalStateException("Ordinary APPEND differs from its original accepted manifest");
            }
            // The new SDK transaction contributes only newly closed elected files. Old members are
            // copied by their original receipt references, never re-observed or physically duplicated.
            var retiredIndex = retiredBtree(connection, original.publication(), base);
            long retained = Math.subtractExact(old.dataObjects(), Math.addExact(removedDataPaths.size(),
                    retiredIndex.size()));
            var priorSealed = alreadySealed(connection, reservation.fingerprint(), original.issuance(),
                    joinedCandidateSha256);
            if (!priorSealed) {
                insertOwnedReceipt(connection, reservation.fingerprint(), reservation.manifestRelativePath(), manifest);
                copyRetainedData(connection, reservation.fingerprint(), original.issuance().invocationId(),
                        inheritance, retiredIndex, retained);
            } else {
                requireReplayedManifest(connection, reservation, manifest);
            }
            var added = new Iterator<ExactReceipt>() {
                @Override public boolean hasNext() { return receipts.hasNext(); }
                @Override public ExactReceipt next() {
                    var receipt = receipts.next();
                    try {
                        if (!priorSealed) {
                            registerMember(connection, reservation, "", receipt);
                        } else if (!reservation.fingerprint().equals(inheritedOwner(connection, reservation,
                                reservation.fingerprint(), relativePath(reservation.base().datasetUri(), receipt),
                                receipt))) {
                            throw new IllegalStateException("Original APPEND replay differs from its retained member");
                        }
                    } catch (SQLException failure) {
                        throw new IllegalStateException("Original APPEND exact receipt admission failed", failure);
                    }
                    return receipt;
                }
            };
            verifyClosure(reservation, selected, added, count, dataSha256);
            var complete = retainedMembership(connection, reservation);
            if (complete.objectCount(scope(reservation)) != Math.addExact(retained, count)) {
                throw new IllegalStateException("Original ordinary complete exact member count differs");
            }
            if (!priorSealed) {
                insertSeal(connection, reservation, original.issuance(), joinedCandidateSha256,
                        complete.objectCount(scope(reservation)), complete.digest(scope(reservation)));
            } else {
                try (var query = connection.prepareStatement("SELECT data_count,data_sha256 "
                        + "FROM managed_source_exact_closure_seals WHERE fingerprint=?")) {
                    query.setString(1, reservation.fingerprint());
                    try (var row = query.executeQuery()) {
                        if (!row.next() || row.getLong(1) != complete.objectCount(scope(reservation))
                                || !row.getString(2).equals(complete.digest(scope(reservation)))) {
                            throw new IllegalStateException("Original APPEND replay differs from its sealed closure");
                        }
                    }
                }
            }
        }
    }

    private static CatalogObjectMembership retainedMembership(Connection connection,
            SourcePublicationReservation reservation) throws SQLException {
        var scope = scope(reservation);
        try (var query = connection.prepareStatement("SELECT r.* FROM managed_source_exact_closure_members m "
                + "JOIN managed_source_exact_closure_receipts r "
                + "ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path "
                + "WHERE m.fingerprint=? ORDER BY m.relative_path COLLATE \"C\"")) {
            query.setString(1, reservation.fingerprint());
            query.setFetchSize(FETCH_SIZE);
            try (var rows = query.executeQuery()) {
                return CatalogObjectMembership.retained(scope, new Iterator<>() {
                    private boolean pending;
                    private boolean ended;
                    @Override public boolean hasNext() {
                        if (!pending && !ended) {
                            try {
                                pending = rows.next();
                                ended = !pending;
                            } catch (SQLException failure) {
                                throw new IllegalStateException("Failed to stream original APPEND membership", failure);
                            }
                        }
                        return pending;
                    }
                    @Override public CatalogObjectMembership.Receipt next() {
                        if (!hasNext()) throw new java.util.NoSuchElementException();
                        pending = false;
                        try {
                            return readReceipt(rows, reservation.base().datasetUri()).toMembershipReceipt(scope);
                        } catch (SQLException failure) {
                            throw new IllegalStateException("Failed to decode original exact receipt", failure);
                        }
                    }
                });
            }
        }
    }

    private static void admitReceiptClosure(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, ExactReceipt manifest, long count, String dataSha256,
            Iterator<Required> selected, Iterator<ExactReceipt> receipts, String inheritance, byte[] ack)
            throws SQLException {
        var save = connection.setSavepoint();
        try {
            if (alreadySealed(connection, reservation.fingerprint(), invocation, ack)) {
                // Replay must still verify the same independently decoded closure and admitted manifest.
                requireReplayedManifest(connection, reservation, manifest);
                verifyClosure(reservation, selected, receipts, count, dataSha256);
            } else {
                String root = reservation.base().datasetUri();
                insertOwnedReceipt(connection, reservation.fingerprint(), relativePath(root, manifest), manifest);
                var stored = new Iterator<ExactReceipt>() {
                    @Override public boolean hasNext() { return receipts.hasNext(); }
                    @Override public ExactReceipt next() {
                        var receipt = receipts.next();
                        try {
                            registerMember(connection, reservation, inheritance, receipt);
                        } catch (SQLException failure) {
                            throw new IllegalStateException("Exact source receipt admission failed", failure);
                        }
                        return receipt;
                    }
                };
                verifyClosure(reservation, selected, stored, count, dataSha256);
                insertSeal(connection, reservation, invocation, ack, count, dataSha256);
            }
            connection.releaseSavepoint(save);
        } catch (SQLException | RuntimeException failure) {
            try {
                connection.rollback(save);
            } catch (SQLException rollback) {
                failure.addSuppressed(rollback);
            }
            throw failure;
        }
    }

    /** Metadata changes retain the entire accepted closure. A type rewrite must replace its only DATA. */
    static void adoptSchemaClosure(Connection connection, SourcePublicationReservation reservation,
            PreparedSourcePublication prepared, SourcePrepareInvocation invocation, byte[] responseDigest,
            org.pangrova.protocol.catalog.LanceSchemaEvolutionCandidateProof proof) throws SQLException {
        requireTransaction(connection);
        String inheritance = requireReservation(connection, prepared.candidate().deployment(), reservation);
        if (!enrolled(connection, reservation) || !inheritance.equals(baseMembership(reservation))) {
            throw new IllegalStateException("Schema mutation requires its original accepted exact closure");
        }
        var base = reservation.baseSnapshot().orElseThrow();
        var original = accepted(connection, base).orElseThrow();
        boolean unchanged = proof.dataMembershipSha256().equals(original.dataMembershipSha256());
        if (!original.equals(proof.acceptedBase()) || proof.dataObjects() != original.dataObjects()
                || proof.rewrittenData().isPresent() == unchanged) {
            throw new IllegalStateException("Schema candidate differs from the durable original data closure");
        }
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, invocation, responseDigest);
        // Target schema differs from the original reserved schema; freeze it before the V191 closure seal.
        try (var update = connection.prepareStatement("UPDATE managed_source_publications SET schema_sha256=? "
                + "WHERE fingerprint=? AND state='PREPARED' AND schema_sha256=?")) {
            update.setBytes(1, prepared.candidate().schemaSha256());
            update.setString(2, reservation.fingerprint());
            update.setBytes(3, reservation.base().schemaSha256());
            if (update.executeUpdate() != 1) {
                throw new IllegalStateException("Schema mutation lost its original reserved schema");
            }
        }
        insertOwnedReceipt(connection, reservation.fingerprint(), reservation.manifestRelativePath(),
                proof.targetManifest());
        if (proof.rewrittenData().isPresent()) {
            var data = proof.rewrittenData().orElseThrow();
            var selected = List.of(new Required(data.uri(), data.revision().sizeBytes()));
            verifyClosure(reservation, selected.iterator(), List.of(data).iterator(), proof.dataObjects(),
                    proof.dataMembershipSha256());
            String path = relativePath(reservation.base().datasetUri(), data);
            insertOwnedReceipt(connection, reservation.fingerprint(), path, data);
            insertMember(connection, reservation.fingerprint(), path, reservation.fingerprint());
        } else {
            inheritSchemaMembers(connection, reservation.fingerprint(), base.membershipId(), original.dataObjects());
        }
        insertSeal(connection, reservation, invocation, responseDigest, proof.dataObjects(),
                proof.dataMembershipSha256());
    }

    private static void inheritSchemaMembers(Connection connection, String fingerprint, String base, long count)
            throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_exact_closure_members(fingerprint,relative_path,receipt_fingerprint)
                SELECT ?,relative_path,receipt_fingerprint FROM managed_source_exact_closure_members
                WHERE fingerprint=?
                """)) {
            insert.setString(1, fingerprint);
            insert.setString(2, base);
            if (insert.executeLargeUpdate() != count) {
                throw new IllegalStateException("Schema mutation original dependency count differs");
            }
        }
    }

    static void adoptRealtimeMerge(Connection c, SourcePublicationReservation reservation,
            PreparedSourcePublication prepared, JdbcRealtimeMergeCalls.Outputs outputs,
            org.pangrova.protocol.catalog.RealtimeMergeAuthority.Issued observer) throws SQLException {
        requireTransaction(c);
        String inheritance = requireReservation(c, prepared.candidate().deployment(), reservation);
        requireAcceptedBase(c, reservation);
        JdbcSourceObjectRegistrar.requireHeader(c, reservation, prepared, true);
        if (!enrolled(c, reservation) || !sameMembership(inheritance, prepared.inheritedMembership())
                || !inheritance.equals(baseMembership(reservation))) {
            throw new IllegalStateException("Original realtime merge differs from its accepted base closure");
        }
        var digest = observer.reply().orElseThrow().digest();
        JdbcSourcePreparationInvocations.requireJoinedResponse(c, observer.invocation(), digest);
        var scope = scope(reservation);
        var data = outputs.data();
        String membership = CatalogObjectMembership.retained(scope,
                List.of(data.toMembershipReceipt(scope)).iterator()).digest(scope);
        var selected = new Required(data.uri(), data.revision().sizeBytes());
        admitReceiptClosure(c, reservation, observer.invocation(), outputs.manifest(), 1, membership,
                List.of(selected).iterator(), List.of(data).iterator(), inheritance, digest);
    }

    /** Empty event table: the independently observed inline MemWAL has no DATA or INDEX file members. */
    static void adoptRealtimeEventClosure(Connection connection,
            org.pangrova.protocol.catalog.SourceMutationEvidence.Issuance original,
            PreparedSourcePublication prepared,
            org.pangrova.protocol.catalog.SourceRealtimeEventInitializationAuthority.ObservationIssued observation)
            throws SQLException {
        var reservation = original.reservation();
        requireTransaction(connection);
        var inheritance = requireReservation(connection, prepared.candidate().deployment(), reservation);
        if (!enrolled(connection, reservation) || !inheritance.equals(baseMembership(reservation))) {
            throw new IllegalStateException("Realtime initialization requires its original accepted closure");
        }
        var base = reservation.baseSnapshot().orElseThrow();
        var source = accepted(connection, base).orElseThrow();
        if (base.version() != 1 || source.dataObjects() != 0 || prepared.rows() != 0) {
            throw new IllegalStateException("Realtime initialization must preserve the original empty data closure");
        }
        observation.request().requireOriginal(original);
        var observed = observation.joined().orElseThrow();
        observed.requireOriginal(observation.request());
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        var preparedDigest = original.joined().orElseThrow().digest();
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, original.invocation(), preparedDigest);
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, observation.invocation(), observed.digest());
        var manifest = observation.request().outputs().manifest();
        insertOwnedReceipt(connection, reservation.fingerprint(), reservation.manifestRelativePath(), manifest);
        insertSeal(connection, reservation, original.invocation(), preparedDigest, 0,
                source.dataMembershipSha256(), observed.digest());
    }

    /** Adopt only independently observed members of the original accepted inline mutation source. */
    static void adoptInlineRowClosure(Connection connection, SourcePublicationReservation reservation,
            PreparedSourcePublication prepared, SourcePrepareInvocation invocation, byte[] responseDigest,
            QualifiedObservation observation) throws SQLException {
        requireTransaction(connection);
        String inheritance = requireReservation(connection, prepared.candidate().deployment(), reservation);
        if (!enrolled(connection, reservation) || !inheritance.equals(baseMembership(reservation))) {
            throw new IllegalStateException("Row mutation requires its original accepted exact closure");
        }
        var proof = observation.proof();
        var base = reservation.baseSnapshot().orElseThrow();
        var original = accepted(connection, base).orElseThrow();
        if (!original.equals(proof.acceptedBase()) || proof.rows() != prepared.rows()) {
            throw new IllegalStateException("Row candidate differs from its exact original data closure");
        }
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, invocation, responseDigest);
        var retained = proof.retainedMembers();
        var selected = retained.stream().map(r -> new Required(r.uri(), r.revision().sizeBytes())).toList();
        verifyClosure(reservation, selected.iterator(), retained.iterator(), retained.size(),
                proof.retainedMembershipSha256());
        insertOwnedReceipt(connection, reservation.fingerprint(), reservation.manifestRelativePath(), proof.manifest());
        for (var member : retained) {
            String path = relativePath(reservation.base().datasetUri(), member);
            String owner = inheritedOwner(connection, reservation, inheritance, path, member);
            if (owner == null) {
                throw new IllegalStateException("Inline row mutation cannot create a data receipt");
            }
            insertMember(connection, reservation.fingerprint(), path, owner);
        }
        insertSeal(connection, reservation, invocation, responseDigest, retained.size(),
                proof.retainedMembershipSha256(), observation.responseDigest());
    }

    /** The Blob retirement ACK and independently joined read are separate immutable receipts.
     * The transaction is retained on its original V269 member; exact read membership contains DATA/MEDIA. */
    static void adoptBlobClosure(Connection connection, SourcePublicationReservation reservation,
            PreparedSourcePublication prepared, SourcePrepareInvocation invocation, byte[] retirementDigest,
            byte[] observationDigest, org.pangrova.protocol.catalog.LanceBlobStageEvidence.StageReceipts receipts,
            Optional<org.pangrova.protocol.catalog.LanceBlobAppendParent> parent) throws SQLException {
        requireTransaction(connection);
        String inheritance = requireReservation(connection, prepared.candidate().deployment(), reservation);
        if (!enrolled(connection, reservation) || !prepared.inheritedMembership().equals(inheritance)
                || !inheritance.equals(parent.map(value -> value.snapshot().membershipId()).orElse(""))
                || (parent.isEmpty() != (reservation.base().version() == 0))) {
            throw new IllegalStateException("Managed Blob closure requires its original enrolled parent");
        }
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, invocation, retirementDigest);
        var members = receipts.dataAndMedia();
        var scope = scope(reservation);
        long added = receipts.membership().objectCount(scope);
        String addedDigest = receipts.membership().digest(scope);
        var required = members.stream().map(member -> new Required(member.uri(), member.revision().sizeBytes()))
                .toList();
        verifyClosure(reservation, required.iterator(), members.iterator(), added, addedDigest);
        var inherited = parent.map(org.pangrova.protocol.catalog.LanceBlobAppendParent::members).orElse(List.of());
        var completeMembers = new ArrayList<ExactReceipt>(inherited.size() + members.size());
        completeMembers.addAll(inherited);
        completeMembers.addAll(members);
        completeMembers.sort(Comparator.comparing(ExactReceipt::uri));
        if (completeMembers.size() > org.pangrova.protocol.catalog.LanceBlobAppendParent.MAX_MEMBERS) {
            throw new IllegalStateException("Blob APPEND exceeds its original complete member bound");
        }
        var complete = CatalogObjectMembership.verifyExact(scope, completeMembers.stream()
                .map(member -> new Required(member.uri(), member.revision().sizeBytes())).iterator(),
                completeMembers.iterator());
        long count = complete.objectCount(scope);
        String digest = complete.digest(scope);
        if (alreadySealed(connection, reservation.fingerprint(), invocation, retirementDigest)) {
            requireReplayedManifest(connection, reservation, receipts.manifest());
            if (!blobSegmentManifest(connection, reservation.fingerprint(), scope.tableRoot())
                    .equals(receipts.segmentManifest())) {
                throw new IllegalStateException("Original Blob segment manifest replay differs");
            }
            try (var query = connection.prepareStatement("SELECT data_count,data_sha256,candidate_observation_sha256 "
                    + "FROM managed_source_exact_closure_seals WHERE fingerprint=?")) {
                query.setString(1, reservation.fingerprint());
                try (var row = query.executeQuery()) {
                    if (!row.next() || row.getLong(1) != count
                            || !Sha256Digests.equalSha256(digest, row.getString(2))
                            || !MessageDigest.isEqual(observationDigest, row.getBytes(3))) {
                        throw new IllegalStateException(
                                "Original Blob closure replay differs from the joined candidate");
                    }
                }
            }
            return;
        }
        insertOwnedReceipt(connection, reservation.fingerprint(), reservation.manifestRelativePath(),
                receipts.manifest());
        if (receipts.segmentManifest().isPresent()) {
            var segment = receipts.segmentManifest().orElseThrow();
            insertOwnedReceipt(connection, reservation.fingerprint(), relativePath(scope.tableRoot(), segment),
                    segment);
        }
        // Each old physical object is retained under its already accepted
        // exact receipt owner, including every managed MEDIA dependency.
        for (var member : inherited) {
            String path = relativePath(scope.tableRoot(), member);
            String owner = inheritedOwner(connection, reservation, inheritance, path, member);
            if (owner == null) throw new IllegalStateException("Blob APPEND lost an inherited receipt");
            insertMember(connection, reservation.fingerprint(), path, owner);
        }
        for (var member : members) {
            if (!inheritance.isEmpty() && inheritedOwner(connection, reservation, inheritance,
                    relativePath(scope.tableRoot(), member), member) != null) {
                throw new IllegalStateException("Blob APPEND cannot replace an accepted member");
            }
            registerMember(connection, reservation, "", member);
        }
        insertSeal(connection, reservation, invocation, retirementDigest, count, digest, observationDigest);
    }

    /** Adopt only current original receipts for the typed extent closure, never mirror historical members. */
    static void adoptExtentBlobClosure(Connection connection, SourcePublicationReservation reservation,
            PreparedSourcePublication prepared, SourcePrepareInvocation invocation,
            JdbcLanceBlobStages.ExtentPublicationEvidence evidence) throws SQLException {
        requireTransaction(connection);
        String inheritance = requireReservation(connection, prepared.candidate().deployment(), reservation);
        if (!enrolledExtent(connection, reservation) || !prepared.inheritedMembership().equals(inheritance)
                || !inheritance.equals(baseMembership(reservation))
                || (inheritance.isEmpty() && !isExtentGenesis(reservation, inheritance))) {
            throw new IllegalStateException("Original extent closure requires its enrolled exact parent");
        }
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        var retirementDigest = Sha256Digests.sha256().digest(evidence.retirement());
        var observationDigest = Sha256Digests.sha256().digest(evidence.observation().toByteArray());
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, invocation, retirementDigest);
        var inventory = evidence.inventory();
        var root = inventory.getProducerExtentRoot();
        org.pangrova.protocol.catalog.LanceBlobExtentProfile.requireRoot(root, prepared.candidate());
        if (isExtentGenesis(reservation, inheritance)
                && (root.getVersion() != 1 || !root.getParentPackSha256().isEmpty())) {
            throw new IllegalArgumentException("Original extent CREATE cannot inherit a pack");
        }
        String packDigest = HexFormat.of().formatHex(root.getPackSha256().toByteArray());
        if (alreadySealed(connection, reservation.fingerprint(), invocation, retirementDigest)) {
            try (var query = connection.prepareStatement("""
                    SELECT data_count,data_bytes,data_sha256,candidate_observation_sha256
                    FROM managed_source_exact_closure_seals WHERE fingerprint=?
                    """)) {
                query.setString(1, reservation.fingerprint());
                try (var row = query.executeQuery()) {
                    if (!row.next() || row.getLong(1) != root.getDataObjects() || row.getLong(2) != root.getDataBytes()
                            || !Sha256Digests.equalSha256(packDigest, row.getString(3))
                            || !MessageDigest.isEqual(observationDigest, row.getBytes(4))) {
                        throw new IllegalStateException("Original extent closure changed on replay");
                    }
                }
            }
            return;
        }
        for (int ordinal = 0; ordinal < inventory.getMembersCount(); ordinal++) {
            var member = inventory.getMembers(ordinal);
            var receipt = evidence.receipts().get(ordinal);
            if (member.getRole() == org.pangrova.protocol.v2.LanceBlobStageInventory.Member.Role.TRANSACTION) continue;
            insertOwnedReceipt(connection, reservation.fingerprint(), member.getRelativePath(), receipt);
        }
        try (var insert = connection.prepareStatement("""
                INSERT INTO managed_source_exact_closure_seals
                    (fingerprint,manifest_relative_path,data_count,data_sha256,invocation_id,response_sha256,
                    candidate_observation_sha256,data_bytes) VALUES(?,?,?,?,?,?,?,?)
                """)) {
            insert.setString(1, reservation.fingerprint());
            insert.setString(2, reservation.manifestRelativePath());
            insert.setLong(3, root.getDataObjects());
            insert.setString(4, packDigest);
            insert.setString(5, invocation.invocationId());
            insert.setBytes(6, retirementDigest);
            insert.setBytes(7, observationDigest);
            insert.setLong(8, root.getDataBytes());
            insert.executeUpdate();
        }
    }

    /** Retain the complete original DATA plus newly independently observed INDEX exact membership. */
    static void adoptIndexClosure(Connection connection, LanceScalarIndexAuthority.Issued issued,
            LanceScalarIndexAuthority.ObservationIssued observation, PreparedSourcePublication prepared)
            throws SQLException {
        var proposal = issued.request().proposal();
        var actual = observation.joined().orElseThrow();
        var verified = observation.request().verified();
        adoptIndexClosure(connection, prepared, new IndexAdoption(issued.request().reservation(),
                proposal.source().reference(), proposal.closure(), proposal.sourceData(), issued.invocation(),
                issued.joined().orElseThrow().digest(), observation.invocation(), actual.digest(),
                verified.manifest(), verified.indexMembers(), actual.members(), actual.membershipSha256()));
    }

    static void adoptIndexClosure(Connection connection, LanceOfficialIndexAuthority.Issued issued,
            LanceOfficialIndexAuthority.ObservationIssued observation, PreparedSourcePublication prepared)
            throws SQLException {
        var proposal = issued.request().proposal();
        var actual = observation.joined().orElseThrow();
        var verified = observation.request().verified();
        adoptIndexClosure(connection, prepared, new IndexAdoption(issued.request().reservation(),
                proposal.source().reference(), proposal.closure(), proposal.sourceMembers(), issued.invocation(),
                issued.joined().orElseThrow().digest(), observation.invocation(), actual.digest(),
                verified.manifest(), verified.indexMembers(), actual.members(), actual.membershipSha256()));
    }

    private record IndexAdoption(SourcePublicationReservation reservation, AcceptedSourceSnapshot base,
            AcceptedSourceClosure closure, List<ExactReceipt> data, SourcePrepareInvocation preparation,
            byte[] preparationDigest, SourcePrepareInvocation observation, byte[] observationDigest,
            ExactReceipt manifest, List<ExactReceipt> index, List<ExactReceipt> members, String membershipDigest) {
        IndexAdoption {
            data = List.copyOf(data);
            index = List.copyOf(index);
            members = List.copyOf(members);
            preparationDigest = preparationDigest.clone();
            observationDigest = observationDigest.clone();
        }

        @Override public byte[] preparationDigest() { return preparationDigest.clone(); }
        @Override public byte[] observationDigest() { return observationDigest.clone(); }
    }

    private static void adoptIndexClosure(Connection connection, PreparedSourcePublication prepared,
            IndexAdoption evidence) throws SQLException {
        requireTransaction(connection);
        var reservation = evidence.reservation();
        String inheritance = requireReservation(connection, prepared.candidate().deployment(), reservation);
        if (!inheritance.equals(evidence.base().membershipId()) || !enrolled(connection, reservation)) {
            throw new IllegalStateException("Index closure requires the enrolled original exact accepted base");
        }
        JdbcSourceObjectRegistrar.requireHeader(connection, reservation, prepared, true);
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, evidence.preparation(),
                evidence.preparationDigest());
        JdbcSourcePreparationInvocations.requireJoinedResponse(connection, evidence.observation(),
                evidence.observationDigest());
        var scope = scope(reservation);
        var members = evidence.members();
        requireIndexObservationProjection(scope.tableRoot(), evidence.data(), evidence.index(), members);
        var required = members.stream().map(member -> new Required(member.uri(), member.revision().sizeBytes()))
                .toList();
        verifyClosure(reservation, required.iterator(), members.iterator(), members.size(),
                evidence.membershipDigest());
        // The original closure is resolved independently. Every DATA version is inherited, never rewritten.
        var selected = evidence.data().stream()
                .map(value -> new Required(value.uri(), value.revision().sizeBytes())).toList();
        var original = selectAcceptedMembers(connection, evidence.base(), selected);
        if (!original.closure().equals(evidence.closure()) || !original.receipts().equals(evidence.data())) {
            throw new IllegalStateException("Index source differs from its original accepted exact DATA closure");
        }
        if (alreadySealed(connection, reservation.fingerprint(), evidence.preparation(),
                evidence.preparationDigest())) {
            throw new IllegalStateException("Original index adoption already sealed outside its atomic accept");
        }
        insertOwnedReceipt(connection, reservation.fingerprint(), reservation.manifestRelativePath(),
                evidence.manifest());
        for (var data : evidence.data()) {
            String path = relativePath(scope.tableRoot(), data);
            String owner = inheritedOwner(connection, reservation, inheritance, path, data);
            if (owner == null) throw new IllegalStateException("Original index DATA cannot create a new receipt");
            insertMember(connection, reservation.fingerprint(), path, owner);
        }
        for (var index : evidence.index()) {
            String path = relativePath(scope.tableRoot(), index);
            if (inheritedOwner(connection, reservation, inheritance, path, index) != null) {
                throw new IllegalStateException("Original newly built index cannot reuse an existing member");
            }
            insertOwnedReceipt(connection, reservation.fingerprint(), path, index);
            insertMember(connection, reservation.fingerprint(), path, reservation.fingerprint());
        }
        insertSeal(connection, reservation, evidence.preparation(), evidence.preparationDigest(), members.size(),
                evidence.membershipDigest(), evidence.observationDigest());
    }

    /**
     * The CAS persists exactly the disjoint union of inherited and newly
     * verified objects. A digest over a different independent readback alone
     * is not evidence for the slots that the CAS is about to address.
     */
    static void requireIndexObservationProjection(String root, List<ExactReceipt> inherited,
            List<ExactReceipt> written, List<ExactReceipt> observed) {
        if (inherited.isEmpty() || written.isEmpty()
                || observed.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS
                || Math.addExact(inherited.size(), written.size()) != observed.size()) {
            throw new IllegalArgumentException("Observed index closure lacks its exact inherited and written slots");
        }
        var expected = new java.util.TreeMap<String, ExactReceipt>();
        for (var inheritedMember : inherited) {
            if (!isDataPath(root, inheritedMember.uri()) || expected.putIfAbsent(
                    inheritedMember.uri(), inheritedMember) != null) {
                throw new IllegalArgumentException("Index closure repeats or changes an original inherited member");
            }
        }
        for (var writtenMember : written) {
            if (!writtenMember.uri().startsWith(root + "/_indices/")
                    || expected.putIfAbsent(writtenMember.uri(), writtenMember) != null) {
                throw new IllegalArgumentException("Index closure reuses a member as a newly written index");
            }
        }
        if (!List.copyOf(expected.values()).equals(observed)) {
            throw new IllegalArgumentException("Observed index closure differs from the exact objects to publish");
        }
    }

    private static void verifyClosure(SourcePublicationReservation reservation, Iterator<Required> selected,
            Iterator<ExactReceipt> receipts, long count, String expectedDigest) {
        var scope = scope(reservation);
        var bounded = new Iterator<Required>() {
            private long observed;
            @Override public boolean hasNext() { return selected.hasNext(); }
            @Override public Required next() {
                var required = selected.next();
                if (++observed > SourceExactClosureAck.MAX_DATA_OBJECTS
                        || !isDataPath(scope.tableRoot(), required.uri())) {
                    throw new IllegalArgumentException("Unqualified exact source data closure");
                }
                return required;
            }
        };
        var actual = CatalogObjectMembership.verifyExact(scope, bounded, receipts);
        if (actual.objectCount(scope) != count || !Sha256Digests.equalSha256(actual.digest(scope), expectedDigest)) {
            throw new IllegalArgumentException("Exact source closure differs from original acknowledged seal");
        }
    }

    private static boolean isDataPath(String root, String uri) {
        return uri.startsWith(root + "/") && !uri.startsWith(root + "/_versions/")
                && !uri.startsWith(root + "/_transactions/") && !uri.startsWith(root + "/_pangrova/prepared/");
    }

    private static String requireReservation(Connection connection, SourceCatalogDeployment deployment,
            SourcePublicationReservation reservation) throws SQLException {
        try (var query = connection.prepareStatement("SELECT * FROM managed_source_publications "
                + "WHERE fingerprint=? FOR UPDATE")) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                var base = reservation.base();
                if (!row.next() || !deployment.catalog().equals(row.getString("catalog_name"))
                        || !deployment.incarnation().equals(row.getString("catalog_incarnation"))
                        || deployment.revision() != row.getLong("catalog_revision")
                        || !reservation.executionId().equals(row.getString("execution_id"))
                        || !sameBase(base, row)
                        || !reservation.manifestRelativePath().equals(row.getString("manifest_relative_path"))
                        || !reservation.exactRevisionScopeSha256().equals(
                                row.getString("exact_revision_scope_sha256"))) {
                    throw new IllegalArgumentException("Exact source closure differs from original reservation");
                }
                // APPEND and stable-row replacements inherit the accepted data receipts.
                // OVERWRITE uses the accepted snapshot only as its read and CAS fence.
                String inheritance = java.util.Objects.toString(row.getString("inherited_membership"), "");
                if (!inheritance.isEmpty() && !sameMembership(inheritance, baseMembership(reservation))) {
                    throw new IllegalArgumentException("Exact source closure differs from original physical ancestry");
                }
                return inheritance;
            }
        }
    }

    private static boolean sameBase(SourceTableState base, ResultSet row)
            throws SQLException {
        return base.key().tenant().equals(row.getString("tenant_id"))
                && base.key().table().schema().equals(row.getString("schema_name"))
                && base.key().table().table().equals(row.getString("table_name"))
                && base.tableId().equals(row.getString("table_id"))
                && base.datasetUri().equals(row.getString("dataset_uri"))
                && base.generation() == row.getLong("generation")
                && base.version() == row.getLong("base_version")
                && base.revision() == row.getLong("base_revision")
                && Arrays.equals(base.schemaSha256(), row.getBytes("schema_sha256"));
    }

    private static void requireAcceptedBase(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        if (reservation.baseSnapshot().isPresent()
                && accepted(connection, reservation.baseSnapshot().orElseThrow()).isEmpty()) {
            throw new IllegalStateException("Exact closure requires original accepted base evidence");
        }
    }

    private static String baseMembership(SourcePublicationReservation reservation) {
        return reservation.baseSnapshot().map(AcceptedSourceSnapshot::membershipId).orElse("");
    }

    private static boolean sameMembership(String left, String right) {
        return left.isEmpty() ? right.isEmpty() : Sha256Digests.equalSha256(left, right);
    }

    /** The existing SDK producer cannot attest a V191 complete exact closure. */
    static void requireLegacyProducer(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        if (enrolled(connection, reservation)) {
            throw new IllegalStateException("Exact closure cohort requires a qualified Native producer");
        }
        if (reservation.baseSnapshot().isPresent()) {
            requireLegacySourceProfile(connection, reservation.baseSnapshot().orElseThrow(), true);
        }
    }

    /** An absent historical closure remains absent; a known newer profile is never absent. */
    static void requireLegacySourceProfile(Connection connection, AcceptedSourceSnapshot reference,
            boolean requireAccepted) throws SQLException {
        requireTransaction(connection);
        try (var query = connection.prepareStatement("""
                SELECT p.*,i.protocol AS closure_protocol
                FROM managed_source_publications p JOIN managed_source_exact_closure_intents i USING(fingerprint)
                WHERE p.fingerprint=? AND p.state IN ('PREPARED','ACCEPTED')
                    AND (NOT ? OR p.state='ACCEPTED') FOR SHARE OF p
                """)) {
            query.setString(1, reference.membershipId());
            query.setBoolean(2, requireAccepted);
            try (var row = query.executeQuery()) {
                if (row.next()) {
                    requireAcceptedIdentity(reference, row);
                    requireLegacyClosureProtocol(row.getInt("closure_protocol"));
                }
            }
        }
    }

    private static void requireLegacyClosureProtocol(int protocol) {
        if (protocol != SourceExactClosureAck.PROTOCOL) {
            throw new IllegalStateException(
                    "Extent-pack source requires its typed accepted closure reader or producer");
        }
    }

    private static boolean enrolled(Connection connection, SourcePublicationReservation reservation)
            throws SQLException {
        try (var query = connection.prepareStatement("SELECT * FROM managed_source_exact_closure_intents "
                + "WHERE fingerprint=?")) {
            query.setString(1, reservation.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) return false;
                requireLegacyClosureProtocol(row.getInt("protocol"));
                if (!reservation.exactRevisionScopeSha256().equals(row.getString("scope_sha256"))
                        || !sameMembership(baseMembership(reservation), java.util.Objects.toString(
                                row.getString("base_membership"), ""))) {
                    throw new IllegalArgumentException("Exact closure enrollment replay differs");
                }
                return true;
            }
        }
    }

    private static boolean alreadySealed(Connection connection, String fingerprint, SourcePrepareInvocation invocation,
            byte[] ack) throws SQLException {
        try (var query = connection.prepareStatement("SELECT invocation_id,response_sha256 "
                + "FROM managed_source_exact_closure_seals WHERE fingerprint=?")) {
            query.setString(1, fingerprint);
            try (var row = query.executeQuery()) {
                if (!row.next()) return false;
                if (!invocation.invocationId().equals(row.getString(1)) || !Arrays.equals(ack, row.getBytes(2))) {
                    throw new IllegalArgumentException("Exact closure replay differs from original seal");
                }
                return true;
            }
        }
    }

    private static void registerMember(Connection connection, SourcePublicationReservation reservation,
            String inheritance, ExactReceipt receipt) throws SQLException {
        receipt.toMembershipReceipt(scope(reservation));
        String path = relativePath(reservation.base().datasetUri(), receipt);
        if (!isDataPath(reservation.base().datasetUri(), receipt.uri())) {
            throw new IllegalArgumentException("Unexpected exact source control object");
        }
        String owner = inheritedOwner(connection, reservation, inheritance, path, receipt);
        if (owner == null) {
            owner = reservation.fingerprint();
            insertOwnedReceipt(connection, owner, path, receipt);
        }
        insertMember(connection, reservation.fingerprint(), path, owner);
    }

    private static void insertMember(Connection connection, String fingerprint, String path, String owner)
            throws SQLException {
        try (var insert = connection.prepareStatement("INSERT INTO managed_source_exact_closure_members "
                + "(fingerprint,relative_path,receipt_fingerprint) VALUES(?,?,?)")) {
            insert.setString(1, fingerprint);
            insert.setString(2, path);
            insert.setString(3, owner);
            insert.executeUpdate();
        }
    }

    private static String inheritedOwner(Connection connection, SourcePublicationReservation reservation,
            String inheritance, String path, ExactReceipt expected) throws SQLException {
        if (inheritance.isEmpty()) return null;
        try (var query = connection.prepareStatement("SELECT r.*,m.receipt_fingerprint "
                + "FROM managed_source_exact_closure_members m JOIN managed_source_exact_closure_receipts r "
                + "ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path "
                + "WHERE m.fingerprint=? AND m.relative_path=?")) {
            query.setString(1, inheritance);
            query.setString(2, path);
            try (var row = query.executeQuery()) {
                if (!row.next()) return null;
                if (!expected.equals(readReceipt(row, reservation.base().datasetUri()))) {
                    throw new IllegalStateException(
                            "Inherited source receipt differs from its original accepted version");
                }
                return row.getString("receipt_fingerprint");
            }
        }
    }

    private static void insertOwnedReceipt(Connection connection, String owner, String path, ExactReceipt receipt)
            throws SQLException {
        var revision = receipt.revision();
        JdbcObjectVersionCustodyFence.requireExtentPackAvailable(connection,
                revision.provider().name(), revision.objectKey(), revision.versionId());
        try (var insert = connection.prepareStatement("INSERT INTO managed_source_exact_closure_receipts "
                + "(fingerprint,relative_path," + RECEIPT_COLUMNS + ") VALUES(?,?,?,?,?,?,?,?)")) {
            int parameter = 1;
            insert.setString(parameter++, owner);
            insert.setString(parameter++, path);
            insert.setString(parameter++, revision.provider().name());
            insert.setString(parameter++, revision.scopeSha256());
            insert.setString(parameter++, revision.objectKey());
            insert.setString(parameter++, revision.versionId());
            insert.setLong(parameter++, revision.sizeBytes());
            insert.setString(parameter, receipt.sha256());
            insert.executeUpdate();
        }
    }

    private static void requireReplayedManifest(Connection connection, SourcePublicationReservation reservation,
            ExactReceipt manifest) throws SQLException {
        try (var query = connection.prepareStatement("SELECT * FROM managed_source_exact_closure_receipts "
                + "WHERE fingerprint=? AND relative_path=?")) {
            query.setString(1, reservation.fingerprint());
            query.setString(2, reservation.manifestRelativePath());
            try (var row = query.executeQuery()) {
                if (!row.next() || !manifest.equals(readReceipt(row, reservation.base().datasetUri()))) {
                    throw new IllegalArgumentException("Exact closure manifest replay differs");
                }
            }
        }
    }

    private static void insertSeal(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] ack, long count, String digest) throws SQLException {
        insertSeal(connection, reservation, invocation, ack, count, digest, null);
    }

    private static void insertSeal(Connection connection, SourcePublicationReservation reservation,
            SourcePrepareInvocation invocation, byte[] ack, long count, String digest, byte[] candidateObservation)
            throws SQLException {
        // Only an independently observed candidate owns the additional digest.
        String columns = "INSERT INTO managed_source_exact_closure_seals "
                + "(fingerprint,manifest_relative_path,data_count,data_sha256,invocation_id,response_sha256";
        String sql = candidateObservation == null ? columns + ") VALUES(?,?,?,?,?,?)"
                : columns + ",candidate_observation_sha256) VALUES(?,?,?,?,?,?,?)";
        try (var insert = connection.prepareStatement(sql)) {
            insert.setString(1, reservation.fingerprint());
            insert.setString(2, reservation.manifestRelativePath());
            insert.setLong(3, count);
            insert.setString(4, digest);
            insert.setString(5, invocation.invocationId());
            insert.setBytes(6, ack);
            if (candidateObservation != null) insert.setBytes(7, candidateObservation);
            insert.executeUpdate();
        }
    }

    /** Load only the original positive seal of an exact accepted snapshot, never infer missing history. */
    static Optional<AcceptedSourceClosure> accepted(Connection connection, AcceptedSourceSnapshot reference)
            throws SQLException {
        requireTransaction(connection);
        try (var query = connection.prepareStatement("SELECT p.*,i.protocol AS closure_protocol,"
                + "s.data_count,s.data_sha256,r.relative_path,"
                + "r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.content_sha256 "
                + "FROM managed_source_publications p JOIN managed_source_exact_closure_seals s USING(fingerprint) "
                + "JOIN managed_source_exact_closure_intents i USING(fingerprint) "
                + "JOIN managed_source_exact_closure_receipts r ON r.fingerprint=s.fingerprint "
                + "AND r.relative_path=s.manifest_relative_path WHERE p.fingerprint=? "
                + "AND p.state='ACCEPTED' FOR SHARE OF p")) {
            query.setString(1, reference.membershipId());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                requireAcceptedIdentity(reference, row);
                requireLegacyClosureProtocol(row.getInt("closure_protocol"));
                JdbcLanceBlobRetention.requireReadable(connection, reference.membershipId());
                var receipt = readReceipt(row, reference.datasetUri());
                receipt.toMembershipReceipt(new CatalogObjectMembership.Scope(reference.exactRevisionScopeSha256(),
                        reference.datasetUri()));
                return Optional.of(new AcceptedSourceClosure(SourceRetentionIdentity.from(reference),
                        receipt, row.getLong("data_count"), row.getString("data_sha256")));
            }
        }
    }

    /**
     * Resolve one bounded format-selected subset at the original seal's transaction. The
     * membership primary key (fingerprint, relative_path) supports this access independently
     * of total table object count. The manifest receipt is returned from the original seal.
     */
    static SourceExactClosureAuthority.SelectedMembers selectAcceptedMembers(Connection connection,
            AcceptedSourceSnapshot reference, List<Required> selected) throws SQLException {
        requireTransaction(connection);
        if (selected.size() > SourceExactClosureAuthority.MAX_SELECTED_MEMBERS) {
            throw new IllegalArgumentException("Accepted source selection exceeds its member bound");
        }
        var ordered = List.copyOf(selected).stream().sorted(Comparator.comparing(Required::uri)).toList();
        var paths = new ArrayList<String>(ordered.size());
        int pathBytes = 0;
        String previous = null;
        String prefix = reference.datasetUri() + "/";
        for (var member : ordered) {
            if (!member.uri().startsWith(prefix)) {
                throw new IllegalArgumentException("Selected object differs from the accepted source root");
            }
            String path = member.uri().substring(prefix.length());
            AcceptedSourceSnapshot.requireRelativePath(path);
            // The canonical relative path domain is ASCII; characters equal UTF-8 bytes.
            pathBytes = Math.addExact(pathBytes, path.length());
            if (pathBytes > SourceExactClosureAuthority.MAX_SELECTED_PATH_BYTES || path.equals(previous)) {
                throw new IllegalArgumentException(
                        "Accepted source selection exceeds its path bound or repeats a member");
            }
            paths.add(path);
            previous = path;
        }
        var closure = accepted(connection, reference).orElseThrow(() ->
                new IllegalStateException("Original accepted exact source closure is absent"));
        var receipts = new ArrayList<ExactReceipt>(paths.size());
        if (!paths.isEmpty()) {
            var array = connection.createArrayOf("text", paths.toArray(String[]::new));
            try (var query = connection.prepareStatement("SELECT r.* FROM managed_source_exact_closure_members m "
                    + "JOIN managed_source_exact_closure_receipts r "
                    + "ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path "
                    + "WHERE m.fingerprint=? AND m.relative_path=ANY(?) ORDER BY m.relative_path COLLATE \"C\"")) {
                query.setString(1, reference.membershipId());
                query.setArray(2, array);
                try (var rows = query.executeQuery()) {
                    while (rows.next()) {
                        receipts.add(readReceipt(rows, reference.datasetUri()));
                    }
                }
            } finally {
                array.free();
            }
        }
        var scope = new CatalogObjectMembership.Scope(reference.exactRevisionScopeSha256(), reference.datasetUri());
        var membership = CatalogObjectMembership.verifyExact(scope, ordered.iterator(), receipts.iterator());
        return new SourceExactClosureAuthority.SelectedMembers(closure, receipts, membership.digest(scope));
    }

    /** Streams retained normalized exact receipts in canonical key order, without loading a complete object list. */
    static void visitAcceptedMembers(Connection connection, AcceptedSourceSnapshot reference,
            Consumer<ExactReceipt> visitor) throws SQLException {
        var seal = accepted(connection, reference).orElseThrow(() ->
                new IllegalStateException("Original accepted exact source closure is absent"));
        long count = 0;
        try (var query = connection.prepareStatement("SELECT r.* FROM managed_source_exact_closure_members m "
                + "JOIN managed_source_exact_closure_receipts r "
                + "ON r.fingerprint=m.receipt_fingerprint AND r.relative_path=m.relative_path "
                + "WHERE m.fingerprint=? ORDER BY m.relative_path COLLATE \"C\"")) {
            query.setString(1, reference.membershipId());
            query.setFetchSize(FETCH_SIZE);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    visitor.accept(readReceipt(rows, reference.datasetUri()));
                    count++;
                }
            }
        }
        if (count != seal.dataObjects()) throw new IllegalStateException("Accepted exact closure row count differs");
    }

    private static void requireAcceptedIdentity(AcceptedSourceSnapshot reference, ResultSet row) throws SQLException {
        if (!reference.deployment().catalog().equals(row.getString("catalog_name"))
                || !reference.deployment().incarnation().equals(row.getString("catalog_incarnation"))
                || reference.acceptedOriginRevision() != row.getLong("catalog_revision")
                || !reference.tenant().equals(row.getString("tenant_id"))
                || !reference.tableId().equals(row.getString("table_id"))
                || !reference.datasetUri().equals(row.getString("dataset_uri"))
                || reference.generation() != row.getLong("generation")
                || reference.version() != row.getLong("published_version")
                || !reference.manifestRelativePath().equals(row.getString("manifest_relative_path"))
                || !reference.namingScheme().equals(row.getString("naming_scheme"))
                || reference.manifestSize() != row.getLong("manifest_size")
                || !Arrays.equals(reference.manifestSha256(), row.getBytes("manifest_sha256"))
                || !Arrays.equals(reference.schemaSha256(), row.getBytes("schema_sha256"))
                || !reference.exactRevisionScopeSha256().equals(row.getString("exact_revision_scope_sha256"))) {
            throw new IllegalArgumentException("Exact closure read differs from original accepted source");
        }
    }

    private static CatalogObjectMembership.Scope scope(SourcePublicationReservation reservation) {
        return new CatalogObjectMembership.Scope(reservation.exactRevisionScopeSha256(),
                reservation.base().datasetUri());
    }

    private static String relativePath(String root, ExactReceipt receipt) {
        if (!receipt.uri().startsWith(root + "/")) throw new IllegalArgumentException("Object outside exact root");
        return receipt.uri().substring(root.length() + 1);
    }

    /** Exact original version-level metadata receipt; not part of the SDK DATA membership. */
    static Optional<ExactReceipt> blobSegmentManifest(Connection connection, String fingerprint, String root)
            throws SQLException {
        try (var query = connection.prepareStatement("""
                SELECT r.relative_path,r.provider,r.scope_sha256,r.object_key,r.version_id,r.size_bytes,r.content_sha256
                FROM managed_lance_blob_stage_members m JOIN managed_source_exact_closure_receipts r
                    USING(fingerprint,relative_path)
                WHERE m.fingerprint=? AND m.role='SEGMENT_MANIFEST' AND m.state='VERIFIED'
                """)) {
            query.setString(1, fingerprint);
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var receipt = readReceipt(row, root);
                if (row.next()) throw new IllegalStateException("Repeated original Blob segment manifest");
                return Optional.of(receipt);
            }
        }
    }

    private static ExactReceipt readReceipt(ResultSet row, String root) throws SQLException {
        return new ExactReceipt(root + "/" + row.getString("relative_path"),
                new ExactObjectRevision(StorageType.valueOf(row.getString("provider")), row.getString("scope_sha256"),
                        row.getString("object_key"), row.getString("version_id"), row.getLong("size_bytes")),
                row.getString("content_sha256"));
    }

    private static void requireTransaction(Connection connection) throws SQLException {
        if (connection.getAutoCommit()) {
            throw new IllegalArgumentException("Exact closure requires its fenced transaction");
        }
    }
}
