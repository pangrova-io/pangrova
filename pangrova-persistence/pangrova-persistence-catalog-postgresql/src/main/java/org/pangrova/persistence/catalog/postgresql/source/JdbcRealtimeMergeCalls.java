package org.pangrova.persistence.catalog.postgresql.source;

import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.connector.api.metadata.SourcePrepareInvocation;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.protocol.catalog.CatalogObjectMembership.ExactReceipt;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Command;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Generation;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Issued;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Prepared;
import org.pangrova.protocol.catalog.RealtimeMergeAuthority.Reply;
import org.pangrova.protocol.catalog.SourceMutationOutput;
import org.pangrova.protocol.catalog.enums.SourceMutationOutputKind;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Optional;

/** One original invocation per phase. No inferred drain, provider locator or fresh preparation on replay. */
final class JdbcRealtimeMergeCalls {
    private static final JdbcSourceOutputSlots SLOTS = JdbcSourceOutputSlots.REALTIME;

    private JdbcRealtimeMergeCalls() {}

    static void register(Connection c, Generation generation) throws SQLException {
        try (var statement = c.prepareStatement("""
                INSERT INTO managed_realtime_merge_plans(fingerprint,commit_fingerprint,stage_sha256,plan_sha256,
                    transaction_uuid,authorization_scope,target_payload) VALUES(?,?,?,?,?,?,?)
                """)) {
            var plan = generation.preparation();
            statement.setString(1, generation.fingerprint());
            statement.setString(2, generation.selection().commitFingerprint());
            statement.setString(3, plan.stageDigest());
            statement.setBytes(4, plan.planDigest());
            statement.setObject(5, plan.transactionId());
            statement.setBytes(6, generation.authorizationScope().toByteArray());
            statement.setBytes(7, generation.target().payload());
            statement.executeUpdate();
        }
    }

    record Original(byte[] scope, byte[] target) {}

    static Optional<Original> original(Connection c, Command plan) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT plan_sha256,authorization_scope,target_payload FROM managed_realtime_merge_plans
                WHERE fingerprint=? FOR SHARE
                """)) {
            query.setString(1, plan.fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                if (!Arrays.equals(row.getBytes(1), plan.planDigest())) {
                    throw new IllegalStateException("Realtime generation differs from the issued original plan");
                }
                return Optional.of(new Original(row.getBytes(2), row.getBytes(3)));
            }
        }
    }

    static void requireLease(Command plan, ExecutionAnchor anchor) {
        plan.requireLease(anchor.executionId(), anchor.ownerId(), anchor.ownerIncarnation(), anchor.fencingToken(),
                anchor.expiresAt().toEpochMilli());
    }

    static Optional<Issued> lookup(Connection c, Command request) throws SQLException {
        var fingerprint = request.fingerprint();
        try (var query = c.prepareStatement("""
                SELECT a.invocation_id,a.page_index,a.after_path,a.worker_endpoint,a.request_sha256,
                    r.request_bytes,r.response_bytes FROM managed_realtime_merge_calls r
                JOIN managed_source_prepare_invocations a USING(invocation_id,fingerprint)
                WHERE r.fingerprint=? AND r.phase=? AND a.execution_id=? FOR UPDATE OF r,a
                """)) {
            query.setString(1, fingerprint);
            query.setInt(2, request.phase());
            query.setString(3, request.executionId());
            try (var row = query.executeQuery()) {
                if (!row.next()) return Optional.empty();
                var invocation = new SourcePrepareInvocation(request.executionId(), fingerprint,
                        row.getString(1), row.getInt(2), row.getString(3), row.getString(4), row.getBytes(5));
                if (!Arrays.equals(row.getBytes(6), request.bytes())
                        || !Arrays.equals(row.getBytes(5), request.digest())) {
                    throw new IllegalStateException("Realtime merge call differs from its exact issuance");
                }
                var bytes = row.getBytes(7);
                if (bytes == null) return Optional.of(new Issued(invocation, Optional.empty()));
                var reply = request.retainedReply(bytes);
                JdbcSourcePreparationInvocations.requireJoinedResponse(c, invocation, reply.digest());
                return Optional.of(new Issued(invocation, Optional.of(reply)));
            }
        }
    }

    static Prepared prepared(Connection c, Generation generation) throws SQLException {
        return lookup(c, generation.preparation()).orElseThrow().reply().orElseThrow().prepared(generation);
    }

    static Issued issue(Connection c, Generation generation, Command request,
            String endpoint, ExecutionAnchor owner) throws SQLException {
        var prior = lookup(c, request);
        if (prior.isPresent()) {
            var call = prior.orElseThrow();
            if (call.reply().isEmpty() || !call.invocation().workerEndpoint().equals(endpoint)) {
                throw new IllegalStateException("Unconfirmed original realtime merge call cannot be redispatched");
            }
            return call;
        }
        if (!request.preparing()) requirePhase(c, prepared(c, generation), request);
        var invocation = JdbcSourcePreparationInvocations.issue(c, generation.reservation(), owner, 0, "",
                endpoint, request.digest());
        try (var insert = c.prepareStatement("""
                INSERT INTO managed_realtime_merge_calls(fingerprint,phase,invocation_id,worker_id,
                    worker_sha256,request_bytes) VALUES(?,?,?,?,?,?)
                """)) {
            insert.setString(1, generation.fingerprint());
            insert.setInt(2, request.phase());
            insert.setString(3, invocation.invocationId());
            insert.setString(4, request.workerId());
            insert.setBytes(5, request.workerDigest());
            insert.setBytes(6, request.bytes());
            insert.executeUpdate();
        }
        return new Issued(invocation, Optional.empty());
    }

    private static void requirePhase(Connection c, Prepared prepared, Command request)
            throws SQLException {
        if (request.equals(prepared.writeCommand())) {
            var output = prepared.data();
            SLOTS.reserve(c, output);
            SLOTS.start(c, output);
            return;
        }
        if (request.observing()) {
            var expected = outputs(c, prepared, false).observation(prepared, request);
            if (expected.equals(request)) return;
        }
        if (request.equals(prepared.retirement())) {
            outputs(c, prepared, true);
            return;
        }
        throw new IllegalArgumentException("Realtime merge call differs from the original joined stage");
    }

    record Outputs(ExactReceipt manifest, ExactReceipt transaction, ExactReceipt data) {
        Command observation(Prepared prepared, Command request) {
            return request.observation(prepared, manifest, transaction, data);
        }
    }

    static Outputs outputs(Connection c, Prepared prepared, boolean verified) throws SQLException {
        return new Outputs(receipt(c, prepared.frozen(SourceMutationOutputKind.MANIFEST).output(), true),
                receipt(c, prepared.frozen(SourceMutationOutputKind.TRANSACTION).output(), true),
                receipt(c, prepared.data(), verified));
    }

    private static ExactReceipt receipt(Connection c, SourceMutationOutput output, boolean verified)
            throws SQLException {
        ExactObjectRevision revision = SLOTS.acknowledged(c, output);
        var receipt = output.verified(revision, output.sha256());
        if (verified) SLOTS.requireVerified(c, output, receipt);
        return receipt;
    }

    /** Observe the same joined Worker response and physical DATA receipt without issuing another command. */
    static ExactObjectRevision acknowledged(Connection c, Generation generation, Reply expected) throws SQLException {
        var current = lookup(c, expected.command()).orElseThrow();
        if (!current.reply().equals(Optional.of(expected))) {
            throw new IllegalStateException("Missing or conflicting realtime merge PUT response");
        }
        return requireData(c, generation, expected);
    }

    private static ExactObjectRevision requireData(Connection c, Generation generation, Reply reply)
            throws SQLException {
        var original = prepared(c, generation);
        if (!original.writeCommand().equals(reply.command())) {
            throw new IllegalStateException("Realtime merge PUT differs from its sealed preparation");
        }
        var revision = SLOTS.acknowledged(c, original.data());
        if (!revision.equals(reply.acknowledgedRevision())) {
            throw new IllegalStateException("Realtime merge PUT differs from the retained DATA version");
        }
        return revision;
    }

    static void join(Connection c, Generation generation, Reply result) throws SQLException {
        var request = result.command();
        var current = lookup(c, request).orElseThrow();
        if (current.reply().isPresent()) {
            if (!current.reply().orElseThrow().equals(result)) {
                throw new IllegalStateException("Original realtime merge response conflicts with retained evidence");
            }
            if (request.writing()) requireData(c, generation, result);
            return;
        }
        JdbcSourcePreparationInvocations.acknowledge(c, generation.reservation(), current.invocation(),
                result.digest());
        try (var update = c.prepareStatement("""
                UPDATE managed_realtime_merge_calls SET response_bytes=?
                WHERE invocation_id=? AND response_bytes IS NULL
                """)) {
            update.setBytes(1, result.bytes());
            update.setString(2, current.invocation().invocationId());
            if (update.executeUpdate() != 1) throw new IllegalStateException("Lost original realtime merge call");
        }
        if (request.writing()) {
            var revision = result.acknowledgedRevision();
            SLOTS.acknowledge(c, prepared(c, generation).data(), revision);
        } else if (request.observing()) {
            var prepared = prepared(c, generation);
            var original = outputs(c, prepared, false);
            if (!original.observation(prepared, request).equals(request)) {
                throw new IllegalStateException("Realtime observer differs from the actual retained provider versions");
            }
            SLOTS.confirm(c, prepared.data(), original.data().revision(), original.data().sha256());
        }
    }

    static Issued observer(Connection c, Prepared prepared, Outputs outputs) throws SQLException {
        try (var query = c.prepareStatement("""
                SELECT request_bytes FROM managed_realtime_merge_calls WHERE fingerprint=? AND phase=3
                """)) {
            query.setString(1, prepared.generation().fingerprint());
            try (var row = query.executeQuery()) {
                if (!row.next()) throw new IllegalStateException("Missing realtime merge observer");
                var request = Command.retained(row.getBytes(1));
                return lookup(c, outputs.observation(prepared, request)).orElseThrow();
            }
        }
    }
}
