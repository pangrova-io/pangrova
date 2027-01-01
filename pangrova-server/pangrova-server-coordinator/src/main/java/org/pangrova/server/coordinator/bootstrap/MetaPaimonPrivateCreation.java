package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.QueryOwnerEndpoint;
import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.parser.api.ast.statement.CreateTableStatement;
import org.pangrova.parser.syntax.AntlrSqlParser;
import org.pangrova.query.api.journal.QueryAcceptanceRequest;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionState;
import org.pangrova.query.api.submission.QuerySubmissionResult;
import org.pangrova.query.dispatch.StatementExecutionContext;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundQueryRequest;
import org.pangrova.security.api.authentication.ForegroundAuthenticationProof.ForegroundSessionRevision;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletionStage;

/** In-process enrollment, never an HTTP or SQL session option. Meta atomically spends the signed original slot. */
final class MetaPaimonPrivateCreation {
    private enum Kind { TABLE, ENROLLED_INSERT, DATASET }
    private static final int CAPACITY = 64;
    private static final long LIFETIME = Duration.ofSeconds(60).toNanos();
    private final Map<String, Original> pending = new HashMap<>();

    CompletionStage<QuerySubmissionResult> submit(QueryManager manager, QueryOwnerEndpoint endpoint, QuerySession caller,
            SqlSessionState.Selection revision, ForegroundAuthenticationProof freshProof, String sql) {
        return submit(manager,endpoint,caller,revision,freshProof,sql,null,Kind.TABLE);
    }

    /** Only the operator-enrolled original INSERT id may spend this slot. Never exposed as a SQL session property. */
    CompletionStage<QuerySubmissionResult> submitEnrolledInsert(QueryManager manager,QueryOwnerEndpoint endpoint,
            QuerySession caller,SqlSessionState.Selection revision,ForegroundAuthenticationProof freshProof,
            String sql,UUID enrolledWriter) {
        if(enrolledWriter==null || enrolledWriter.version()!=4 || enrolledWriter.variant()!=2)throw new SecurityException("Missing operator writer identity");
        return submit(manager,endpoint,caller,revision,freshProof,sql,enrolledWriter,Kind.ENROLLED_INSERT);
    }

    CompletionStage<QuerySubmissionResult> submitFirstDataset(QueryManager manager,QueryOwnerEndpoint endpoint,
            QuerySession caller,SqlSessionState.Selection revision,ForegroundAuthenticationProof freshProof,String sql,UUID enrolled) {
        if(enrolled==null || enrolled.version()!=4 || enrolled.variant()!=2) throw new SecurityException("Missing original Dataset query");
        return submit(manager,endpoint,caller,revision,freshProof,sql,enrolled,Kind.DATASET);
    }

    private CompletionStage<QuerySubmissionResult> submit(QueryManager manager,QueryOwnerEndpoint endpoint,
            QuerySession caller,SqlSessionState.Selection revision,ForegroundAuthenticationProof freshProof,String sql,
            UUID writer,Kind kind) {
        var parsed=new AntlrSqlParser().parse(sql);
        boolean allowed = switch(kind) {
            case TABLE -> parsed instanceof CreateTableStatement c && PaimonCreateDeclaration.ordinaryCreate(c);
            case ENROLLED_INSERT -> parsed instanceof org.pangrova.parser.api.ast.InsertStatement i && i.tableName().parts().size()==3 && !i.values().isEmpty();
            case DATASET -> parsed instanceof org.pangrova.parser.api.ast.statement.CreateTrainingDatasetStatement;
        };
        if (caller.tenantId() == null || caller.tenantId().isBlank() || !freshProof.identity().equals(caller.userIdentity())
                || caller.sqlSessionAdmission().isPresent() || caller.queryAuthority().isPresent()
                || caller.maintenanceStatementAuthority().isPresent() || caller.internalMaterializationExecution()
                || caller.stageImportWrite().isPresent() || caller.snapshotReadFence().isPresent()
                || !caller.sourceSnapshots().isEmpty() || !caller.sourceSelection().discoveries().isEmpty()
                || !caller.sourceSelection().emptySources().isEmpty() || !caller.sourceIncrementalRanges().isEmpty()
                || caller.publicationRevision().isPresent() || !allowed) {
            throw new SecurityException("Private enrollment requires the original fresh authenticated SQL");
        }
        String query = (writer == null ? UUID.randomUUID() : writer).toString();
        String actor = freshProof.identity().principal();
        String raw = QueryRequestFingerprint.request(new SubmitQueryRequest(sql, caller.sessionProperties()));
        var request = new QueryAcceptanceRequest(actor, QueryRequestFingerprint.keyDigest(UUID.randomUUID().toString()),
                raw, endpoint, true);
        var selected = new ForegroundSessionRevision(revision.sessionId(), revision.revision());
        freshProof.bindRequest(new ForegroundQueryRequest(query, actor, Optional.of(selected), raw));
        var original = new Original(query, caller.tenantId(), actor, sql, raw, revision, freshProof, endpoint,
                System.nanoTime() + LIFETIME,kind);
        reserve(original);
        try {
            var receipt = manager.submitSessionQueryAsync(query, sql, caller.withQueryId(query), request, revision,
                    Optional.of(freshProof));
            return receipt.whenComplete((result, failure) -> {
                if (failure != null || !query.equals(result.queryId())) {
                    remove(original);
                    if (failure == null) throw new SecurityException("Private statement was not its original owner");
                } else {
                    var state = manager.getStateMachine(query);
                    if (state == null) {
                        remove(original);
                        throw new IllegalStateException("Private enrollment has no local original owner");
                    }
                    state.terminalStateReady().whenComplete((ignored, error) -> remove(original));
                }
            });
        } catch (RuntimeException | Error failure) {
            remove(original);
            throw failure;
        }
    }

    private synchronized void reserve(Original original) {
        var now = System.nanoTime();
        pending.values().removeIf(value -> value.deadline - now <= 0);
        if (pending.size() >= CAPACITY || pending.putIfAbsent(original.query, original) != null) {
            throw new IllegalStateException("Private enrollment capacity exceeded");
        }
    }

    private synchronized void remove(Original original) {
        pending.remove(original.query, original);
    }

    synchronized Original claim(StatementExecutionContext context) {
        var original = pending.remove(context.queryId());
        if (original == null || original.kind != Kind.TABLE) throw new SecurityException("No private original CREATE");
        original.require(context);
        return original;
    }

    synchronized Optional<Original> writer(org.pangrova.query.api.session.SqlSessionAdmission admission) {
        var original=pending.get(admission.queryId());
        if(original==null || original.kind!=Kind.ENROLLED_INSERT) return Optional.empty();
        original.requireWriter(admission);
        return Optional.of(original);
    }

    synchronized boolean dataset(org.pangrova.query.api.session.SqlSessionAdmission admission) {
        var original=pending.get(admission.queryId());
        if(original==null || original.kind!=Kind.DATASET) return false;
        original.requireWriter(admission);
        return true;
    }

    /** Not constructible by ordinary callers; revalidated against the frozen accepted event before dispatch. */
    static final class Original {
        private final String query, tenant, actor, sql, raw;
        private final SqlSessionState.Selection revision;
        private final ForegroundAuthenticationProof proof;
        private final QueryOwnerEndpoint endpoint;
        private final long deadline;
        private final Kind kind;

        private Original(String query, String tenant, String actor, String sql, String raw,
                SqlSessionState.Selection revision, ForegroundAuthenticationProof proof, QueryOwnerEndpoint endpoint,
                long deadline,Kind kind) {
            this.kind=kind;
            this.query = query;
            this.tenant = tenant;
            this.actor = actor;
            this.sql = sql;
            this.raw = raw;
            this.revision = revision;
            this.proof = proof;
            this.endpoint = endpoint;
            this.deadline = deadline;
        }

        void requireWriter(org.pangrova.query.api.session.SqlSessionAdmission admission,
                org.pangrova.connector.api.metadata.table.QualifiedTableName name) {
            requireWriter(admission);
            if (kind!=Kind.ENROLLED_INSERT || !(new AntlrSqlParser().parse(sql) instanceof org.pangrova.parser.api.ast.InsertStatement insert)
                    || !insert.tableName().parts().equals(java.util.List.of(name.catalog(), name.schema(), name.table()))) {
                throw new SecurityException("Private writer names a different original table");
            }
        }

        void requireWriter(org.pangrova.query.api.session.SqlSessionAdmission admission) {
            var bound=CoordinatorMetaSqlSessionAdmission.initialQueryEvent(admission);
            var anchor=bound.owner().anchor();
            if(kind==Kind.TABLE || deadline-System.nanoTime()<=0 || !query.equals(admission.queryId()) || !query.equals(anchor.executionId())
                    || !tenant.equals(bound.subject().tenant()) || !actor.equals(bound.subject().principal())
                    || !raw.equals(admission.rawRequestFingerprint()) || !proof.identity().equals(admission.foregroundProof().orElseThrow().identity())
                    || proof!=admission.foregroundProof().orElseThrow() || !revision.equals(admission.state().selection())
                    || !endpoint.coordinatorId().equals(anchor.ownerId()) || !endpoint.incarnation().equals(anchor.ownerIncarnation())) {
                throw new SecurityException("Private Paimon writer lost its original accepted SQL/session owner");
            }
        }

        void require(StatementExecutionContext context) {
            var binding = CoordinatorMetaSqlSessionAdmission.requireDdl(context);
            var admitted = context.session().sqlSessionAdmission().orElseThrow();
            var anchor = binding.owner().anchor();
            if (deadline - System.nanoTime() <= 0 || !query.equals(context.queryId())
                    || !tenant.equals(binding.subject().tenant()) || !actor.equals(binding.subject().principal())
                    || !sql.equals(context.stateMachine().getSql()) || !raw.equals(admitted.rawRequestFingerprint())
                    || admitted.foregroundProof().orElseThrow() != proof || !revision.equals(admitted.state().selection())
                    || !endpoint.coordinatorId().equals(anchor.ownerId())
                    || !endpoint.incarnation().equals(anchor.ownerIncarnation())) {
                throw new SecurityException("Private enrollment is not the original authenticated statement");
            }
        }
    }
}
