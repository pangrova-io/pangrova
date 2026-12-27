package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.common.client.query.SubmitQueryRequest;
import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.metastore.client.SourceIssuerIntentCodec;
import org.pangrova.protocol.catalog.TableFreeReadTaskContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.http.request.QueryRequestFingerprint;

import java.util.Map;
import java.util.regex.Pattern;

/**
 * Selects the original ordinary admission for one prepared table-free output task.
 * The returned event supplies evidence for MetaServer. It never authorizes dispatch locally.
 */
final class MetaTableFreeReadTask {
    private static final int MAX_SQL_LENGTH = 256;
    private static final Pattern CONSTANT = Pattern.compile(
            "SELECT[ ]+(0|[1-9][0-9]{0,9})(?:[ ]*\\+[ ]*(0|[1-9][0-9]{0,9}))?"
                    + "(?:[ ]+AS[ ]+([A-Za-z_][A-Za-z_0-9]{0,63}))?", Pattern.CASE_INSENSITIVE);

    private MetaTableFreeReadTask() {}

    static QueryStateEvent requireOriginal(QueryStateMachine state, CoordinatorTaskTracker tracker,
            SubmitTaskRequest request, TaskAdmissionSealRequest seal) {
        var task = request.taskRequest();
        var attempt = task.getAttempt();
        var security = task.getSecurity();
        if (state == null || !state.hasJournalPublisher() || !state.hasJournalOwnership()
                || !state.isOwnedBy(security.getPrincipal()) || !security.getTenantId().equals(state.getTenantId())
                || request.copySourceRead() != null || !request.equals(tracker.getTaskRequest(attempt.getTaskId()))) {
            throw denied();
        }
        var phase = state.getState();
        if (phase != QueryState.SCHEDULING && phase != QueryState.RUNNING) {
            throw denied();
        }
        var event = state.journalEvent(QueryState.QUEUED, () -> { throw denied(); });
        var owner = attempt.getExecutionOwner();
        var grant = state.journalGrant();
        if (grant == null || !grant.executionId().equals(event.queryId())
                || !event.queryId().equals(attempt.getQueryOrJobId())
                || !owner.getOwnerId().equals(event.context().coordinatorId())
                || !owner.getOwnerId().equals(grant.ownerId())
                || !owner.getOwnerIncarnation().equals(grant.ownerIncarnation())
                || owner.getFencingToken() != grant.fencingToken()
                || !event.acceptance().principal().equals(security.getPrincipal())) {
            throw denied();
        }
        String sql = event.sql();
        if (sql == null || sql.length() > MAX_SQL_LENGTH) {
            throw denied();
        }
        var match = CONSTANT.matcher(sql);
        if (!match.matches()) throw denied();
        long value = Long.parseLong(match.group(1)) + (match.group(2) == null ? 0 : Long.parseLong(match.group(2)));
        String column = match.group(3) == null ? "EXPR$0" : match.group(3);
        var subject = new SourceIssuerIntentCodec.Owner(security.getTenantId(), security.getPrincipal());
        String raw = QueryRequestFingerprint.request(new SubmitQueryRequest(sql, Map.of()));
        String scoped = SourceIssuerIntentCodec.scopedRequestCommitment(subject, new SourceIssuerIntentCodec.Ordinary(),
                raw);
        if (value > Integer.MAX_VALUE || !event.acceptance().requestFingerprint().equals(scoped)) {
            throw denied();
        }
        try {
            if (!TableFreeReadTaskContract.require(task, (int) value, column).equals(seal)) {
                throw denied();
            }
        } catch (IllegalArgumentException invalid) {
            throw new IllegalStateException("Invalid table-free output task", invalid);
        }
        return event;
    }

    private static IllegalStateException denied() {
        return new IllegalStateException("Table-free output requires its exact ordinary admission and issued task");
    }
}
