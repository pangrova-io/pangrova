package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.task.CoordinatorTaskTracker;
import org.pangrova.protocol.catalog.TableFreeReadTaskContract;
import org.pangrova.protocol.rest.task.SubmitTaskRequest;
import org.pangrova.protocol.v2.TaskAdmissionSealRequest;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.lifecycle.QueryStateMachine;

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
        var event = MetaReadAdmission.require(state, tracker, request);
        String sql = event.sql();
        if (sql.length() > MAX_SQL_LENGTH) throw denied();
        var match = CONSTANT.matcher(sql);
        if (!match.matches()) throw denied();
        long value = Long.parseLong(match.group(1)) + (match.group(2) == null ? 0 : Long.parseLong(match.group(2)));
        String column = match.group(3) == null ? "EXPR$0" : match.group(3);
        if (value > Integer.MAX_VALUE) throw denied();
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
