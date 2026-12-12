package org.pangrova.persistence.query.postgresql.state;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;

/** Internal transaction composition for workflows which also own an exact physical issuance. */
@Internal
public final class JdbcTaskIssuanceTransaction {
    private JdbcTaskIssuanceTransaction() {}

    /** Uses the same fenced task journal SQL; the workflow owns commit and rollback. */
    public static void append(Connection transaction, TaskStateEvent event) throws SQLException {
        Objects.requireNonNull(transaction, "transaction");
        if (transaction.getAutoCommit()) {
            throw new IllegalArgumentException("Physical task issuance requires a workflow transaction");
        }
        JournalTaskIssuanceSql.insert(transaction, QueryStateJournal.requireTaskIssuanceCohort(List.of(event)));
    }
}
