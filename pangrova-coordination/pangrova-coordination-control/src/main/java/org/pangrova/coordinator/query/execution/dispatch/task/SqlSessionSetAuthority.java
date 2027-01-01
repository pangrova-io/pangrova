package org.pangrova.coordinator.query.execution.dispatch.task;

import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.api.session.SqlSessionState;

/**
 * Extended SQL session authority that receives the already admitted query
 * session context for a durable SET. Production Meta mode binds execution
 * ownership and source/query-journal admission before the assignment commit;
 * otherwise the ordinary {@link org.pangrova.query.api.session.SqlSessionStore}
 * path is used unchanged.
 */
public interface SqlSessionSetAuthority {
    SqlSessionState set(QuerySession session, SqlSessionState.Mutation mutation);
}
