package org.pangrova.query.lifecycle;

import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.QueryStateJournalReader;
import org.pangrova.query.api.journal.TaskStateEvent;

/** Sole durable query/task journal owner exposed to the query lifecycle. */
public interface QueryStateJournalPort extends QueryStateJournalReader, AutoCloseable {

    void appendQueryEvent(QueryStateEvent event);

    void appendQueryEventSync(QueryStateEvent event);

    void appendTaskEvent(TaskStateEvent event);

    void appendTaskEventSync(TaskStateEvent event);

    /**
     * Accepts a validated logical outcome during report publication. A physical owner
     * may still be executing. Only its subsequent joined receipt can release the slot.
     */
    default void observeTaskTerminal(TaskStateEvent event) { appendTaskEventSync(event); }

    void purgeQuery(String queryId);

    @Override
    void close();

    boolean isDrained();
}
