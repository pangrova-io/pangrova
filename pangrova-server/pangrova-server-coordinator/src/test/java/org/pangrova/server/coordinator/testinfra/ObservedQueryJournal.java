package org.pangrova.server.coordinator.testinfra;

import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.persistence.query.memory.state.InMemoryQueryStateJournal;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/** Observes completed operations on the local journal without intercepting HTTP control flow. */
public class ObservedQueryJournal implements QueryStateJournal {
    protected final InMemoryQueryStateJournal journal = new InMemoryQueryStateJournal();
    protected final List<QueryStateEvent> queries = new CopyOnWriteArrayList<>();
    protected final List<TaskStateEvent> tasks = new CopyOnWriteArrayList<>();
    public final AtomicInteger historyReads = new AtomicInteger();
    public final AtomicInteger explicitPurges = new AtomicInteger();

    @Override public void appendQueryEvent(QueryStateEvent event) {
        journal.appendQueryEvent(event);
        queries.add(event);
    }

    @Override public void appendQueryEventSync(QueryStateEvent event) {
        journal.appendQueryEventSync(event);
        queries.add(event);
    }

    @Override public void appendOwnedTerminalSync(QueryStateEvent event, ExecutionAnchor anchor) {
        journal.appendOwnedTerminalSync(event, anchor);
        queries.add(event);
    }

    @Override public void appendFencedAdmissionSync(QueryStateEvent event, ExecutionAnchor anchor) {
        journal.appendFencedAdmissionSync(event, anchor);
        queries.add(event);
    }

    @Override public QueryAcceptanceAdmission acceptQuerySync(QueryStateEvent event) {
        var result = journal.acceptQuerySync(event);
        queries.add(event);
        return result;
    }

    @Override public QueryAcceptanceAdmission acceptFencedQuerySync(QueryStateEvent event, ExecutionAnchor anchor) {
        var result = journal.acceptFencedQuerySync(event, anchor);
        queries.add(event);
        return result;
    }

    @Override public Optional<QueryAcceptance> findAcceptance(String principal, String key) {
        return journal.findAcceptance(principal, key);
    }

    @Override public void purgeExpiredAcceptances() { journal.purgeExpiredAcceptances(); }

    @Override public void appendTaskEvent(TaskStateEvent event) {
        journal.appendTaskEvent(event);
        tasks.add(event);
    }

    @Override public void appendTaskEventSync(TaskStateEvent event) {
        journal.appendTaskEventSync(event);
        tasks.add(event);
    }

    @Override public void appendTaskIssuancesSync(List<TaskStateEvent> events) {
        journal.appendTaskIssuancesSync(events);
        tasks.addAll(events);
    }

    @Override public Optional<QueryStateEvent> latestQueryEvent(String query) {
        historyReads.incrementAndGet();
        return journal.latestQueryEvent(query);
    }

    @Override public Optional<String> latestQueryStateForPrincipal(String query, String principal) {
        historyReads.incrementAndGet();
        return journal.latestQueryStateForPrincipal(query, principal);
    }

    @Override public void purgeQuery(String query) {
        explicitPurges.incrementAndGet();
        journal.purgeQuery(query);
    }

    @Override public void close() { journal.close(); }
    @Override public boolean isDrained() { return journal.isDrained(); }
}
