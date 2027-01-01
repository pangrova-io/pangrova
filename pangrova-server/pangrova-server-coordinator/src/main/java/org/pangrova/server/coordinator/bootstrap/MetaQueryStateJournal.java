package org.pangrova.server.coordinator.bootstrap;

import org.pangrova.coordinator.worker.WorkerInfo;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.persistence.query.api.state.QueryStateJournal;
import org.pangrova.query.api.journal.QueryAcceptance;
import org.pangrova.query.api.journal.QueryAcceptanceAdmission;
import org.pangrova.query.api.journal.QueryStateEvent;
import org.pangrova.query.api.journal.TaskStateEvent;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.server.coordinator.bootstrap.lifecycle.CoordinatorCallbackLifetime;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * SQL dispatch and execution ownership on the same authority as authenticated query acceptance.
 * QueryJournal owns keyed facts and their retention. A borrowed read has an execution anchor
 * and its TaskWindow, never a second independent query receipt or a local journal.
 */
final class MetaQueryStateJournal extends MetaReadCheckpoints implements QueryStateJournal {
    private static final long DRAIN_TIMEOUT_MS = 10_000L;
    private final MetaQueryJournalLifecycle.Authority authority;
    private final CoordinatorMetaTaskSelectionEmitter tasks;
    private final Function<String, WorkerInfo> workers;
    private final Function<String, QueryStateMachine> states;
    private final String coordinator;
    private final String incarnation;
    private final CoordinatorCallbackLifetime operations = new CoordinatorCallbackLifetime();
    private volatile boolean drained;

    MetaQueryStateJournal(MetaQueryJournalLifecycle.Authority authority, CoordinatorMetaTaskSelectionEmitter tasks,
            Function<String, WorkerInfo> workers, Function<String, QueryStateMachine> states,
            String coordinator, String incarnation) {
        this.authority = Objects.requireNonNull(authority, "authority");
        this.tasks = Objects.requireNonNull(tasks, "tasks");
        this.workers = Objects.requireNonNull(workers, "workers");
        this.states = Objects.requireNonNull(states, "states");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.incarnation = Objects.requireNonNull(incarnation, "incarnation");
    }

    boolean belongsTo(MetaQueryJournalLifecycle.Authority selected) {
        return selected == authority;
    }

    @Override public void appendTaskIssuancesSync(List<TaskStateEvent> events) {
        var cohort = QueryStateJournal.requireTaskIssuanceCohort(events);
        boolean remote = cohort.stream().allMatch(item -> item.issuance().drainIdentity() != null
                && item.issuance().drainIdentity().remoteShuffle());
        boolean paimon = cohort.size() > 1 && !remote && cohort.size() <= org.pangrova.protocol.catalog.PaimonAppendWinner.MAX_ELECTED
                && cohort.stream().allMatch(i -> i.issuance().drainIdentity() != null
                        && !i.issuance().drainIdentity().remoteShuffle() && i.issuance().physicalWrite() != null
                        && "paimon".equals(i.issuance().physicalWrite().provider()));
        var event = cohort.get(0);
        boolean blob = !remote && !paimon && tasks.blob(event);
        if (cohort.size() != 1 && !remote && !paimon && !blob) {
            throw new IllegalArgumentException("Unsupported SQL task cohort");
        }
        if (!coordinator.equals(event.context().coordinatorId())
                || !incarnation.equals(event.issuance().ownerIncarnation())) {
            throw new IllegalStateException("SQL issuance requires the current Coordinator process");
        }
        operations.enter().run(() -> {
            if (remote) {
                var grant = current(event.queryId()).orElseThrow(MetaQueryStateJournal::unbound);
                if (!appendOriginalCohort(grant, cohort)) throw unbound();
                return;
            }
            if (blob) tasks.reserveBlob(cohort, workers);
            else if (paimon) tasks.reservePaimon(cohort, workers);
            else reserve(cohort);
        });
    }

    @Override
    org.pangrova.metastore.client.ShuffleProofClient select(ExecutionAnchor grant) {
        if (drained) throw unbound();
        return tasks.selectedRuntime().shuffleProof(grant);
    }

    @Override
    Optional<ExecutionAnchor> current(String query) {
        return authority.currentGrant().apply(query);
    }

    @Override
    void reserve(List<TaskStateEvent> cohort) {
        for (var event : cohort) tasks.reserve(event, workers.apply(event.workerId()));
    }

    @Override public void observeTaskTerminal(TaskStateEvent event) {
        operations.enter().run(() -> tasks.requireDispatched(event));
    }

    @Override public void appendTaskEventSync(TaskStateEvent event) { throw unbound(); }

    @Override public void appendFencedAdmissionSync(QueryStateEvent event, ExecutionAnchor anchor) {
        if (!"QUEUED".equals(event.state()) || event.acceptance() != null) throw unbound();
        operations.enter().run(() -> requireAnchor(event, anchor));
    }

    @Override public void appendOwnedTerminalSync(QueryStateEvent event, ExecutionAnchor anchor) {
        QueryStateJournal.requireOwnedTerminal(event, anchor);
        operations.enter().run(() -> {
            requireAnchor(event, anchor);
            var state = states.apply(event.queryId());
            if (state == null || !state.hasJournalOwnership() || state.hasJournalPublisher()
                    || !anchor.equals(state.journalGrant()) || !state.getState().name().equals(event.state())
                    || state.journalEvent(state.getState(), () -> { throw unbound(); }) != event) {
                throw unbound();
            }
        });
    }

    private void requireAnchor(QueryStateEvent event, ExecutionAnchor anchor) {
        if (!event.queryId().equals(anchor.executionId()) || !coordinator.equals(event.context().coordinatorId())
                || !coordinator.equals(anchor.ownerId()) || !incarnation.equals(anchor.ownerIncarnation())) {
            throw unbound();
        }
        var current = authority.currentGrant().apply(event.queryId()).orElseThrow(MetaQueryStateJournal::unbound);
        if (!MetaExecutionGrants.sameOrRenewed(anchor, current)
                || !current.expiresAt().isAfter(Instant.now())) {
            throw unbound();
        }
    }

    @Override public Optional<QueryStateEvent> latestQueryEvent(String queryId) {
        try (var ignored = operations.enter()) {
            return Optional.ofNullable(states.apply(queryId)).flatMap(QueryStateMachine::publishedJournalEvent);
        }
    }

    @Override public Optional<String> latestQueryStateForPrincipal(String queryId, String principal) {
        try (var ignored = operations.enter()) {
            return authority.publisher().history(queryId, principal, null).map(Enum::name);
        }
    }

    @Override public Optional<ReceiptRecovery> recoverReceipt(String queryId, String principal, String ticket) {
        try (var ignored = operations.enter()) {
            return authority.publisher().recoverReceipt(queryId, principal, null, ticket);
        }
    }

    @Override public void purgeQuery(String queryId) {
        operations.enter().run(() -> tasks.retire(queryId));
    }

    @Override public void purgeExpiredAcceptances() {
        // MetaServer owns expiration. There is no local acceptance collection to sweep.
    }

    @Override public void close() {
        operations.close(DRAIN_TIMEOUT_MS);
        drained = true;
    }

    @Override public boolean isDrained() { return drained; }

    // A bare event or principal/key pair has no authenticated request proof.
    @Override public void appendQueryEvent(QueryStateEvent event) { throw unbound(); }
    @Override public void appendQueryEventSync(QueryStateEvent event) { throw unbound(); }
    @Override public void appendTaskEvent(TaskStateEvent event) { throw unbound(); }
    @Override public QueryAcceptanceAdmission acceptQuerySync(QueryStateEvent event) { throw unbound(); }
    @Override public QueryAcceptanceAdmission acceptFencedQuerySync(QueryStateEvent event, ExecutionAnchor anchor) {
        throw unbound();
    }
    @Override public Optional<QueryAcceptance> findAcceptance(String principal, String digest) { throw unbound(); }

    private static IllegalStateException unbound() {
        return new IllegalStateException("SQL state requires its original Meta admission and execution owner");
    }
}
