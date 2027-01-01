package org.pangrova.server.coordinator.governance;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.client.result.ResultEndpoint;
import org.pangrova.common.concurrency.ThreadSleeper;
import org.pangrova.protocol.substrait.GeneratedInputWitnessReadContract;
import org.pangrova.execution.api.ownership.ExecutionAnchor;
import org.pangrova.query.api.enums.QueryState;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.lifecycle.QueryExecutionPort;
import org.pangrova.query.lifecycle.QueryStateMachine;
import org.pangrova.query.runtime.QueryManager;
import org.pangrova.protocol.v2.GeneratedInputWitnessReadDetail;
import org.pangrova.transport.client.FlightResultFetcher;
import org.pangrova.transport.client.ResultCursor;

import java.sql.Types;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/** Strict decoder for the original admitted Worker result; never consumes a user-provided evidence report. */
@Internal
public final class GeneratedInputWitnessFlightReadback {
    private static final int SHA256_BYTES = 32;
    private static final long POLL_MILLIS = 10L;
    private static final List<Integer> SQL_TYPES = List.of(
            Types.VARCHAR, Types.BIGINT, Types.BIGINT, Types.VARBINARY, Types.BOOLEAN, Types.BOOLEAN);

    private GeneratedInputWitnessFlightReadback() {}

    public record ObservedRow(String sourceObjectId, long ordinal, long physicalPosition, String inputSha256) {}

    /**
     * Run an original server-dispatched private witness child using its parent's capacity.
     * No evidence is returned before its real result has drained and the parent source owner is reauthorized.
     */
    public static List<ObservedRow> execute(QueryManager queries, FlightResultFetcher flight, QuerySession session,
            ExecutionAnchor parent, GeneratedInputWitnessReadDetail detail, long deadlineEpochMs,
            QueryExecutionPort.AdmittedRead dispatch, Runnable requireOriginalCurrent) {
        GeneratedInputWitnessReadContract.requireDetail(detail);
        Objects.requireNonNull(requireOriginalCurrent).run();
        Objects.requireNonNull(dispatch);
        if (!session.queryId().equals(parent.executionId()) || session.queryAuthority().isEmpty()
                || session.queryAuthority().orElseThrow().isClosed()) {
            throw invalid("Generated witness requires its original admitted parent session");
        }
        var parentState = queries.getStateMachine(parent.executionId());
        requireParent(parentState, parent, session);
        Runnable liveParent = () -> requireParent(parentState, parent, session);
        Runnable current = () -> {
            liveParent.run();
            requireOriginalCurrent.run();
        };
        String childId = UUID.randomUUID().toString();
        var childSession = new QuerySession(childId, Map.of(), session.userIdentity(), session.tenantId(),
                Optional.empty(), session.traceContext(),
                new QuerySession.SourceSelection(Map.of(), Map.of(), Map.of()),
                Map.of(), false, OptionalLong.empty(), Optional.empty(), Optional.empty(), Optional.empty());
        var actual = new AtomicReference<QueryStateMachine>();
        var issued = new AtomicReference<ResultEndpoint>();
        try {
            var submission = queries.submitAdmittedQualityRead(childId, "GENERATED INPUT WITNESS",
                    childSession, parent,
                    (state, admitted) -> {
                        current.run();
                        if (!actual.compareAndSet(null, state)) throw invalid("Repeated original witness dispatch");
                        return dispatch.dispatch(state, admitted).thenApply(outcome -> {
                            if (outcome.resultEndpoint() == null
                                    || !issued.compareAndSet(null, outcome.resultEndpoint())) {
                                throw invalid("Generated witness did not issue a single original Flight result");
                            }
                            return outcome;
                        });
                    }).toCompletableFuture().get(remaining(deadlineEpochMs), TimeUnit.MILLISECONDS);
            if (!childId.equals(submission.queryId()) || actual.get() == null) {
                throw invalid("Generated witness did not enter its original child owner");
            }
            current.run();
            var rows = read(flight, issued.get(), submission.resultEndpoint(), detail,
                    deadlineEpochMs, liveParent);
            awaitDrained(queries, childId, actual.get(), deadlineEpochMs, liveParent);
            current.run();
            remaining(deadlineEpochMs);
            return rows;
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw cancel(queries, childId, failure);
        } catch (ExecutionException | TimeoutException | RuntimeException failure) {
            throw cancel(queries, childId, failure);
        }
    }

    private static void requireParent(QueryStateMachine state, ExecutionAnchor original, QuerySession session) {
        var current = state == null ? null : state.journalGrant();
        if (current == null || !state.hasJournalOwnership() || state.isTerminal()
                || !current.executionId().equals(original.executionId())
                || !current.ownerId().equals(original.ownerId())
                || !current.ownerIncarnation().equals(original.ownerIncarnation())
                || current.fencingToken() != original.fencingToken()
                || current.expiresAt().toEpochMilli() <= System.currentTimeMillis()
                || session.queryAuthority().orElseThrow().isClosed()) {
            throw invalid("Original generated witness parent ownership changed");
        }
    }

    private static void awaitDrained(QueryManager queries, String childId, QueryStateMachine owner,
            long deadlineEpochMs, Runnable requireOriginalCurrent) throws InterruptedException {
        while (true) {
            requireOriginalCurrent.run();
            var status = queries.observeOwnerStatus(childId, owner);
            if (status.state() == QueryState.FAILED || status.state() == QueryState.CANCELLED) {
                throw invalid("Original generated witness failed or was cancelled");
            }
            if (status.state() == QueryState.FINISHED && status.drained()) {
                remaining(deadlineEpochMs);
                return;
            }
            ThreadSleeper.sleepQuietly(Math.min(POLL_MILLIS, remaining(deadlineEpochMs)));
            if (Thread.currentThread().isInterrupted()) throw new InterruptedException("Witness wait interrupted");
        }
    }

    private static long remaining(long deadlineEpochMs) {
        long millis = deadlineEpochMs - System.currentTimeMillis();
        if (millis <= 0L) throw invalid("Original generated witness deadline expired");
        return millis;
    }

    private static IllegalStateException cancel(QueryManager queries, String childId, Exception failure) {
        var rejected = new IllegalStateException("Original generated witness failed", failure);
        try {
            queries.cancelQuery(childId);
        } catch (RuntimeException cleanup) {
            rejected.addSuppressed(cleanup);
        }
        return rejected;
    }

    /**
     * Consume the exact Worker acknowledgement only. The caller must hold the original execution and artifact pin
     * before opening and until the real child execution drains. The caller owns its cancellation on failure.
     */
    public static List<ObservedRow> read(FlightResultFetcher flight, ResultEndpoint issued,
            ResultEndpoint observed, GeneratedInputWitnessReadDetail detail, long deadlineEpochMs,
            Runnable requireOriginalCurrent) {
        Objects.requireNonNull(requireOriginalCurrent).run();
        if (issued == null || !issued.equals(observed) || deadlineEpochMs <= System.currentTimeMillis()) {
            throw invalid("Generated witness Flight result is not its original held acknowledgement");
        }
        List<ObservedRow> rows;
        try (var cursor = Objects.requireNonNull(flight).open(issued, deadlineEpochMs)) {
            rows = readCursor(cursor, detail, requireOriginalCurrent);
            requireOriginalCurrent.run();
        }
        remaining(deadlineEpochMs);
        return rows;
    }

    static List<ObservedRow> readCursor(ResultCursor cursor, GeneratedInputWitnessReadDetail detail,
            Runnable requireOriginalCurrent) {
        var prepared = GeneratedInputWitnessReadContract.requireDetail(detail);
        var schema = cursor.columns();
        var names = GeneratedInputWitnessReadContract.outputSchema().getNamesList();
        if (schema.size() != names.size()) throw invalid("Generated witness has an unexpected Flight schema");
        for (int i = 0; i < schema.size(); i++) {
            var column = schema.get(i);
            if (!names.get(i).equals(column.name()) || SQL_TYPES.get(i) != column.sqlType()
                    || column.vector().isPresent() || column.arrayElement().isPresent()) {
                throw invalid("Generated witness has an unexpected Flight column");
            }
        }
        var ordinalBySource = new HashMap<String, HashSet<Long>>();
        var positionsBySource = new HashMap<String, HashSet<Long>>();
        var rows = new ArrayList<ObservedRow>();
        while (cursor.next()) {
            requireOriginalCurrent.run();
            if (rows.size() >= prepared.rows()) throw invalid("Generated witness exceeds original row extent");
            if (!(cursor.value(0) instanceof String source) || !prepared.pairs().containsKey(source)
                    || !(cursor.value(1) instanceof Long ordinal) || ordinal < 0
                    || !(cursor.value(2) instanceof Long position) || position < 0
                    || !(cursor.value(3) instanceof byte[] digest) || digest.length != SHA256_BYTES
                    || !Boolean.TRUE.equals(cursor.value(4)) || !Boolean.TRUE.equals(cursor.value(5))) {
                throw invalid("Generated witness contains invalid or missing original input and output");
            }
            var pair = prepared.pairs().get(source);
            var ordinals = ordinalBySource.computeIfAbsent(source, ignored -> new HashSet<>());
            var positions = positionsBySource.computeIfAbsent(source, ignored -> new HashSet<>());
            if (ordinal >= pair.values().getRowCount() || !ordinals.add(ordinal) || !positions.add(position)) {
                throw invalid("Generated witness contains repeated or out-of-extent original locator");
            }
            rows.add(new ObservedRow(source, ordinal, position, HexFormat.of().formatHex(digest)));
        }
        if (rows.size() != prepared.rows()) throw invalid("Generated witness Flight result is incomplete");
        for (var entry : prepared.pairs().entrySet()) {
            var ordinals = ordinalBySource.get(entry.getKey());
            if (ordinals == null || ordinals.size() != entry.getValue().values().getRowCount()) {
                throw invalid("Generated witness is incomplete for an admitted original object");
            }
        }
        requireOriginalCurrent.run();
        rows.sort(Comparator.comparing(ObservedRow::sourceObjectId).thenComparingLong(ObservedRow::ordinal));
        return List.copyOf(rows);
    }

    private static IllegalArgumentException invalid(String reason) {
        return new IllegalArgumentException(reason);
    }
}
