package org.pangrova.common.client.enums;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * The query lifecycle states a Coordinator reports to a client.
 *
 * <p>The engine's own state machine lives in {@code pangrova-query}, which the client libraries must
 * not depend on; this catalog is the client-visible projection of that contract. A constant's name is
 * its wire value, so a waiter cannot compare against a spelling the server never sends, and a state the
 * Coordinator adds becomes a resolved value rather than an unclassified string.</p>
 *
 * <p>State properties are constructor arguments rather than switches over {@code this}: javac compiles
 * an enum switch into a synthetic nested holder whose initialization reads this enum's constants, so a
 * switch reachable from the static catalog below would make class initialization fail whenever the
 * holder is initialized first.</p>
 */
public enum QueryLifecycleState {

    /** Accepted and waiting for scheduling. */
    QUEUED(false, false, false),
    /** Being planned. */
    PLANNING(false, false, false),
    /** Assigning stages and tasks to workers. */
    SCHEDULING(false, false, false),
    /** Executing. */
    RUNNING(false, true, false),
    /** Executing has ended and results are being finalized. */
    FINISHING(false, true, false),
    /** Completed successfully. */
    FINISHED(true, true, false),
    /** Ended with an error. */
    FAILED(true, false, true),
    /** Ended by cancellation. */
    CANCELLED(true, false, true);

    private static final Map<String, QueryLifecycleState> BY_NAME = Arrays.stream(values())
            .collect(Collectors.toUnmodifiableMap(Enum::name, Function.identity()));
    private static final Set<QueryLifecycleState> TERMINAL = Arrays.stream(values())
            .filter(QueryLifecycleState::terminal)
            .collect(Collectors.toUnmodifiableSet());

    private final boolean terminal;
    private final boolean streamReadable;
    private final boolean unsuccessful;

    QueryLifecycleState(boolean terminal, boolean streamReadable, boolean unsuccessful) {
        this.terminal = terminal;
        this.streamReadable = streamReadable;
        this.unsuccessful = unsuccessful;
    }

    /** The states after which no further transition is possible. */
    public static Set<QueryLifecycleState> terminalStates() {
        return TERMINAL;
    }

    /** The value carried by the {@code state} field of a query status or submission. */
    public String wireValue() {
        return name();
    }

    /** Whether the query ended without producing a successful result. */
    public boolean unsuccessful() {
        return unsuccessful;
    }

    /**
     * Whether a streaming result is already openable while the query is in this state.
     *
     * <p>A Coordinator publishes the Flight endpoint as soon as the first task can serve it, so a
     * client that waited for {@code FINISHED} would serialize result consumption after finalization.</p>
     */
    public boolean streamReadable() {
        return streamReadable;
    }

    /** Whether no further transition is possible, so a wait loop must stop observing. */
    public boolean terminal() {
        return terminal;
    }

    /**
     * Resolves a reported state.
     *
     * @param state the wire value, typically {@code status.state()}
     * @return the matching constant, or empty when the peer reported a state this client does not know
     */
    public static Optional<QueryLifecycleState> find(String state) {
        return state == null ? Optional.empty() : Optional.ofNullable(BY_NAME.get(state));
    }

    /**
     * The state a client may act on, refusing an unknown one.
     *
     * @param state the wire value
     * @return the matching constant
     * @throws IllegalArgumentException when the value is absent, blank, or outside the contract
     */
    public static QueryLifecycleState require(String state) {
        QueryLifecycleState resolved = state == null ? null : BY_NAME.get(state);
        if (resolved == null) {
            throw new IllegalArgumentException("Unrecognized query lifecycle state: " + state);
        }
        return resolved;
    }
}
