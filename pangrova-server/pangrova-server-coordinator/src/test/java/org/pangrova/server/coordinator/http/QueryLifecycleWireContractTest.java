package org.pangrova.server.coordinator.http;

import org.junit.jupiter.api.Test;
import org.pangrova.common.client.enums.QueryLifecycleState;
import org.pangrova.query.api.enums.QueryState;

import java.util.Arrays;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Pins the string seam of the query status contract.
 *
 * <p>{@link QueryResource} publishes {@code state().name()} and every client waiter resolves that text
 * through {@link QueryLifecycleState}, which cannot reference the engine enum because {@code pangrova-common}
 * imports nothing. Without this guard a coordinator-side state addition makes a live query unparseable in
 * the SDK instead of failing the build.</p>
 */
class QueryLifecycleWireContractTest {

    /** Enumerated pairs so a renamed engine constant breaks compilation rather than a runtime read. */
    private static final Map<QueryState, QueryLifecycleState> WIRE_PAIRS = Map.of(
            QueryState.QUEUED, QueryLifecycleState.QUEUED,
            QueryState.PLANNING, QueryLifecycleState.PLANNING,
            QueryState.SCHEDULING, QueryLifecycleState.SCHEDULING,
            QueryState.RUNNING, QueryLifecycleState.RUNNING,
            QueryState.FINISHING, QueryLifecycleState.FINISHING,
            QueryState.FINISHED, QueryLifecycleState.FINISHED,
            QueryState.FAILED, QueryLifecycleState.FAILED,
            QueryState.CANCELLED, QueryLifecycleState.CANCELLED);

    @Test
    void vocabularyNamesAreIdenticalOnBothSidesOfTheWire() {
        Set<String> engine = Arrays.stream(QueryState.values()).map(Enum::name).collect(Collectors.toSet());
        Set<String> client = Arrays.stream(QueryLifecycleState.values())
                .map(QueryLifecycleState::wireValue).collect(Collectors.toSet());
        assertThat(client).as("waiters must resolve every state the coordinator can send")
                .containsExactlyInAnyOrderElementsOf(engine);
    }

    @Test
    void eachPublishedStateResolvesToItsMappedClientConstant() {
        WIRE_PAIRS.forEach((engine, client) ->
                assertThat(QueryLifecycleState.find(engine.name()))
                        .as("wire value of engine state %s", engine)
                        .contains(client));
    }

    /** A waiter ends on {@code terminal()}, streams rows on {@code streamReadable()}, so a wrong flag hangs or drops results. */
    @Test
    void clientFlagsMatchTheEngineLifecycleSemantics() {
        Set<QueryState> engineTerminal = Set.of(QueryState.FINISHED, QueryState.FAILED, QueryState.CANCELLED);
        // FINISHING may already publish rows and FINISHED is where a streamed result is normally opened.
        Set<QueryState> engineReadable = Set.of(QueryState.RUNNING, QueryState.FINISHING, QueryState.FINISHED);
        WIRE_PAIRS.forEach((engine, client) -> {
            assertThat(client.terminal())
                    .as("terminal outcome of engine state %s", engine)
                    .isEqualTo(engineTerminal.contains(engine));
            assertThat(client.streamReadable())
                    .as("row availability of engine state %s", engine)
                    .isEqualTo(engineReadable.contains(engine));
            assertThat(client.unsuccessful())
                    .as("unsuccessful outcome of engine state %s", engine)
                    .isEqualTo(engine == QueryState.FAILED || engine == QueryState.CANCELLED);
        });
        assertThat(QueryLifecycleState.terminalStates())
                .as("terminal catalog must cover exactly the engine terminal states")
                .containsExactlyInAnyOrderElementsOf(
                        engineTerminal.stream().map(WIRE_PAIRS::get).collect(Collectors.toSet()));
    }
}
