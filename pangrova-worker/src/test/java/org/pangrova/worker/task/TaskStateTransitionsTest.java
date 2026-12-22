package org.pangrova.worker.task;

import org.pangrova.worker.enums.TaskState;
import org.pangrova.worker.task.state.TaskStateTransitions;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

/** The transition table owns terminal truth, so it must stay complete and closed over every state. */
class TaskStateTransitionsTest {

    @Test
    void everyStateAnswersFromTheTableWithoutAnUndeclaredFallback() {
        for (TaskState state : TaskState.values()) {
            assertThat(TaskStateTransitions.isTerminal(state))
                    .as("terminal answer for %s", state)
                    .isEqualTo(state == TaskState.FINISHED
                            || state == TaskState.FAILED
                            || state == TaskState.CANCELLED);
        }
    }

    @Test
    void everyDeclaredSuccessorIsItselfDeclared() {
        for (TaskState current : TaskState.values()) {
            for (TaskState next : TaskState.values()) {
                if (!TaskStateTransitions.isAllowed(current, next)) continue;
                assertThatCode(() -> TaskStateTransitions.isTerminal(next))
                        .as("successor %s of %s", next, current)
                        .doesNotThrowAnyException();
            }
        }
    }

    @Test
    void aTerminalStateAcceptsNoSuccessor() {
        for (TaskState state : TaskState.values()) {
            if (!TaskStateTransitions.isTerminal(state)) continue;
            for (TaskState next : TaskState.values()) {
                assertThat(TaskStateTransitions.isAllowed(state, next))
                        .as("successor %s of terminal %s", next, state)
                        .isFalse();
            }
        }
    }
}
