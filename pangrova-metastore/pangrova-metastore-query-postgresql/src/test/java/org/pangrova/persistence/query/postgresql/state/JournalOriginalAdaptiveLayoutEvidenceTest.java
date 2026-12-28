package org.pangrova.persistence.query.postgresql.state;

import org.junit.jupiter.api.Test;
import org.pangrova.common.json.CanonicalJsonMapper;
import org.pangrova.persistence.query.api.enums.RecoveredTaskDrainOutcome;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.Checkpoint;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleAttempt;
import org.pangrova.persistence.query.api.state.LiveReadCheckpointJournal.ShuffleEvidence;
import org.pangrova.protocol.shuffle.codec.OriginalAdaptiveLayoutHeader;
import org.pangrova.query.api.journal.JournalEventContext;
import org.pangrova.query.api.journal.TaskStateEvent;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JournalOriginalAdaptiveLayoutEvidenceTest {
    private static final String QUERY = "original";
    private static final String GRAPH = "a".repeat(64);
    private static final String REQUEST = "b".repeat(64);
    private static final String CONTENT = "c".repeat(64);
    private static final String WIRE = "d".repeat(64);
    private static final ShuffleAttempt PRODUCER = new ShuffleAttempt(0, 3);

    @Test
    void retainsOnlyTheOriginalCoordinateForAStillUntouchedStage() throws Exception {
        var id = UUID.randomUUID();
        var candidate = new OriginalAdaptiveLayoutHeader(id, GRAPH, REQUEST, 1, "e".repeat(64), 2, 1, List.of(
                new OriginalAdaptiveLayoutHeader.OriginalInput("input", 0, 3, "frozen", "f".repeat(64), CONTENT, WIRE)));
        byte[] registration = CanonicalJsonMapper.writeValueAsBytes(Map.of("graphSha256", GRAPH, "publication",
                Map.of("queryId", QUERY, "stageId", 0, "generation", 3, "allocationId", "frozen")));
        byte[] publication = CanonicalJsonMapper.writeValueAsBytes(Map.of("contentSha256", CONTENT, "wireSha256", WIRE));
        var original = new ShuffleEvidence(registration, publication);

        var exact = observed(id, Map.of(PRODUCER, original), List.of(issued(0)), List.of(1));
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matches(exact, QUERY, REQUEST, candidate)).isTrue();
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matches(exact, "other", REQUEST, candidate)).isFalse();
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matches(exact, QUERY, GRAPH, candidate)).isFalse();
        var uncommitted = observed(id, Map.of(PRODUCER, new ShuffleEvidence(registration, null)),
                List.of(issued(0)), List.of(1));
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matches(uncommitted, QUERY, REQUEST, candidate)).isFalse();
        var anotherShape = observed(id, Map.of(PRODUCER, original), List.of(issued(0)), List.of(0));
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matches(anotherShape, QUERY, REQUEST, candidate)).isFalse();
        var alreadyAllocated = observed(id, Map.of(PRODUCER, original, new ShuffleAttempt(1, 1), original),
                List.of(issued(0)), List.of(1));
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matches(alreadyAllocated, QUERY, REQUEST, candidate)).isFalse();
        var alreadyIssued = observed(id, Map.of(PRODUCER, original), List.of(issued(0), issued(1)), List.of(1));
        assertThat(JournalOriginalAdaptiveLayoutEvidence.matches(alreadyIssued, QUERY, REQUEST, candidate)).isFalse();
    }

    private static Checkpoint observed(UUID event, Map<ShuffleAttempt, ShuffleEvidence> evidence,
            List<TaskStateEvent> issued, List<Integer> predecessors) throws Exception {
        var bytes = CanonicalJsonMapper.writeValueAsBytes(Map.of("graphSha256", GRAPH, "resultStage", 2,
                "resultPartitions", 1, "resultProducers", predecessors));
        return new Checkpoint(event, bytes, evidence, issued, RecoveredTaskDrainOutcome.CONFIRMED);
    }

    private static TaskStateEvent issued(int stage) {
        return new TaskStateEvent(JournalEventContext.create(1, "leader"),
                QUERY, "task-" + stage, "worker", "SCHEDULED", stage, 0);
    }
}
