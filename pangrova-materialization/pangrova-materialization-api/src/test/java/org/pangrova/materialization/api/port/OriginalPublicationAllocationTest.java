package org.pangrova.materialization.api.port;

import org.junit.jupiter.api.Test;
import org.pangrova.connector.api.materialization.CommitEvidence;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.CommandId;
import org.pangrova.materialization.api.domain.ExecutionFence;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.IncarnationId;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.MaterializationId;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.Principal;
import org.pangrova.materialization.api.domain.QualifiedName;
import org.pangrova.materialization.api.domain.RefreshAttempt;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.materialization.api.domain.TenantId;
import org.pangrova.materialization.api.enums.AttemptState;
import org.pangrova.materialization.api.enums.RefreshKind;
import org.pangrova.materialization.api.enums.TriggerKind;

import java.time.Instant;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

class OriginalPublicationAllocationTest {
    private static final Instant NOW = Instant.parse("2025-01-01T00:00:00Z");
    private static final MaterializationId OBJECT = new MaterializationId(new TenantId("alpha"),
            QualifiedName.parse("lake.analytics.summary"));
    private static final IncarnationId INCARNATION = new IncarnationId(id(1));
    private static final AttemptId ATTEMPT = new AttemptId(id(2));
    private static final GenerationId BASE = new GenerationId(id(3));
    private static final PhysicalTableRef TABLE = new PhysicalTableRef("lake", InternalNamespace.SCHEMA_NAME,
            InternalNamespace.candidateTableName("a".repeat(32)));
    private static final SourceVector VECTOR = new SourceVector(Map.of(), 5);
    private static final CommitEvidence EVIDENCE = new CommitEvidence("iceberg", "fingerprint", "a".repeat(64),
            "native-commit-v1", NOW);
    private static final ExecutionFence FENCE = new ExecutionFence("query", 23, NOW.plusSeconds(60));
    private static final Principal DEFINER = new Principal("owner");
    private static final RefreshKind KIND = RefreshKind.INCREMENTAL_APPEND_ONLY;
    private static final RefreshAttempt ORIGINAL = new RefreshAttempt(ATTEMPT, new CommandId("command"), OBJECT,
            INCARNATION, 1, 2, Optional.of(BASE), KIND, VECTOR, TriggerKind.MANUAL, DEFINER, DEFINER, FENCE, TABLE,
            AttemptState.COMMITTED, Optional.of(EVIDENCE), Optional.empty(), NOW, NOW);

    private static UUID id(long n) { return new UUID(1, n); }

    private static Generation committed(AttemptId attempt, IncarnationId incarnation, GenerationId base,
            RefreshKind kind, SourceVector vector) {
        return Generation.candidate(new GenerationId(id(4)), OBJECT, incarnation, 1, attempt, Optional.of(base),
                TABLE, kind, vector, NOW).commit(EVIDENCE, NOW);
    }

    private static void reject(Generation generation) {
        assertThrows(IllegalArgumentException.class, () -> new PublicationVerification(generation, ORIGINAL, EVIDENCE));
        assertThrows(IllegalArgumentException.class, () -> new PublishCommand(OBJECT, generation, ORIGINAL, EVIDENCE, FENCE));
    }

    @Test void acceptsOriginalAllocationAndIndependentRecoveryFence() {
        var generation = committed(ATTEMPT, INCARNATION, BASE, KIND, VECTOR);
        assertDoesNotThrow(() -> new PublicationVerification(generation, ORIGINAL, EVIDENCE));
        var recovery = new ExecutionFence("recovery", 24, NOW.plusSeconds(40));
        assertDoesNotThrow(() -> new PublishCommand(OBJECT, generation, ORIGINAL, EVIDENCE, recovery));
    }

    @Test void rejectsAnotherAttemptOnTheSameCandidate() {
        reject(committed(new AttemptId(id(21)), INCARNATION, BASE, KIND, VECTOR));
    }

    @Test void rejectsAnotherIncarnationOfTheSameObject() {
        reject(committed(ATTEMPT, new IncarnationId(id(22)), BASE, KIND, VECTOR));
    }

    @Test void rejectsAnotherIncrementalBase() {
        reject(committed(ATTEMPT, INCARNATION, new GenerationId(id(23)), KIND, VECTOR));
    }

    @Test void rejectsAnotherRefreshKind() {
        reject(committed(ATTEMPT, INCARNATION, BASE, RefreshKind.INCREMENTAL_CDC, VECTOR));
    }

    @Test void rejectsAnotherInputVector() {
        reject(committed(ATTEMPT, INCARNATION, BASE, KIND, new SourceVector(Map.of(), 6)));
    }
}
