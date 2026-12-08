package org.pangrova.persistence.materialization.postgresql;

import java.time.Instant;
import java.util.Comparator;
import java.util.List;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcMaterializationGenerationGcTest extends ContainerTestBase {
    @Test
    void scanCursorSurvivesRepositoryReopenAndWrapsPastProtectedRows() throws Exception {
        verifyScan(MigratedPostgres.create());
    }

    static void verifyScan(DataSource source) throws Exception {
        JdbcMaterializationRepositoryTest.verifySuccessiveScheduledPublications(source);
        Instant future = Instant.now().plusSeconds(60);
        var repository = new JdbcMaterializationRepository(source);
        var retired = repository.findCollectableGenerations(future, future, 10).stream()
                .sorted(Comparator.comparing(generation -> generation.id().value().toString())).toList();
        assertThat(retired).hasSize(2);
        var protectedId = retired.get(0).id();
        var eligibleId = retired.get(1).id();
        var hold = ReaderId.refreshAttempt(AttemptId.random());
        repository.pinReader(new ReaderPin(protectedId, hold, "refresh",
                future.minusSeconds(2), future.minusSeconds(3)));
        assertThatThrownBy(() -> repository.scanGenerationGcPage(future, future, 0))
                .isInstanceOf(IllegalArgumentException.class);
        var first = repository.scanGenerationGcPage(future, future, 1);
        assertThat(first.visited()).isOne();
        assertThat(first.lastVisited()).contains(protectedId);
        assertThat(first.upper()).contains(eligibleId);
        assertThat(first.candidates()).isEmpty();
        assertThat(first.exhausted()).isFalse();

        var peer = new JdbcMaterializationRepository(source);
        assertThat(peer.scanGenerationGcPage(future, future, 1)).isEqualTo(first);
        assertThat(repository.completeGenerationGcPage(first)).isTrue();
        assertThat(peer.completeGenerationGcPage(first)).isFalse();
        var next = peer.scanGenerationGcPage(future, future, 1);
        assertThat(next.visited()).isOne();
        assertThat(next.upper()).contains(eligibleId);
        assertThat(next.candidates()).extracting(Generation::id).containsExactly(eligibleId);
        assertThat(next.exhausted()).isTrue();
        assertThat(peer.completeGenerationGcPage(next)).isTrue();

        var reopened = new JdbcMaterializationRepository(source);
        reopened.releaseReaderPins(hold);
        var wrapped = reopened.scanGenerationGcPage(future, future, 10);
        assertThat(wrapped.visited()).isEqualTo(2);
        assertThat(wrapped.candidates()).extracting(Generation::id)
                .containsExactlyElementsOf(List.<GenerationId>of(protectedId, eligibleId));
        assertThat(wrapped.exhausted()).isTrue();
        assertThat(reopened.completeGenerationGcPage(wrapped)).isTrue();
    }
}
