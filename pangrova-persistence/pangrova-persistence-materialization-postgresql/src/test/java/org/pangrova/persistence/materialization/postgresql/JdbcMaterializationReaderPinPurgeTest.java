package org.pangrova.persistence.materialization.postgresql;

import org.junit.jupiter.api.Test;
import org.pangrova.execution.api.identity.QueryId;
import org.pangrova.materialization.api.domain.AttemptId;
import org.pangrova.materialization.api.domain.GenerationId;
import org.pangrova.materialization.api.domain.ReaderId;
import org.pangrova.materialization.api.domain.ReaderPin;
import org.pangrova.persistence.materialization.api.lifecycle.MaterializationRepository;
import org.pangrova.testing.testkit.ContainerTestBase;
import org.pangrova.testing.testkit.postgres.MigratedPostgres;

import javax.sql.DataSource;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcMaterializationReaderPinPurgeTest extends ContainerTestBase {
    @Test
    void boundedExpiryKeepsRenewedQueriesAndRefreshAttemptPins() throws Exception {
        verifyPurge(MigratedPostgres.create());
    }

    @Test
    void renewsBoundedQueryCohortsAcrossIndependentRepositories() throws Exception {
        verifyBatchRenewal(MigratedPostgres.create());
    }

    static void verifyBatchRenewal(DataSource source) throws Exception {
        JdbcMaterializationRepositoryTest.verifySuccessiveScheduledPublications(source);
        var head = publishedGeneration(source);
        var owner = new JdbcMaterializationRepository(source);
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var retired = owner.findCollectableGenerations(now.plusSeconds(1), now.plusSeconds(1), 10).get(0).id();
        List<ReaderId> active = new ArrayList<>();
        for (int i = 0; i < 513; i++) {
            var reader = ReaderId.query(new QueryId("renewal-" + i));
            active.add(reader);
            owner.pinReader(new ReaderPin(head, reader, "query", now.plusSeconds(60), now));
            owner.pinReader(new ReaderPin(retired, reader, "query", now.plusSeconds(60), now));
        }
        var refresh = ReaderId.refreshAttempt(AttemptId.random());
        var refreshPin = new ReaderPin(retired, refresh, "refresh", now.plusSeconds(60), now);
        owner.pinReader(refreshPin);
        assertThatThrownBy(() -> owner.renewQueryReaderPins(List.of(refresh), now.plusSeconds(360), now))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("only QUERY reader identities");
        assertThat(owner.findReaderPins(retired)).contains(refreshPin);
        var peer = new JdbcMaterializationRepository(source);
        int limit = MaterializationRepository.MAX_QUERY_RENEWAL_BATCH;
        for (int offset = 0; offset < active.size(); offset += limit) {
            owner.renewQueryReaderPins(active.subList(offset, Math.min(active.size(), offset + limit)),
                    now.plusSeconds(360), now.plusSeconds(60));
        }
        // Reopening another Coordinator with an earlier observation cannot move a lease backwards.
        peer.renewQueryReaderPins(active.subList(0, limit), now.plusSeconds(180), now.plusSeconds(10));
        assertThat(peer.findReaderPins(head)).hasSize(513).allSatisfy(pin -> {
            assertThat(pin.heartbeatAt()).isEqualTo(now.plusSeconds(60));
            assertThat(pin.expiresAt()).isEqualTo(now.plusSeconds(360));
        });
        assertThat(peer.findReaderPins(retired)).filteredOn(pin -> !pin.reader().equals(refresh))
                .hasSize(513).allSatisfy(pin -> {
                    assertThat(pin.heartbeatAt()).isEqualTo(now.plusSeconds(60));
                    assertThat(pin.expiresAt()).isEqualTo(now.plusSeconds(360));
                });
        assertThat(peer.findReaderPins(retired)).contains(refreshPin);
    }

    static void verifyPurge(DataSource source) throws Exception {
        JdbcMaterializationRepositoryTest.verifySuccessiveScheduledPublications(source);
        var generation = publishedGeneration(source);
        var repository = new JdbcMaterializationRepository(source);
        var peer = new JdbcMaterializationRepository(source);
        Instant now = Instant.now().truncatedTo(ChronoUnit.MICROS);
        var locked = pin(repository, generation, "locked", now.minusSeconds(4));
        var old = pin(repository, generation, "old", now.minusSeconds(3));
        var another = pin(repository, generation, "another", now.minusSeconds(2));
        var boundary = pin(repository, generation, "boundary", now);
        var live = pin(repository, generation, "renewed", now.minusSeconds(1));
        repository.renewReaderPins(live, now.plusSeconds(60), now);
        var refresh = ReaderId.refreshAttempt(AttemptId.random());
        repository.pinReader(new ReaderPin(generation, refresh, "refresh",
                now.minusSeconds(5), now.minusSeconds(6)));
        assertThatThrownBy(() -> peer.purgeExpiredReaderPins(now, 0))
                .isInstanceOf(IllegalArgumentException.class);

        try (var connection = source.getConnection();
                var statement = connection.prepareStatement("""
                        SELECT generation_id FROM materialization.reader_pins
                        WHERE generation_id=? AND reader_kind='QUERY' AND reader_id=? FOR UPDATE
                        """)) {
            connection.setAutoCommit(false);
            statement.setObject(1, generation.value());
            statement.setString(2, locked.id());
            try (var rows = statement.executeQuery()) {
                assertThat(rows.next()).isTrue();
            }
            assertThat(peer.purgeExpiredReaderPins(now, 2)).isEqualTo(2);
            assertThat(repository.findReaderPins(generation)).extracting(ReaderPin::reader)
                    .containsExactlyInAnyOrder(locked, boundary, live, refresh)
                    .doesNotContain(old, another);
            connection.commit();
        }

        // A fresh owner resumes cleanup without relying on process-local state.
        var reopened = new JdbcMaterializationRepository(source);
        assertThat(reopened.purgeExpiredReaderPins(now, 2)).isEqualTo(2);
        assertThat(reopened.purgeExpiredReaderPins(now, 2)).isZero();
        assertThat(reopened.findReaderPins(generation)).extracting(ReaderPin::reader)
                .containsExactlyInAnyOrder(live, refresh);
    }

    private static ReaderId pin(MaterializationRepository repository, GenerationId generation,
            String id, Instant expiry) {
        var reader = ReaderId.query(new QueryId(id));
        repository.pinReader(new ReaderPin(generation, reader, "query", expiry, expiry.minusSeconds(1)));
        return reader;
    }

    private static GenerationId publishedGeneration(DataSource source) throws Exception {
        try (var connection = source.getConnection();
                var statement = connection.prepareStatement(
                        "SELECT generation_id FROM materialization.generations WHERE state='PUBLISHED'");
                var rows = statement.executeQuery()) {
            assertThat(rows.next()).isTrue();
            var id = new GenerationId(rows.getObject(1, UUID.class));
            assertThat(rows.next()).isFalse();
            return id;
        }
    }
}
