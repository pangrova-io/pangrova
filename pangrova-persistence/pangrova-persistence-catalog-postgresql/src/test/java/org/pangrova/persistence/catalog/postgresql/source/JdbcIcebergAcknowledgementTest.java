package org.pangrova.persistence.catalog.postgresql.source;

import org.junit.jupiter.api.Test;
import org.pangrova.common.enums.StorageType;
import org.pangrova.common.file.ExactObjectRevision;

import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JdbcIcebergAcknowledgementTest {
    private static final ExactObjectRevision FIRST = revision("version-1");
    private static final ExactObjectRevision SECOND = revision("version-2");

    @Test
    void normalCommitNeverReopensAndUncertainCommitObservesExactlyOnce() {
        var attempts = new AtomicInteger();
        var reads = new AtomicInteger();
        var expected = List.of(FIRST, SECOND);
        var committed = JdbcIcebergAcknowledgement.record(recorded -> {
            attempts.incrementAndGet();
            recorded.accept(expected);
        }, () -> {
            reads.incrementAndGet();
            return expected;
        });
        assertThat(committed).isEqualTo(expected);
        assertThat(attempts).hasValue(1);
        assertThat(reads).hasValue(0);

        var observed = JdbcIcebergAcknowledgement.record(recorded -> {
            attempts.incrementAndGet();
            recorded.accept(expected);
            throw failure("08006");
        }, () -> {
            reads.incrementAndGet();
            return expected;
        });
        assertThat(observed).isEqualTo(expected);
        assertThat(attempts).hasValue(2);
        assertThat(reads).hasValue(1);
    }

    @Test
    void partialOrChangedBatchNeverProvesTheOriginalAcknowledgement() {
        for (var incomplete : List.of(List.of(FIRST), List.of(SECOND, FIRST), List.of(FIRST, FIRST))) {
            var uncertain = failure("08007");
            assertThatThrownBy(() -> JdbcIcebergAcknowledgement.record(recorded -> {
                recorded.accept(List.of(FIRST, SECOND));
                throw uncertain;
            }, () -> incomplete)).isSameAs(uncertain);
        }
    }

    @Test
    void neverReopensOnMissingMutationResultOrKnownFailure() {
        var unavailable = failure("08006");
        var reads = new AtomicInteger();
        assertThatThrownBy(() -> JdbcIcebergAcknowledgement.record(recorded -> {
            throw unavailable;
        }, () -> {
            reads.incrementAndGet();
            return FIRST;
        })).isSameAs(unavailable);
        for (var rejected : List.of(failure("40001"), failure("40P01"), failure("23503"), failure("42501"),
                new IllegalStateException("fenced"))) {
            assertThatThrownBy(() -> JdbcIcebergAcknowledgement.record(recorded -> {
                recorded.accept(FIRST);
                throw rejected;
            }, () -> {
                reads.incrementAndGet();
                return FIRST;
            })).isSameAs(rejected);
        }
        assertThat(reads).hasValue(0);
    }

    @Test
    void observationRequiresCurrentAuthority() {
        var uncertain = failure("40003");
        var denied = new SecurityException("execution lease expired");
        assertThatThrownBy(() -> JdbcIcebergAcknowledgement.record(recorded -> {
            recorded.accept(FIRST);
            throw uncertain;
        }, () -> { throw denied; })).isSameAs(denied);
        assertThat(denied.getSuppressed()).containsExactly(uncertain);
    }

    private static IllegalStateException failure(String state) {
        return new IllegalStateException("unconfirmed", new SQLException("transaction failed", state));
    }

    private static ExactObjectRevision revision(String version) {
        return new ExactObjectRevision(StorageType.S3, "f".repeat(64), "table/metadata/manifest.avro", version, 8);
    }
}
