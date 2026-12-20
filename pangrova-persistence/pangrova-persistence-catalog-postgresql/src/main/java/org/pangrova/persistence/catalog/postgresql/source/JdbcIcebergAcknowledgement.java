package org.pangrova.persistence.catalog.postgresql.source;

import java.sql.SQLException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Observe one ambiguous receipt transaction under fresh authority, without repeating the physical write. */
final class JdbcIcebergAcknowledgement {
    private JdbcIcebergAcknowledgement() {}

    /** Supply the immutable result only after every slot passed the original mutation checks. */
    static <T> T record(Consumer<Consumer<T>> transaction, Supplier<T> reopen) {
        var recorded = new AtomicReference<T>();
        try {
            transaction.accept(recorded::set);
            return Objects.requireNonNull(recorded.get());
        } catch (IllegalStateException uncertain) {
            T expected = recorded.get();
            if (expected == null || Thread.currentThread().isInterrupted()
                    || !(uncertain.getCause() instanceof SQLException sql) || !ambiguous(sql.getSQLState())) {
                throw uncertain;
            }
            // The same independent authority must reopen every original slot, never a subset or a new assignment.
            // The caller must still verify the bytes at the exact provider versions.
            try {
                if (expected.equals(reopen.get())) return expected;
            } catch (RuntimeException unavailable) {
                if (unavailable != uncertain) unavailable.addSuppressed(uncertain);
                throw unavailable;
            }
            throw uncertain;
        }
    }

    private static boolean ambiguous(String state) {
        return "08006".equals(state) || "08007".equals(state) || "40003".equals(state);
    }
}
