package org.pangrova.testing.integration.e2e.shuffle;

import org.pangrova.testing.integration.exception.SqlExecutionException;

import java.util.HashSet;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Supplier;

/** Preserves the failed SQL assertion while preventing the next case from inheriting its in-flight work. */
final class FailedPhysicalQueryDrain {
    private FailedPhysicalQueryDrain() {}

    static <T> T execute(Supplier<T> sql, Set<String> before, Supplier<Set<String>> observed,
            Consumer<String> awaitExactDrain) {
        try {
            return sql.get();
        } catch (SqlExecutionException failure) {
            try {
                Set<String> issued = new HashSet<>(observed.get());
                issued.removeAll(before);
                if (issued.size() == 1) {
                    awaitExactDrain.accept(issued.iterator().next());
                } else if (!issued.isEmpty()) {
                    failure.addSuppressed(new IllegalStateException(
                            "Cannot attribute failed SQL to one exact query: " + issued));
                }
            } catch (RuntimeException cleanupFailure) {
                if (cleanupFailure != failure) {
                    failure.addSuppressed(cleanupFailure);
                }
            }
            // Failed cleanup is evidence, not permission to release retained resources.
            throw failure;
        }
    }
}
