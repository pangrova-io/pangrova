package org.pangrova.materialization.strategy;

import java.util.List;
import java.util.Optional;
import org.pangrova.connector.api.materialization.PartitionChange;
import org.pangrova.materialization.api.domain.PartitionAlignment;

/** Builds one bounded canonical inline partition membership, preserving null-safe base copy semantics. */
public final class PartitionReplacementSql {
    static final String LIMIT_REASON = "Partition replacement SQL exceeds the bounded inline membership strategy limit";
    private static final String WHERE = " WHERE ";
    private static final String OR = " OR ";
    private static final String AND = " AND ";

    private PartitionReplacementSql() {}

    record Rendered(String sql, String changedPredicate) {}

    static Optional<Rendered> render(String base, String definition,
            List<PartitionChange> changes, PartitionAlignment alignment) {
        String copy = "SELECT * FROM " + base;
        int max = RefreshSql.MAX_INLINE_MEMBERSHIP_SQL_CHARS;
        if (copy.length() > max) return Optional.empty();
        if (changes.isEmpty()) return Optional.of(new Rendered(copy, ""));
        if (definition.length() > max) return Optional.empty();
        String target = " UNION ALL SELECT * FROM (" + RefreshSql.definitionQuery(definition)
                + ") AS pg_partition_refresh WHERE ";
        int remaining = max - copy.length() - WHERE.length() - target.length();
        if (remaining < 0) return Optional.empty();
        var predicates = new Predicates(remaining);
        for (PartitionChange change : changes) {
            if (!predicates.partition(change, alignment)) return Optional.empty();
        }
        String changed = predicates.changed.toString();
        String sql = copy + WHERE + predicates.unchanged + target + changed;
        return Optional.of(new Rendered(sql, changed));
    }

    /** Same null-safe base complement used by a retained native interval; the
     * caller separately proves the actual target replacement file roster. */
    public static Optional<String> unchangedPredicate(List<PartitionChange> changes,PartitionAlignment alignment) {
        if(changes.isEmpty())return Optional.empty();
        var predicates=new Predicates(RefreshSql.MAX_INLINE_MEMBERSHIP_SQL_CHARS);
        for(var change:changes)if(!predicates.partition(change,alignment))return Optional.empty();
        return Optional.of(predicates.unchanged.toString());
    }

    private static final class Predicates {
        private final StringBuilder changed = new StringBuilder();
        private final StringBuilder unchanged = new StringBuilder();
        private int remaining;

        Predicates(int remaining) {
            this.remaining = remaining;
        }

        boolean partition(PartitionChange change, PartitionAlignment alignment) {
            if (!changed.isEmpty() && (!append(changed, OR) || !append(unchanged, AND))) return false;
            if (!append(changed, "(") || !append(unchanged, "(")) return false;
            boolean first = true;
            for (var value : change.values()) {
                if (!first && (!append(changed, AND) || !append(unchanged, OR))) return false;
                first = false;
                var output = alignment.columnFor(value.column()).orElseThrow().outputColumn();
                if (output.length() > remaining) return false;
                String column = RefreshSql.quote(output);
                if (!value(column, value.literal())) return false;
            }
            return append(changed, ")") && append(unchanged, ")");
        }

        private boolean value(String column, String literal) {
            if (literal == null) {
                return append(changed, column, " IS NULL") && append(unchanged, column, " IS NOT NULL");
            }
            // Explicit IS NULL OR <> keeps a NULL partition in the unchanged copy.
            return append(changed, column, " = ", literal)
                    && append(unchanged, "(", column, " IS NULL OR ", column, " <> ", literal, ")");
        }

        /** Reject the next segments before copying them into either predicate. */
        private boolean append(StringBuilder target, String... parts) {
            int count = 0;
            for (String part : parts) {
                if (part.length() > remaining - count) return false;
                count += part.length();
            }
            for (String part : parts) target.append(part);
            remaining -= count;
            return true;
        }
    }
}
