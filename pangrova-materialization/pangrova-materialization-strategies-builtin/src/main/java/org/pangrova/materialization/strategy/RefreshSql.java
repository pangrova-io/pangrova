package org.pangrova.materialization.strategy;

import org.pangrova.common.crypto.Sha256Digests;

import org.pangrova.materialization.api.exception.MaterializationException;
import org.pangrova.materialization.api.domain.PhysicalTableRef;

/** Canonical SQL and fingerprint helpers shared by built-in refresh strategies. */
public final class RefreshSql {

    // Inline membership predicates are control-plane SQL, not a bulk partition transport.
    static final int MAX_INLINE_MEMBERSHIP_SQL_CHARS = 256 * 1024;

    private RefreshSql() {
    }

    /**
     * Returns the definition as an embeddable query.
     *
     * <p>Trailing statement terminators are removed because the definition is
     * composed into a larger UNION ALL statement; anything else is preserved
     * exactly as submitted.</p>
     */
    public static String definitionQuery(String sql) {
        if (sql == null) {
            throw MaterializationException.invalidDefinition("materialization definition is missing");
        }
        String query = sql.strip();
        while (query.endsWith(";")) {
            query = query.substring(0, query.length() - 1).stripTrailing();
        }
        if (query.isEmpty()) {
            throw MaterializationException.invalidDefinition("materialization definition is empty");
        }
        return query;
    }

    /** Quotes one identifier component for a canonical statement. */
    public static String quote(String identifier) {
        if (identifier == null || identifier.isBlank()) {
            throw MaterializationException.invalidDefinition(
                    "physical table identifiers must not be blank");
        }
        return '"' + identifier.replace("\"", "\"\"") + '"';
    }

    /** Quotes a physical table for use in a FROM clause. */
    public static String qualified(PhysicalTableRef table) {
        return quote(table.catalog()) + '.' + quote(table.schema()) + '.' + quote(table.table());
    }

    /** A retained base is resolved through its logical name; execution independently checks the physical generation. */
    public static String baseRead(org.pangrova.materialization.api.refresh.RefreshContext context) {
        var generation = context.baseGeneration().orElseThrow();
        if (context.retainedBase().isEmpty()) return qualified(generation.physicalTable());
        var logical = generation.object().name().parts();
        if (logical.size() != 3) {
            throw MaterializationException.invalidDefinition("A retained logical base must be fully qualified");
        }
        return logical.stream().map(RefreshSql::quote).collect(java.util.stream.Collectors.joining("."));
    }

    /** Ordinary fingerprints remain unchanged; retained SQL also binds its original logical generation and producer. */
    static String baseProof(org.pangrova.materialization.api.refresh.RefreshContext context) {
        var physical = context.baseGeneration().orElseThrow().physicalTable().qualifiedName();
        return context.retainedBase().map(base -> physical + '|' + baseRead(context) + '|'
                + base.generation().value() + '|' + base.producingAttempt().value()).orElse(physical);
    }

    /** Returns the lowercase hexadecimal SHA-256 digest of the UTF-8 value. */
    public static String sha256(String value) {
        return Sha256Digests.sha256Hex(value);
    }
}
