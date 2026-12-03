package org.pangrova.materialization.api.domain;

import static org.pangrova.common.validation.Preconditions.requireText;

/**
 * Normalized definition binding produced by the planner adapter.
 *
 * <p>{@code canonicalSql} is a parameter-free, normalized form of the
 * definition query. {@code planFingerprint} identifies the planner contract
 * and resolved object versions used to validate that fingerprint. Both are
 * persisted so that a revision can be re-planned deterministically.</p>
 *
 * @param canonicalSql normalized definition SQL
 * @param planFingerprint planner-computed fingerprint of the bound plan
 */
public record DefinitionFingerprint(String canonicalSql, String planFingerprint) {

    public DefinitionFingerprint {
        canonicalSql = requireText(canonicalSql, "canonicalSql");
        planFingerprint = requireText(planFingerprint, "planFingerprint");
    }
}
