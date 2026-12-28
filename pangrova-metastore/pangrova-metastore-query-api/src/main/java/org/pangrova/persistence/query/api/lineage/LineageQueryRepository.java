package org.pangrova.persistence.query.api.lineage;

import org.pangrova.common.api.annotation.Stable;
import org.pangrova.query.api.lineage.QueryLineageFact;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** Reads terminal lineage and its audited owner together, scoped before any page limit. */
@Stable(since = "1.0")
public interface LineageQueryRepository {

    /** The active caller's visibility scope, or the independently selected owner of a fact. */
    record Scope(String namespace, String tenantId, String principal) {
        public Scope {
            requireKey(namespace, "namespace");
            requireKey(tenantId, "tenantId");
            requireKey(principal, "principal");
        }

        private static void requireKey(String value, String name) {
            if (value == null || value.isBlank() || value.indexOf(0) >= 0) {
                throw new IllegalArgumentException("Lineage requires a valid " + name);
            }
        }
    }

    /** The scope must come from the stored namespace and audit owner in the same read as the fact. */
    record OwnedFact(Scope owner, QueryLineageFact fact) {
        public OwnedFact {
            Objects.requireNonNull(owner, "owner");
            Objects.requireNonNull(fact, "fact");
            if (!owner.namespace().equals(fact.namespace())) {
                throw new IllegalArgumentException("Lineage fact has a different namespace");
            }
        }
    }

    /** Returns the caller's terminal fact for an exact query identity, or empty if it is not visible. */
    Optional<OwnedFact> findByQueryId(Scope caller, String queryId);

    /** Returns the caller's terminal input facts, most recent first. */
    List<OwnedFact> findBySourceDataset(Scope caller, String datasetName, int limit);

    /** Returns the caller's terminal output facts, most recent first. */
    List<OwnedFact> findByTargetDataset(Scope caller, String datasetName, int limit);
}
