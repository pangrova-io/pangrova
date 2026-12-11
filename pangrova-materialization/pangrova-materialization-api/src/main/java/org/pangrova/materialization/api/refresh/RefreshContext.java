package org.pangrova.materialization.api.refresh;

import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.pangrova.materialization.api.domain.DefinitionRevision;
import org.pangrova.materialization.api.domain.Generation;
import org.pangrova.materialization.api.domain.MaterializationRetainedReadHolds.Base;
import org.pangrova.materialization.api.domain.InternalNamespace;
import org.pangrova.materialization.api.domain.PartitionAlignment;
import org.pangrova.materialization.api.domain.PhysicalTableRef;
import org.pangrova.materialization.api.domain.SourceVector;
import org.pangrova.connector.api.materialization.ChangeProof;
import org.pangrova.connector.api.materialization.ChangeSetPlan;
import org.pangrova.connector.api.materialization.SourceRef;

import static org.pangrova.common.validation.Preconditions.requireNonNullField;

/**
 * Input for refresh strategy validation and planning.
 *
 * @param definition current definition revision
 * @param baseGeneration published base generation for incremental kinds
 * @param sourceVector exact observed source snapshots
 * @param candidateTable reserved candidate table
 * @param changeSets connector change-set plans, empty for full refresh
 * @param changeProof verified change proof, when an incremental strategy is used
 * @param retainedBase exact generation and original producer whose base read must use logical SQL authority
 * @param partitionAlignment source partition columns exposed by the definition
 */
public record RefreshContext(
        DefinitionRevision definition,
        Optional<Generation> baseGeneration,
        SourceVector sourceVector,
        PhysicalTableRef candidateTable,
        Map<SourceRef, ChangeSetPlan> changeSets,
        Optional<ChangeProof> changeProof,
        PartitionAlignment partitionAlignment, Optional<Base> retainedBase) {

    public RefreshContext {
        if (definition == null || sourceVector == null || candidateTable == null) {
            throw new IllegalArgumentException("definition, sourceVector, and candidateTable must not be null");
        }
        baseGeneration = requireNonNullField(baseGeneration, "baseGeneration");
        changeSets = changeSets == null ? Map.of() : Map.copyOf(changeSets);
        changeProof = requireNonNullField(changeProof, "changeProof");
        retainedBase = requireNonNullField(retainedBase, "retainedBase");
        if (retainedBase.isPresent() && !baseGeneration.map(value -> new Base(value.id(), value.producingAttempt()))
                .equals(retainedBase)) {
            throw new IllegalArgumentException("Logical read must belong to the retained base and its producer");
        }
        partitionAlignment = partitionAlignment == null
                ? PartitionAlignment.NONE : partitionAlignment;
        if (!declared(sourceVector.snapshots().keySet())
                .equals(declared(definition.sources()))) {
            throw new IllegalArgumentException(
                    "source vector must contain exactly the definition sources");
        }
        if (!changeSets.keySet().equals(changeProof.map(proof -> Set.of(proof.source()))
                .orElse(Set.of()))) {
            throw new IllegalArgumentException("change proofs must cover exactly the planned change sets");
        }
        if (baseGeneration.isPresent()
                && !baseGeneration.get().object().equals(definition.object())) {
            throw new IllegalArgumentException("base generation belongs to a different object");
        }
    }

    /** Ordinary strategies have no independently retained base relation. */
    public RefreshContext(DefinitionRevision definition, Optional<Generation> baseGeneration, SourceVector sourceVector,
            PhysicalTableRef candidateTable, Map<SourceRef, ChangeSetPlan> changeSets,
            Optional<ChangeProof> changeProof, PartitionAlignment partitionAlignment) {
        this(definition, baseGeneration, sourceVector, candidateTable, changeSets, changeProof, partitionAlignment,
                Optional.empty());
    }

    // An upstream materialization is republished under a new physical table, so
    // only the declared (non-generated) sources are stable definition identity.
    private static Set<SourceRef> declared(Set<SourceRef> sources) {
        return sources.stream()
                .filter(source -> !InternalNamespace.SCHEMA_NAME.equals(source.schema()))
                .collect(Collectors.toUnmodifiableSet());
    }

    /** Creates a full-refresh context without change sets. */
    public RefreshContext(DefinitionRevision definition, Optional<Generation> baseGeneration,
            SourceVector sourceVector, PhysicalTableRef candidateTable) {
        this(definition, baseGeneration, sourceVector, candidateTable, Map.of(), Optional.empty());
    }

    /** Creates a context without partition alignment. */
    public RefreshContext(DefinitionRevision definition, Optional<Generation> baseGeneration,
            SourceVector sourceVector, PhysicalTableRef candidateTable,
            Map<SourceRef, ChangeSetPlan> changeSets, Optional<ChangeProof> changeProof) {
        this(definition, baseGeneration, sourceVector, candidateTable, changeSets, changeProof,
                PartitionAlignment.NONE);
    }
}
