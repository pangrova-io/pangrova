package org.pangrova.planner.metadata.catalog;

import java.util.Optional;

import org.pangrova.connector.api.metadata.SelectedTableRead;
import org.pangrova.connector.api.metadata.EmptyPaimonReadProof;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.metadata.table.RelationName;
import org.pangrova.common.api.annotation.Internal;

/** The physical authority and typed leaf selected by one authenticated compilation. */
@Internal
public record PlanningRelationAuthority(QualifiedTableName base, RelationName relation,
        Optional<SelectedTableRead> selected, Optional<EmptyPaimonReadProof> empty) {
    public PlanningRelationAuthority(QualifiedTableName base, RelationName relation) {
        this(base, relation, Optional.empty(), Optional.empty());
    }

    public PlanningRelationAuthority(QualifiedTableName base, RelationName relation,
            Optional<SelectedTableRead> selected) {
        this(base, relation, selected, Optional.empty());
    }

    public PlanningRelationAuthority {
        if (!base.table().equals(relation.base()) || selected.isPresent() && empty.isPresent()
                || selected.isPresent() && (!base.equals(selected.get().name()) || relation.metadataKind().isPresent())
                || empty.isPresent() && (!base.equals(empty.get().declaration().name())
                        || relation.metadataKind().isPresent())) {
            throw new IllegalArgumentException("Relation leaf differs from its physical authority");
        }
        if (relation.metadataKind().isEmpty() && base.table().indexOf('$') >= 0) {
            throw new IllegalArgumentException("Untyped dollar-bearing SELECT relation is not supported");
        }
    }

    /** Physical scan compatibility; literal dollar SELECT is not yet qualified. */
    public static PlanningRelationAuthority physical(QualifiedTableName table) {
        return new PlanningRelationAuthority(table, RelationName.physical(table.table()));
    }

    /** Resolves a declared metadata input within this compiled physical table. */
    Optional<PlanningRelationAuthority> derivedMetadata(SchemaTableName leaf, Optional<MetadataTableKind> kind) {
        if (relation.metadataKind().isEmpty()) return Optional.empty();
        var derived = kind.map(value -> RelationName.metadata(base.table(), value)).orElse(relation);
        if (base.schema().equals(leaf.schema()) && derived.displayName().equals(leaf.table())) {
            return Optional.of(new PlanningRelationAuthority(base, derived));
        }
        if (kind.isPresent()) {
            throw new IllegalStateException("Derived metadata declaration differs from its typed base and kind");
        }
        return Optional.empty();
    }

    /** Calcite and existing Native plan display; never reinterpret this as the base. */
    public QualifiedTableName display() {
        return new QualifiedTableName(base.catalog(), base.schema(), relation.displayName());
    }
}
