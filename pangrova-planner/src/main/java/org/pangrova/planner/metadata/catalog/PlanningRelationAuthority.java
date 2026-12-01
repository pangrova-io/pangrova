package org.pangrova.planner.metadata.catalog;

import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.RelationName;
import org.pangrova.common.api.annotation.Internal;

/** The physical authority and typed leaf selected by one authenticated compilation. */
@Internal
public record PlanningRelationAuthority(QualifiedTableName base, RelationName relation) {
    public PlanningRelationAuthority {
        if (!base.table().equals(relation.base())) {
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

    /** Calcite and existing Native plan display; never reinterpret this as the base. */
    public QualifiedTableName display() {
        return new QualifiedTableName(base.catalog(), base.schema(), relation.displayName());
    }
}
