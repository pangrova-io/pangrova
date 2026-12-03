package org.pangrova.query.statement;

import org.pangrova.common.api.annotation.Internal;
import org.pangrova.common.enums.PangrovaErrorCode;
import org.pangrova.common.exception.PangrovaException;
import org.pangrova.connector.api.enums.MetadataTableKind;
import org.pangrova.connector.api.metadata.table.QualifiedTableName;
import org.pangrova.connector.api.metadata.table.RelationName;
import org.pangrova.parser.api.ast.statement.DescribeTableStatement;
import org.pangrova.query.api.session.QuerySession;
import org.pangrova.query.session.SessionTableNames;

/** One physical authority identity and an explicitly typed DESCRIBE relation. */
@Internal
public record DescribeRelation(QualifiedTableName base, RelationName relation) {
    public DescribeRelation {
        if (!base.table().equals(relation.base())) {
            throw new IllegalArgumentException("DESCRIBE relation differs from the physical table identity");
        }
    }

    /** Resolves query defaults once with no probing, suffix guessing, or lookup precedence. */
    public static DescribeRelation resolve(DescribeTableStatement statement, QuerySession session) {
        var base = SessionTableNames.resolveTableRef(statement.tableName().parts(), session);
        var relation = statement.systemTableRef().map(ref -> {
            var kind = MetadataTableKind.fromSuffix(ref.systemTableName()).orElseThrow(() ->
                    new PangrovaException(PangrovaErrorCode.PLANNER_VALIDATION_FAILURE,
                            "System table has no Native reader: " + ref.systemTableName()));
            return RelationName.metadata(base.table(), kind);
        }).orElseGet(() -> RelationName.physical(base.table()));
        return new DescribeRelation(base, relation);
    }
}
