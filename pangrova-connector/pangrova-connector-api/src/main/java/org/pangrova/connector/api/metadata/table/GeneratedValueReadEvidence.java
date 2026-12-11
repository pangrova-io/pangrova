package org.pangrova.connector.api.metadata.table;

import org.pangrova.common.api.annotation.Experimental;
import org.pangrova.connector.api.enums.ReadSnapshotState;
import org.pangrova.connector.api.enums.TableDeclarationEvidence;

import java.util.Objects;

/**
 * Immutable generated-value source provenance, independent of the originally
 * admitted write declaration. A format may positively observe official field
 * IDs that its original declaration does not publish; those IDs never rewrite
 * the declaration or its authorization digest.
 */
@Experimental
public record GeneratedValueReadEvidence(ConnectorReadSchemaIdentity schema, PhysicalSourceOwner owner) {
    public GeneratedValueReadEvidence {
        Objects.requireNonNull(schema);
        Objects.requireNonNull(owner);
    }

    /** Requires exactly the selected declaration, including every already-declared field identity. */
    public GeneratedValueReadEvidence requireSelection(ConnectorReadSelection selected) {
        var declaration = selected.declaration().requireExactDeclaration();
        var declared = declaration.typedColumns();
        var fields = schema.fields();
        if (selected.state() == ReadSnapshotState.UNVERSIONED
                || selected.handle().incrementalRange().isPresent()
                || selected.declaration().declarationEvidence() != TableDeclarationEvidence.EXACT
                || fields.isEmpty() || fields.size() != declared.size()
                || !declaration.columns().equals(fields.stream().map(ConnectorTableMetadata.Column::name).toList())
                || (selected.state() == ReadSnapshotState.EMPTY && !owner.identity().equals(selected.sourceIdentity()))
                || selected.schemaIdentity().filter(original -> !original.equals(schema)).isPresent()
                || selected.physicalOwner().filter(original -> !original.equals(owner)).isPresent()) {
            throw new IllegalArgumentException("Generated source evidence differs from its exact selection");
        }
        for (int position = 0; position < fields.size(); position++) {
            var original = declared.get(position);
            var field = fields.get(position);
            var restored = new ConnectorTableMetadata.Column(field.name(), field.type(), original.fieldId(),
                    field.parameterizedType(), field.writeDefault());
            if (!original.equals(restored)
                    || (original.fieldId().isPresent() && !original.fieldId().equals(field.fieldId()))) {
                throw new IllegalArgumentException("Generated field evidence differs from its original declaration");
            }
        }
        return this;
    }
}
