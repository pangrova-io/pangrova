package org.pangrova.connector.lance;

import org.pangrova.types.mapping.StandardTypeRegistry;
import org.pangrova.types.Type;
import org.pangrova.types.TypeSignature;
import org.pangrova.types.enums.PangrovaType;
import org.pangrova.types.mapping.PangrovaTypeConverter;
import org.pangrova.connector.api.metadata.table.ConnectorTableMetadata;
import java.util.OptionalInt;

/** Durable ordered column identity, retaining all structural type parameters. */
public record LanceColumn(String name, PangrovaType type, TypeSignature signature) {
    private static final StandardTypeRegistry TYPE_REGISTRY = new StandardTypeRegistry();

    public LanceColumn {
        if (name == null || name.isBlank() || type == null || signature == null) {
            throw new IllegalArgumentException("Lance column requires a name and exact type");
        }
    }

    static LanceColumn from(ConnectorTableMetadata.Column column) {
        if (column.writeDefault().isPresent()) {
            throw new UnsupportedOperationException("Lance column DEFAULT is not supported");
        }
        Type parameterized = column.parameterizedType() == null
                ? PangrovaTypeConverter.toType(column.type()) : column.parameterizedType();
        if (parameterized == null) {
            throw new IllegalArgumentException("Lance column requires structural type parameters");
        }
        // Legacy semantic aliases (e.g. TIMESTAMP_NS, GEOMETRY) can share a physical
        // type signature, but an unrelated parameterized type is not an exact declaration.
        if (PangrovaTypeConverter.toPangrovaType(parameterized) != column.type()) {
            var legacy = PangrovaTypeConverter.toType(column.type());
            if (legacy == null || !legacy.getTypeSignature().equals(parameterized.getTypeSignature())) {
                throw new IllegalArgumentException("Lance column type differs from its parameterized declaration");
            }
        }
        return new LanceColumn(column.name(), column.type(), parameterized.getTypeSignature());
    }

    /** The pinned SDK rejects Arrow Map in dataset schema conversion, including nested Maps. */
    void requireManagedWriteSupported() {
        if (containsMap(signature)) {
            throw new IllegalArgumentException("Lance managed write does not support MAP in column " + name);
        }
    }

    private static boolean containsMap(TypeSignature signature) {
        return "MAP".equals(signature.base()) || signature.parameters().stream()
                .map(TypeSignature.TypeParameter::typeSignature)
                .filter(java.util.Objects::nonNull)
                .anyMatch(LanceColumn::containsMap);
    }

    ConnectorTableMetadata.Column metadata() {
        return new ConnectorTableMetadata.Column(name, type, OptionalInt.empty(), TYPE_REGISTRY.getType(signature));
    }
}
