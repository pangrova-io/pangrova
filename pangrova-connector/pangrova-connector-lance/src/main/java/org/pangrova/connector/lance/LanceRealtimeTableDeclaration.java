package org.pangrova.connector.lance;

import org.pangrova.common.cdc.CdcTargetKind;
import org.pangrova.connector.api.metadata.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.List;
import java.util.Map;

/** Explicit managed event-table declaration in the existing connector-owned table properties. */
final class LanceRealtimeTableDeclaration {
    private LanceRealtimeTableDeclaration() {}

    static boolean declared(Map<String, String> properties) {
        return CdcTargetKind.fromProperties(properties) == CdcTargetKind.EVENT_TABLE;
    }

    static NativeDatasetSchemaProfile profile(Map<String, String> properties, List<LanceColumn> columns) {
        if (!declared(properties)) return NativeDatasetSchemaProfile.STANDARD;
        if (LanceManagedBlobDeclaration.declared(properties) || !exactColumns(columns)) {
            throw new IllegalArgumentException("Realtime event table requires the original ordered typed event schema");
        }
        return NativeDatasetSchemaProfile.REALTIME_EVENT;
    }

    static boolean exactColumns(List<LanceColumn> columns) {
        var expected = RealtimeCdcEventSchema.columns();
        if (columns.size() != expected.size()) return false;
        for (int ordinal = 0; ordinal < expected.size(); ordinal++) {
            var actual = columns.get(ordinal);
            var column = expected.get(ordinal);
            if (!actual.name().equals(column.name()) || actual.type() != column.type()
                    || !actual.signature().equals(PangrovaTypeConverter.toType(column.type()).getTypeSignature())) {
                return false;
            }
        }
        return true;
    }
}
