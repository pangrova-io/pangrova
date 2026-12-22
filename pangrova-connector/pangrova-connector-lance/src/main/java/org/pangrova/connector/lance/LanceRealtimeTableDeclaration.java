package org.pangrova.connector.lance;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.enums.NativeDatasetSchemaProfile;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.SourceRetentionIdentity;
import org.pangrova.protocol.catalog.RealtimeEventHistoryAuthority;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.List;
import java.util.Map;

/** Explicit managed event-table declaration in the existing connector-owned table properties. */
final class LanceRealtimeTableDeclaration {
    private LanceRealtimeTableDeclaration() {}

    static boolean declared(Map<String, String> properties) {
        return CdcTargetKind.fromProperties(properties) == CdcTargetKind.EVENT_TABLE;
    }

    static boolean initialized(LanceTableHandle table) {
        return table.version() == 2 && table.rowCount() == 0
                && declared(table.properties()) && exactColumns(table.columns());
    }

    /** Shape only. A nonempty base also needs its original catalog merge and exact object receipts. */
    static boolean mergedCandidate(LanceTableHandle table) {
        return table.version() == 3 && table.datasetUri().startsWith("s3://")
                && table.rowCount() > 0 && table.rowCount() <= RealtimeEventHistoryAuthority.MAX_STAGE_ROWS
                && declared(table.properties()) && exactColumns(table.columns());
    }

    static boolean identifies(LanceTableHandle table, AcceptedSourceSnapshot actual) {
        return table.catalog().equals(actual.deployment().catalog()) && table.tenantId().equals(actual.tenant())
                && table.tableId().equals(actual.tableId()) && table.datasetUri().equals(actual.datasetUri())
                && actual.generation() == 1 && actual.version() == table.version()
                && java.util.Arrays.equals(table.schemaFence(), actual.schemaSha256())
                && !actual.exactRevisionScopeSha256().isEmpty();
    }

    static boolean samePublication(AcceptedSourceSnapshot actual, AcceptedSourceSnapshot base) {
        return actual.deployment().equals(base.deployment()) && actual.tenant().equals(base.tenant())
                && actual.tableId().equals(base.tableId()) && actual.generation() == base.generation()
                && actual.datasetUri().equals(base.datasetUri()) && actual.manifestSize() == base.manifestSize()
                && actual.namingScheme().equals(base.namingScheme())
                && actual.acceptedOriginRevision() == base.acceptedOriginRevision()
                && actual.exactRevisionScopeSha256().equals(base.exactRevisionScopeSha256())
                && SourceRetentionIdentity.from(actual).equals(SourceRetentionIdentity.from(base));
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
