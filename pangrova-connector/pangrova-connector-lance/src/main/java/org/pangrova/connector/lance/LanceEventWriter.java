package org.pangrova.connector.lance;

import org.pangrova.common.enums.CdcTargetKind;
import org.pangrova.connector.api.commit.DistributedWriteCommitContext;
import org.pangrova.connector.api.commit.WriteAuthorizationReceipt;
import org.pangrova.connector.api.enums.RealtimeCdcWriteQualification;
import org.pangrova.connector.api.metadata.AcceptedSourceSnapshot;
import org.pangrova.connector.api.metadata.RealtimeCdcEventAllocation;
import org.pangrova.connector.api.metadata.RealtimeCdcEventSchema;
import org.pangrova.connector.api.metadata.RealtimeCdcOutputHandle;
import org.pangrova.connector.api.metadata.RealtimeCdcPublicationControl;
import org.pangrova.connector.api.metadata.RealtimeCdcWriteMetadata;
import org.pangrova.connector.api.metadata.table.ConnectorTableHandle;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.connector.api.session.ConnectorSession;
import org.pangrova.connector.api.write.CommittedWrite;
import org.pangrova.types.mapping.PangrovaTypeConverter;

import java.util.List;
import java.util.Map;
import java.util.UUID;

/** One physical event store with the fixed event schema and an independently qualified Native publisher. */
final class LanceEventWriter extends LanceWriteSelection implements RealtimeCdcWriteMetadata {
    private final AcceptedSourceSnapshot base;
    private final String store;
    private final Runnable revalidate;
    private final RealtimeCdcPublicationControl control;
    private LanceRealtimeCdcOutputHandle allocated;
    private WriteAuthorizationReceipt original;

    LanceEventWriter(SchemaTableName name, AcceptedSourceSnapshot base, long rows, String store, ConnectorSession session,
            RealtimeCdcPublicationControl control, Runnable revalidate) {
        super(new LanceTableHandle(base.deployment().catalog(), base.tenant(), name, base.tableId(), base.datasetUri(),
                RealtimeCdcEventSchema.columns().stream().map(column -> new LanceColumn(column.name(), column.type(),
                        PangrovaTypeConverter.toType(column.type()).getTypeSignature())).toList(),
                Map.of(CdcTargetKind.PROPERTY, CdcTargetKind.EVENT_TABLE.name()), base.schemaSha256(),
                base.version(), Math.addExact(base.version(), 1), rows), session);
        if (!LanceRealtimeTableDeclaration.identifies(table, base) || store.isBlank()
                || !LanceRealtimeTableDeclaration.initialized(table)
                && !LanceRealtimeTableDeclaration.mergedCandidate(table)) {
            throw new SecurityException("Invalid event publication base");
        }
        this.base = base;
        this.store = store;
        this.control = control;
        this.revalidate = revalidate;
    }

    @Override
    public RealtimeCdcWriteQualification realtimeCdcWriteQualification(ConnectorSession session,
            ConnectorTableHandle selected) {
        check(session, selected);
        revalidate.run();
        return control.realtimeEventsQualified() ? RealtimeCdcWriteQualification.READY
                : RealtimeCdcWriteQualification.RUNTIME_UNAVAILABLE;
    }

    @Override
    public synchronized RealtimeCdcOutputHandle beginRealtimeCdcEvents(ConnectorSession session,
            ConnectorTableHandle selected, WriteAuthorizationReceipt receipt) {
        if (allocated != null || realtimeCdcWriteQualification(session, selected) != RealtimeCdcWriteQualification.READY
                || !store.equals(control.observeRealtimeEventStore(session, base, receipt))) {
            throw new SecurityException("Unavailable or replaced original event store");
        }
        original = receipt;
        allocated = new LanceRealtimeCdcOutputHandle(table,
                new RealtimeCdcEventAllocation(base, store, UUID.randomUUID()), RealtimeCdcOutputHandle.MODE);
        return allocated;
    }

    @Override
    public CommittedWrite finishRealtimeCdcEvents(ConnectorSession session, RealtimeCdcOutputHandle output,
            List<byte[]> fragments, DistributedWriteCommitContext context) {
        check(session, table);
        synchronized (this) {
            if (output == null || allocated != output || !original.equals(context.authorizationReceipt())
                    || !base.tenant().equals(context.tenantId()) || context.baseSnapshotId() != base.version()
                    || context.copyFile() != null || context.cdcSource() == null
                    || context.cdcSource().physicalSource().isEmpty() || !control.realtimeEventsQualified()) {
                throw new SecurityException("Original event allocation or authorization changed");
            }
        }
        revalidate.run();
        return control.publishRealtimeEvents(session, output.eventAllocation(), fragments, context);
    }
}
