package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.MaterializationEmptyEvidence;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.MaterializationEmptyTaskContract;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.task.admission.MaterializationEmptyVerifier;
import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.*;

import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;

/** The assigned Worker independently reads and verifies the actual original no-snapshot SDK metadata. */
record WorkerMaterializationEmptyVerifier(WorkerCatalogRuntime catalogs) implements MaterializationEmptyVerifier {
    @Override public void verify(TaskRequest task,ByteString approval,ByteString raw,Runnable current) throws IOException {
        var selected=MaterializationEmptyTaskContract.selected(task,approval);
        var original=MaterializationEmptyEvidence.decode(raw);
        if (!original.uuid().equals(selected.sourceUuid()) || !original.head().equals(selected.emptyHead())
                || !original.proof().equals(selected.emptyProof()) || !original.metadata().sha256().equals(
                        HexFormat.of().formatHex(selected.sourceMetadataSha256().toByteArray()))
                || task.getResourceGrant().getObjectStoreReadBytes()<=original.metadata().revision().sizeBytes()) throw denied();
        var deployment=task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
        var workflow=MetaCallDeadline.start(Instant.ofEpochMilli(task.getDeadlineEpochMs()),Duration.ofSeconds(5));
        Runnable guard=()->{workflow.requireLive();current.run();};
        guard.run();
        try(var lease=catalogs.leaseControl(deployment,task.getSecurity(),Optional.empty())){
            var receipt=original.metadata();
            var route=WorkerStorageRevisionScope.materializationEmptyMetadata(original.root(),lease.storageBinding(),receipt);
            var cancellation=ManagedExecutorFactory.newSingleThreadScheduledExecutor("materialization-empty-original");
            try(var providers=ObjectStoreProviders.openExplicit(route.profile())){
                var accessor=providers.accessor(route.profile());
                byte[] bytes=ExactObjectRangeTransfer.readVerifiedReservedWhole(accessor,route,receipt.revision(),
                        receipt.sha256(),receipt.revision().sizeBytes(),length->{
                            if(length!=receipt.revision().sizeBytes())throw denied();
                        },()->Duration.ofNanos(workflow.remainingNanos()),cancellation,guard);
                var codecs=ServiceLoader.load(ManagedIcebergDeclaration.class).stream().limit(2).toList();
                if(codecs.size()!=1)throw denied();
                var sdk = codecs.get(0).get();
                var metadata = new MetadataObject(receipt, bytes);
                String[] source = selected.source().split("[.]", -1);
                if (source.length != 3) throw denied();
                var declaration = sdk.bindEmptyDeclaration(
                        new org.pangrova.connector.api.metadata.table.SchemaTableName(source[1], source[2]),
                        original.uuid(), original.root(), original.fields(), metadata);
                if (declaration.snapshotId().isPresent() || declaration.statistics().sourceWorkUnits() != 0
                        || declaration.statistics().rowCount() != 0 || declaration.statistics().dataSize() != 0) throw denied();
                var shape = org.pangrova.protocol.catalog.MaterializationFullPlan.inspect(task);
                shape.require(declaration.declaration().requireExactDeclaration(), shape.result());
            }finally{cancellation.shutdownNow();}
        }
        guard.run();
    }
    private static SecurityException denied(){return new SecurityException("Original empty Iceberg provider metadata is not the admitted declaration");}
}
