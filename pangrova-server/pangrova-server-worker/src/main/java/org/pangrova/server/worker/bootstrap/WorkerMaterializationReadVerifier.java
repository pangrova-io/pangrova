package org.pangrova.server.worker.bootstrap;

import com.google.protobuf.ByteString;
import org.pangrova.common.concurrency.ManagedExecutorFactory;
import org.pangrova.common.crypto.Sha256Digests;
import org.pangrova.common.file.ExactObjectRevision;
import org.pangrova.common.file.StorageObjectScope;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataObject;
import org.pangrova.connector.api.metadata.ExternalTableMetadataFormat.MetadataReceipt;
import org.pangrova.connector.api.metadata.ManagedIcebergDeclaration;
import org.pangrova.connector.api.metadata.table.SchemaTableName;
import org.pangrova.filesystem.api.object.ExactObjectRangeTransfer;
import org.pangrova.filesystem.api.object.ObjectStoreProviders;
import org.pangrova.metastore.client.IcebergNativeMembershipEvidence;
import org.pangrova.metastore.client.MaterializationReaderClient;
import org.pangrova.metastore.client.MetaCallDeadline;
import org.pangrova.protocol.catalog.MaterializationReaderTaskContract;
import org.pangrova.protocol.source.ExactSourceReadContract;
import org.pangrova.protocol.v2.TaskRequest;
import org.pangrova.server.bootstrap.IcebergMembershipArchiveReader;
import org.pangrova.worker.catalog.WorkerCatalogRuntime;
import org.pangrova.worker.catalog.WorkerStorageRevisionScope;
import org.pangrova.worker.task.admission.MaterializationReadVerifier;
import org.pangrova.worker.task.admission.TaskAdmissionProof;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.ServiceLoader;

/** Original table metadata uses its selected local table scope. Native membership
 * is read with the independently enrolled read-only proof namespace, never those credentials. */
final class WorkerMaterializationReadVerifier implements MaterializationReadVerifier {
    private static final ByteString SOURCE = ByteString.copyFromUtf8("system/security-source-publication/v1");
    private final WorkerCatalogRuntime catalogs;
    private final IcebergMembershipArchiveReader archive;

    WorkerMaterializationReadVerifier(WorkerCatalogRuntime catalogs, IcebergMembershipArchiveReader archive) {
        this.catalogs = java.util.Objects.requireNonNull(catalogs);
        this.archive = java.util.Objects.requireNonNull(archive);
    }

    @Override public void verify(TaskRequest task, ByteString approval,
            TaskAdmissionProof.MaterializationReaderEvidence proof, Runnable current) throws IOException {
        var original = MaterializationReaderTaskContract.selected(task, approval);
        var generation = MaterializationReaderClient.decodeWorkerPin(proof.canonicalGeneration().toByteArray(),
                original.intent(), original.publicationRevision(), Instant.now());
        var split = task.getSplits(0);
        var deployment = split.getCatalog();
        var root = split.getIcebergExactTableRoot();
        if (!split.getSourceId().equals(deployment.getCatalogName() + ".__pangrova_materializations."
                        + generation.physicalTable())
                || !deployment.getCatalogIncarnationId().equals(generation.catalogIncarnation())
                || deployment.getCatalogRevision() != generation.catalogRevision()
                || split.getFileDetail().getIceberg().getSnapshotId() != generation.nativeSnapshot()
                || !generation.nativeHeadSha256().equals(original.nativeHeadSha256())
                || !generation.metadata().contentSha256().equals(original.metadataSha256())) throw denied();
        var metadataRef = generation.metadata().revision();
        var scheme = metadataRef.provider().name().toLowerCase(java.util.Locale.ROOT);
        var table = StorageObjectScope.canonical(scheme, root);
        var metadataUri = scheme + "://" + table.getRawAuthority() + "/" + metadataRef.objectKey();
        StorageObjectScope.object(scheme, root + "/metadata", metadataUri);
        if (!metadataRef.matchesLocation(metadataUri, metadataRef.sizeBytes())
                || !Sha256Digests.sha256Hex(metadataUri).equals(generation.metadataLocationSha256())) throw denied();
        var primaryReceipt = new MetadataReceipt(metadataUri, metadataRef, generation.metadata().contentSha256());
        var evidence = IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(proof.canonicalMembership(),
                ByteString.copyFrom(java.util.HexFormat.of().parseHex(original.membershipSha256())),
                SOURCE, root, metadataRef, generation.nativeSnapshot());
        var verified=verifyNativeMember(task,generation.tableUuid(),root,generation.nativeSnapshot(),
                new SchemaTableName("__pangrova_materializations",generation.physicalTable()),primaryReceipt,evidence,current,false);
        if(!MaterializationReaderTaskContract.rosterDigest(verified.fields()).equals(original.rosterSha256()))throw denied();
        MaterializationReaderTaskContract.requireOutputFields(task,
                verified.declaration().declaration().requireExactDeclaration().columns());
    }

    @Override public void verifyNativeInput(TaskRequest task,ByteString approval,ByteString canonical,
            Runnable current)throws IOException {
        var signed=org.pangrova.protocol.catalog.MaterializationTaskContract.nativeInput(task,approval);
        var source=org.pangrova.metastore.client.MaterializationNativeInputEvidence.decode(canonical);
        var split=task.getSplits(0);
        if(!source.uuid().equals(signed.uuid())||!source.head().equals(signed.headSha256())
                ||!source.membershipSha256().equals(signed.membershipSha256())
                ||source.snapshot()!=split.getFileDetail().getIceberg().getSnapshotId()
                ||!source.root().equals(split.getIcebergExactTableRoot())
                ||signed.headRevision()<=0)throw denied();
        var name=split.getSourceId().split("[.]",-1);
        if(name.length!=3)throw denied();
        var verified=verifyNativeMember(task,source.uuid(),source.root(),source.snapshot(),
                new SchemaTableName(name[1],name[2]),source.metadata(),source.membership(),current,true);
        var fields=task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getOutputHandle()
                .getWriteColumnNamesList();
        if(!verified.fields().equals(source.fields()) || fields.isEmpty()
                ||fields.stream().distinct().count()!=fields.size()
                ||!verified.declaration().declaration().requireExactDeclaration().columns().containsAll(fields))throw denied();
    }

    private record VerifiedNative(org.pangrova.connector.api.metadata.table.ConnectorReadSelection declaration,
            java.util.Map<Integer,String> fields){}

    private VerifiedNative verifyNativeMember(TaskRequest task,java.util.UUID uuid,String root,long snapshot,
            SchemaTableName name,MetadataReceipt primaryReceipt,IcebergNativeMembershipEvidence evidence,
            Runnable current,boolean completeRoster)throws IOException{
        var split=task.getSplits(0);
        var deployment=split.getCatalog();
        var metadataRef=primaryReceipt.revision();
        var scheme=metadataRef.provider().name().toLowerCase(java.util.Locale.ROOT);
        var workflow = MetaCallDeadline.start(Instant.ofEpochMilli(task.getDeadlineEpochMs()), Duration.ofSeconds(5));
        Runnable guard = () -> { workflow.requireLive(); current.run(); };
        guard.run();
        try (var lease = catalogs.leaseControl(deployment, task.getSecurity(), java.util.Optional.empty())) {
            var route = WorkerStorageRevisionScope.materializationReaderMetadata(split, lease.storageBinding(), primaryReceipt);
            var cancellation = ManagedExecutorFactory.newSingleThreadScheduledExecutor("materialization-original-read");
            try (var providers = ObjectStoreProviders.openExplicit(route.profile())) {
                var accessor = providers.accessor(route.profile());
                ManagedIcebergDeclaration.NativeReadMembers members = new ManagedIcebergDeclaration.NativeReadMembers() {
                    @Override public long memberCount() { return evidence.originalMemberCount(); }

                    @Override public MetadataReceipt member(String uri) throws IOException {
                        var selected = archive.find(evidence, uri, guard, workflow).orElseThrow(WorkerMaterializationReadVerifier::denied);
                        String actual = StorageObjectScope.object(scheme, root, selected.uri());
                        if (!actual.equals(uri) || !selected.namespaceId().equals(metadataRef.scopeSha256())) throw denied();
                        String key = StorageObjectScope.canonical(scheme, actual).getRawPath().substring(1);
                        return new MetadataReceipt(actual, new ExactObjectRevision(metadataRef.provider(),
                                selected.namespaceId(), key, selected.version(), selected.bytes()), selected.sha256());
                    }

                    @Override public MetadataObject metadata(MetadataReceipt receipt, long remaining) throws IOException {
                        guard.run();
                        if (receipt.revision().sizeBytes() > remaining) throw denied();
                        StorageObjectScope.object(scheme, root + "/metadata", receipt.uri());
                        route.requireRevisionPath(receipt.revision().provider(), receipt.revision());
                        byte[] bytes = ExactObjectRangeTransfer.readVerifiedReservedWhole(accessor, route,
                                receipt.revision(), receipt.sha256(), receipt.revision().sizeBytes(),
                                size -> {
                                    if (size != receipt.revision().sizeBytes()) throw denied();
                                }, () -> Duration.ofNanos(workflow.remainingNanos()), cancellation, guard);
                        return new MetadataObject(receipt, bytes);
                    }
                };
                var selectedData=new java.util.ArrayList<MetadataReceipt>();
                var actual=completeRoster?task.getSplitsList():java.util.List.of(split);
                for(var member:actual){
                    var receipt=members.member(member.getOpaqueLocation());
                    if(!receipt.revision().equals(ExactSourceReadContract.require(member))
                            ||!receipt.uri().equals(member.getOpaqueLocation())
                            ||!member.getIcebergExactTableRoot().equals(root)
                            ||member.getFileDetail().getIceberg().getSnapshotId()!=snapshot)throw denied();
                    selectedData.add(receipt);
                }
                var primary = members.metadata(primaryReceipt, ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES);
                var declarations = ServiceLoader.load(ManagedIcebergDeclaration.class).stream().limit(2).toList();
                if (declarations.size() != 1) throw denied();
                var sdk = declarations.get(0).get();
                var fields=completeRoster?sdk.verifyNativeReadRoster(uuid,root,snapshot,primary,members,selectedData)
                        :sdk.verifyNativeReadMember(uuid,root,snapshot,primary,members,selectedData.get(0));
                var declaration=sdk.bind(name,uuid,root,snapshot,fields,primary);
                guard.run();
                return new VerifiedNative(declaration,fields);
            } finally {
                cancellation.shutdownNow();
            }
        }
    }

    private static SecurityException denied() {
        return new SecurityException("Private materialization task differs from its original Native provider evidence");
    }
}
