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
import java.util.List;

/** Original table metadata uses its selected local table scope. Native membership
 * is read with the independently enrolled read-only proof namespace, never those credentials. */
final class WorkerMaterializationReadVerifier implements MaterializationReadVerifier,
        org.pangrova.worker.task.admission.ShuffleNativeReadVerifier {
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

    @Override
    public void verifyShufflePartition(TaskRequest task, ByteString canonical, Runnable current) throws IOException {
        var source = org.pangrova.metastore.client.MaterializationNativeInputEvidence.decode(canonical);
        var split = task.getSplits(0);
        var name = split.getSourceId().split("[.]", -1);
        if (name.length != 3 || !split.getCatalog().getCatalogName().equals(name[0])
                || !split.getIcebergExactTableRoot().equals(source.root())
                || split.getFileDetail().getIceberg().getSnapshotId() != source.snapshot()
                || !org.pangrova.protocol.catalog.RemoteShuffleAdmission.remote(task)) throw denied();
        var verified = verifyNativeMember(task, source.uuid(), source.root(), source.snapshot(),
                new SchemaTableName(name[1], name[2]), source.metadata(), source.membership(), current, false, true);
        if (!verified.fields().equals(source.fields())) throw denied();
    }

    @Override public void verifyNativeInput(TaskRequest task,ByteString approval,ByteString canonical,
            Runnable current)throws IOException {
        if(approval.startsWith(org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.MARKER)){
            verifyIntervalInput(task,approval,canonical,current);return;
        }
        if(approval.startsWith(org.pangrova.protocol.catalog.MaterializationTaskContract.DEPENDENCY_MARKER)){
            verifyDependencyInput(task,approval,canonical,current);return;
        }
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
                ||fields.stream().distinct().count()!=fields.size())throw denied();
        // The exact original plan and complete roster were signed jointly;
        // re-prove its executable output/typed predicates against actual SDK
        // columns rather than accepting a caller-supplied schema label.
        var shape=org.pangrova.protocol.catalog.MaterializationFullPlan.inspect(task);
        var declaration=verified.declaration().declaration().requireExactDeclaration();
        shape.require(declaration,shape.result());
        if(shape.result().grouped().isPresent()){
            if(!shape.result().projection().equals(fields))throw denied();
        }else if(!declaration.columns().containsAll(fields))throw denied();
    }

    /** Re-open BEFORE, TARGET and BASE_PHYSICAL from each original version; the
     * Worker repeats the official SDK ancestry/delta calculation independently. */
    private void verifyIntervalInput(TaskRequest task,ByteString approval,ByteString canonical,Runnable current)throws IOException{
        var signed=org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.selected(task,approval);
        var roles=org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.roles(task);
        var evidence=org.pangrova.metastore.client.MaterializationIntervalNativeEvidence.decode(canonical,signed);
        var workflow=MetaCallDeadline.start(Instant.ofEpochMilli(task.getDeadlineEpochMs()),Duration.ofSeconds(5));
        Runnable guard=()->{workflow.requireLive();current.run();};guard.run();
        var deployment=roles.base().get(0).getCatalog();
        try(var lease=catalogs.leaseControl(deployment,task.getSecurity(),java.util.Optional.empty())){
            if(!lease.storageBinding().hasS3()||lease.storageBinding().hasOss())throw denied();
            var baseRoute=WorkerStorageRevisionScope.materializationReaderMetadata(roles.base().get(0),lease.storageBinding(),evidence.base().metadata());
            var targetRoute=WorkerStorageRevisionScope.materializationReaderMetadata(roles.target().get(0),lease.storageBinding(),evidence.target().metadata());
            var beforeRoute=WorkerStorageRevisionScope.materializationReaderMetadata(roles.target().get(0),lease.storageBinding(),evidence.before().metadata());
            try(var base=new IntervalEndpoint(evidence.base(),baseRoute,workflow,guard);
                var target=new IntervalEndpoint(evidence.target(),targetRoute,workflow,guard);
                var before=new IntervalEndpoint(evidence.before(),beforeRoute,workflow,guard)){
                var providers=ServiceLoader.load(ManagedIcebergDeclaration.class).stream().limit(2).toList();
                if(providers.size()!=1)throw denied();var sdk=providers.get(0).get();
                // Keyed/CDC is admitted only when the connector re-proves the
                // exact signed membership at both original endpoints. A missing
                // or foreign grouped owner fails closed before any output.
                if(signed.grouped()!=null){
                    org.pangrova.connector.api.materialization.AffectedKeyMembership proven;
                    try{
                        proven=sdk.planMaterializationGroupedMembership(evidence.target().uuid(),evidence.target().root(),
                                new org.pangrova.connector.api.materialization.SourceRef("iceberg",evidence.target().catalog(),
                                        evidence.target().schema(),evidence.target().table()),
                                before.endpoint(),target.endpoint(),signed.mode(),
                                signed.grouped().fields().stream().map(
                                        org.pangrova.protocol.catalog.MaterializationGroupedMembership.Field::name).toList());
                    }catch(UnsupportedOperationException unsupported){throw denied();}
                    var expected=org.pangrova.protocol.catalog.MaterializationGroupedMembership.create(signed.mode(),
                            signed.baseGeneration(),signed.beforeSnapshot(),evidence.target().snapshot(),
                            task.getSecurity().getTenantId(),signed.catalog(),evidence.target().schema(),
                            evidence.target().table(),evidence.target().uuid(),proven);
                    requireKeyedIntervalContract(signed,roles,evidence,expected);
                    var baseFiles=base.selected(roles.base());var targetFiles=target.selected(roles.target());
                    if(baseFiles.isEmpty()||targetFiles.isEmpty()
                            ||java.util.Set.copyOf(baseFiles).size()!=baseFiles.size()
                            ||java.util.Set.copyOf(targetFiles).size()!=targetFiles.size())throw denied();
                    var baseFields=sdk.verifyNativeReadRoster(evidence.base().uuid(),evidence.base().root(),
                            evidence.base().snapshot(),base.endpoint().primary(),base.endpoint().original(),baseFiles);
                    var targetFields=sdk.verifyNativeReadRoster(evidence.target().uuid(),evidence.target().root(),
                            evidence.target().snapshot(),target.endpoint().primary(),target.endpoint().original(),targetFiles);
                    var baseDeclaration=sdk.bind(new SchemaTableName(evidence.base().schema(),evidence.base().table()),
                            evidence.base().uuid(),evidence.base().root(),evidence.base().snapshot(),baseFields,
                            base.endpoint().primary());
                    var targetDeclaration=sdk.bind(new SchemaTableName(evidence.target().schema(),evidence.target().table()),
                            evidence.target().uuid(),evidence.target().root(),evidence.target().snapshot(),targetFields,
                            target.endpoint().primary());
                    var output=task.getExecutionOptions().getWrite().getOutputBinding().getConnector()
                            .getOutputHandle().getWriteColumnNamesList();
                    var baseExact=baseDeclaration.declaration().requireExactDeclaration();
                    var targetExact=targetDeclaration.declaration().requireExactDeclaration();
                    if(!baseExact.columns().equals(output))throw denied();
                    org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.requireKeyedDeclarations(
                            roles,baseExact,targetExact);
                    guard.run();
                    return;
                }
                var actual=sdk.planMaterializationInterval(evidence.target().uuid(),evidence.target().root(),
                        new org.pangrova.connector.api.materialization.SourceRef("iceberg",evidence.target().catalog(),evidence.target().schema(),evidence.target().table()),
                        before.endpoint(),target.endpoint(),signed.mode());
                if(!actual.fingerprint().equals(java.util.HexFormat.of().formatHex(signed.interval().toByteArray()))
                        ||actual.mode()!=signed.mode())throw denied();
                var expected=switch(actual.mode()){
                    case APPEND_ONLY->{if(!actual.removed().isEmpty()||roles.partitionFilter().isPresent())throw denied();yield actual.added();}
                    case PARTITION_REPLACE->{if(actual.changedPartitions().isEmpty()||roles.partitionFilter().isEmpty())throw denied();yield actual.replacementFiles();}
                    default->throw denied();
                };
                var baseFiles=base.selected(roles.base());var targetFiles=target.selected(roles.target());
                if(java.util.Set.copyOf(targetFiles).size()!=targetFiles.size()||!java.util.Set.copyOf(targetFiles).equals(java.util.Set.copyOf(expected)))throw denied();
                requirePartitionEvidence(roles.base(),baseFiles,sdk.nativeMaterializationPartitions(evidence.base().uuid(),
                        evidence.base().root(),evidence.base().snapshot(),base.endpoint().primary(),base.endpoint().original()));
                requirePartitionEvidence(roles.target(),targetFiles,sdk.nativeMaterializationPartitions(evidence.target().uuid(),
                        evidence.target().root(),evidence.target().snapshot(),target.endpoint().primary(),target.endpoint().original()));
                var baseFields=sdk.verifyNativeReadRoster(evidence.base().uuid(),evidence.base().root(),evidence.base().snapshot(),
                        base.endpoint().primary(),base.endpoint().original(),baseFiles);
                var targetFields=sdk.exactSnapshotFields(evidence.target().uuid(),evidence.target().root(),evidence.target().snapshot(),
                        target.endpoint().primary());
                var baseDeclaration=sdk.bind(new SchemaTableName(evidence.base().schema(),evidence.base().table()),evidence.base().uuid(),
                        evidence.base().root(),evidence.base().snapshot(),baseFields,base.endpoint().primary());
                var targetDeclaration=sdk.bind(new SchemaTableName(evidence.target().schema(),evidence.target().table()),evidence.target().uuid(),
                        evidence.target().root(),evidence.target().snapshot(),targetFields,target.endpoint().primary());
                var output=task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getOutputHandle().getWriteColumnNamesList();
                if(!baseDeclaration.declaration().requireExactDeclaration().columns().equals(output)
                        ||!targetDeclaration.declaration().requireExactDeclaration().columns().equals(output))throw denied();
                if(actual.mode()==org.pangrova.connector.api.enums.ChangeSetMode.PARTITION_REPLACE){
                    var partition=org.pangrova.protocol.catalog.MaterializationPartitionComplement.requirePartition(actual.changedPartitions(),output);
                    for(var declaration:List.of(baseDeclaration.declaration().requireExactDeclaration(),targetDeclaration.declaration().requireExactDeclaration())){
                        if(declaration.typedColumns().stream().noneMatch(column->column.name().equals(partition.column())
                                &&column.type()==org.pangrova.types.enums.PangrovaType.BIGINT))throw denied();
                    }
                    var originalFilter=roles.partitionFilter().orElseThrow();
                    org.pangrova.protocol.catalog.MaterializationPartitionComplement.require(originalFilter.plan(),originalFilter.condition(),originalFilter.schema(),partition);
                }
                guard.run();
            }
        }
    }

    private final class IntervalEndpoint implements AutoCloseable {
        private final org.pangrova.metastore.client.MaterializationIntervalNativeEvidence.Endpoint original;
        private final org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider providers;
        private final java.util.concurrent.ScheduledExecutorService cancellation;
        private final ManagedIcebergDeclaration.IntervalEndpoint endpoint;
        IntervalEndpoint(org.pangrova.metastore.client.MaterializationIntervalNativeEvidence.Endpoint original,
                org.pangrova.filesystem.api.object.ObjectLocation route,MetaCallDeadline workflow,Runnable current)throws IOException{
            this.original=original;
            this.cancellation=ManagedExecutorFactory.newSingleThreadScheduledExecutor("materialization-interval-original");
            org.pangrova.filesystem.api.object.ObjectStoreAccessorProvider opened=null;
            try{
                opened=ObjectStoreProviders.openExplicit(route.profile());var accessor=opened.accessor(route.profile());
                var primary=original.metadata();var metadataRef=primary.revision();var scheme=metadataRef.provider().name().toLowerCase(java.util.Locale.ROOT);
                var members=new ManagedIcebergDeclaration.NativeReadMembers(){
                    @Override public long memberCount(){return original.membership().originalMemberCount();}
                    @Override public MetadataReceipt member(String uri)throws IOException{
                        var selected=archive.find(original.membership(),uri,current,workflow).orElseThrow(WorkerMaterializationReadVerifier::denied);
                        String actual=StorageObjectScope.object(scheme,original.root(),selected.uri());
                        if(!actual.equals(uri)||!selected.namespaceId().equals(metadataRef.scopeSha256()))throw denied();
                        String key=StorageObjectScope.canonical(scheme,actual).getRawPath().substring(1);
                        return new MetadataReceipt(actual,new ExactObjectRevision(metadataRef.provider(),selected.namespaceId(),key,selected.version(),selected.bytes()),selected.sha256());
                    }
                    @Override public MetadataObject metadata(MetadataReceipt receipt,long remaining)throws IOException{
                        current.run();if(receipt.revision().sizeBytes()>remaining||!receipt.equals(member(receipt.uri())))throw denied();
                        StorageObjectScope.object(scheme,original.root()+"/metadata",receipt.uri());
                        route.requireRevisionPath(receipt.revision().provider(),receipt.revision());
                        byte[] bytes=ExactObjectRangeTransfer.readVerifiedReservedWhole(accessor,route,receipt.revision(),receipt.sha256(),
                                receipt.revision().sizeBytes(),size->{if(size!=receipt.revision().sizeBytes())throw denied();},
                                ()->Duration.ofNanos(workflow.remainingNanos()),cancellation,current);
                        current.run();return new MetadataObject(receipt,bytes);
                    }
                    @Override public byte[] data(MetadataReceipt receipt,long maxBytes)throws IOException{
                        current.run();if(maxBytes<=0||receipt==null||receipt.revision().sizeBytes()<=0
                                ||receipt.revision().sizeBytes()>maxBytes||receipt.revision().sizeBytes()>128L*1024*1024
                                ||!receipt.equals(member(receipt.uri())))throw denied();
                        StorageObjectScope.object(scheme,original.root(),receipt.uri());
                        route.requireRevisionPath(receipt.revision().provider(),receipt.revision());
                        byte[] bytes=ExactObjectRangeTransfer.readVerifiedReservedWhole(accessor,route,receipt.revision(),receipt.sha256(),
                                receipt.revision().sizeBytes(),size->{if(size!=receipt.revision().sizeBytes())throw denied();},
                                ()->Duration.ofNanos(workflow.remainingNanos()),cancellation,current);
                        current.run();return bytes;
                    }
                };
                this.endpoint=new ManagedIcebergDeclaration.IntervalEndpoint(original.snapshot(),
                        members.metadata(primary,ExternalTableMetadataFormat.MAX_OBSERVATION_BYTES),members);
                this.providers=opened;
            }catch(IOException|RuntimeException|Error failed){
                cancellation.shutdownNow();if(opened!=null)try{opened.close();}catch(Exception close){failed.addSuppressed(close);}throw failed;
            }
        }
        ManagedIcebergDeclaration.IntervalEndpoint endpoint(){return endpoint;}
        java.util.List<MetadataReceipt> selected(java.util.List<org.pangrova.protocol.v2.DataSplit> splits)throws IOException{
            var output=new java.util.ArrayList<MetadataReceipt>();
            for(var split:splits){
                var receipt=endpoint.original().member(split.getOpaqueLocation());
                if(!receipt.revision().equals(ExactSourceReadContract.require(split))||!original.root().equals(split.getIcebergExactTableRoot())
                        ||original.snapshot()!=split.getFileDetail().getIceberg().getSnapshotId())throw denied();
                output.add(receipt);
            }
            return java.util.List.copyOf(output);
        }
        @Override public void close(){try{providers.close();}finally{cancellation.shutdownNow();}}
    }

    /** The actual private task consumes its own confirmed upstream pin. An
     * ordinary MNI1 source body or a foreground MRD receipt is not equivalent. */
    private void verifyDependencyInput(TaskRequest task,ByteString approval,ByteString canonical,Runnable current)throws IOException{
        var signed=org.pangrova.protocol.catalog.MaterializationTaskContract.nativeInput(task,approval);
        var dependency=org.pangrova.protocol.catalog.MaterializationTaskContract.dependencyInput(task,approval);
        var source = org.pangrova.metastore.client.MaterializationDependencyEvidence.decode(canonical);
        if (source.pin() != dependency.pinRevision() || source.publication() != dependency.publicationRevision()
                || !source.fieldsSha256().equals(dependency.fieldsSha256())
                || !source.membershipSha256().equals(signed.membershipSha256())) throw denied();
        var intentSha = Sha256Digests.sha256();
        intentSha.update("PANGROVA-META-MATERIALIZATION-READER-V17\0".getBytes(java.nio.charset.StandardCharsets.US_ASCII));
        intentSha.update(source.reader().asReadOnlyByteBuffer());
        if (!ByteString.copyFrom(intentSha.digest()).equals(dependency.readerIntentSha256())) throw denied();
        var generation = MaterializationReaderClient.decodeWorkerPin(source.row().toByteArray(), source.reader(),
                source.publication(), Instant.now());
        var root = source.root();
        var deployment = task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog();
        String name = task.getSplitsCount() == 0
                ? org.pangrova.protocol.catalog.MaterializationEmptyTaskContract.source(task)
                : task.getSplits(0).getSourceId();
        if (!signed.uuid().equals(generation.tableUuid()) || signed.headRevision() != generation.nativeHeadRevision()
                || !signed.headSha256().equals(ByteString.copyFrom(java.util.HexFormat.of().parseHex(generation.nativeHeadSha256())))
                || generation.nativeSnapshot() != org.pangrova.protocol.catalog.MaterializationTaskContract.dependencySnapshot(task, approval)
                || !generation.catalogIncarnation().equals(deployment.getCatalogIncarnationId())
                || generation.catalogRevision() != deployment.getCatalogRevision()
                || !name.equals(String.join(".", deployment.getCatalogName(), "__pangrova_materializations",
                        generation.physicalTable()))) throw denied();
        var metadataRef = generation.metadata().revision();
        var scheme = metadataRef.provider().name().toLowerCase(java.util.Locale.ROOT);
        var table = StorageObjectScope.canonical(scheme, root);
        String uri = scheme + "://" + table.getRawAuthority() + "/" + metadataRef.objectKey();
        StorageObjectScope.object(scheme, root + "/metadata", uri);
        if (!metadataRef.matchesLocation(uri, metadataRef.sizeBytes())
                || !Sha256Digests.sha256Hex(uri).equals(generation.metadataLocationSha256())) throw denied();
        var evidence = IcebergNativeMembershipEvidence.fromAuthorizedSnapshot(source.membership(),
                source.membershipSha256(), SOURCE, root, metadataRef, generation.nativeSnapshot());
        var primary = new MetadataReceipt(uri, metadataRef, generation.metadata().contentSha256());
        current.run();
        var verified = verifyNativeMember(task, generation.tableUuid(), root, generation.nativeSnapshot(),
                new SchemaTableName("__pangrova_materializations", generation.physicalTable()), primary, evidence, current, true);
        var output = task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getOutputHandle().getWriteColumnNamesList();
        String fields = java.util.HexFormat.of().formatHex(source.fieldsSha256().toByteArray());
        if (!MaterializationReaderTaskContract.rosterDigest(verified.fields()).equals(fields) || output.isEmpty()
                || output.stream().distinct().count() != output.size()
                || !verified.declaration().declaration().requireExactDeclaration().columns().containsAll(output)) throw denied();
        current.run();
    }

    private record VerifiedNative(org.pangrova.connector.api.metadata.table.ConnectorReadSelection declaration,
            java.util.Map<Integer,String> fields){}

    private VerifiedNative verifyNativeMember(TaskRequest task,java.util.UUID uuid,String root,long snapshot,
            SchemaTableName name,MetadataReceipt primaryReceipt,IcebergNativeMembershipEvidence evidence,
            Runnable current,boolean completeRoster)throws IOException{
        return verifyNativeMember(task, uuid, root, snapshot, name, primaryReceipt, evidence, current, completeRoster, false);
    }

    private VerifiedNative verifyNativeMember(TaskRequest task, java.util.UUID uuid, String root, long snapshot,
            SchemaTableName name, MetadataReceipt primaryReceipt, IcebergNativeMembershipEvidence evidence,
            Runnable current, boolean completeRoster, boolean shufflePartition) throws IOException {
        boolean empty = completeRoster && task.getSplitsCount() == 0;
        var deployment = empty ? task.getExecutionOptions().getWrite().getOutputBinding().getConnector().getCatalog()
                : task.getSplits(0).getCatalog();
        var metadataRef=primaryReceipt.revision();
        var scheme=metadataRef.provider().name().toLowerCase(java.util.Locale.ROOT);
        var workflow = MetaCallDeadline.start(Instant.ofEpochMilli(task.getDeadlineEpochMs()), Duration.ofSeconds(5));
        Runnable guard = () -> { workflow.requireLive(); current.run(); };
        guard.run();
        try (var lease = catalogs.leaseControl(deployment, task.getSecurity(), java.util.Optional.empty())) {
            var route = empty
                    ? WorkerStorageRevisionScope.materializationEmptyMetadata(root, lease.storageBinding(), primaryReceipt)
                    : WorkerStorageRevisionScope.materializationReaderMetadata(task.getSplits(0), lease.storageBinding(), primaryReceipt);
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
                var actual=completeRoster || shufflePartition ? task.getSplitsList() : java.util.List.of(task.getSplits(0));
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
                if (completeRoster || shufflePartition) {
                    var partitions = sdk.nativeMaterializationPartitions(uuid, root, snapshot, primary, members);
                    requirePartitionEvidence(actual, selectedData, partitions);
                    if (shufflePartition) {
                        // All local files must belong to the SDK roster. Only this partition's files enter JNI.
                        selectedData = new java.util.ArrayList<>(partitions.keySet());
                    }
                }
                var fields=completeRoster || shufflePartition ? sdk.verifyNativeReadRoster(uuid,root,snapshot,primary,members,selectedData)
                        :sdk.verifyNativeReadMember(uuid,root,snapshot,primary,members,selectedData.get(0));
                var declaration=sdk.bind(name,uuid,root,snapshot,fields,primary);
                guard.run();
                return new VerifiedNative(declaration,fields);
            } finally {
                cancellation.shutdownNow();
            }
        }
    }

    private static void requirePartitionEvidence(java.util.List<org.pangrova.protocol.v2.DataSplit> splits,java.util.List<MetadataReceipt> receipts,
            java.util.Map<MetadataReceipt,java.util.Map<String,String>> actual){
        if(splits.size()!=receipts.size())throw denied();
        for(int i=0;i<splits.size();i++){
            var expected=actual.get(receipts.get(i));var values=new java.util.HashMap<String,String>();
            for(var value:splits.get(i).getPartitionValuesList()){
                if(!value.getValue().hasStringValue()||values.put(value.getColumnName(),value.getValue().getStringValue())!=null)throw denied();
            }
            if(expected==null||!expected.equals(values))throw denied();
        }
    }

    /** Roles, exact dual predicates and the keyed SDK commitment over the
     * original endpoints are re-proved before any roster or data is accepted. */
    static void requireKeyedIntervalContract(
            org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.Selected signed,
            org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.Roles roles,
            org.pangrova.metastore.client.MaterializationIntervalNativeEvidence evidence,
            org.pangrova.protocol.catalog.MaterializationGroupedMembership expected) {
        if (signed.grouped() == null || expected == null || !expected.equals(signed.grouped())
                || roles.partitionFilter().isPresent() || roles.keyedFilter().isEmpty()) throw denied();
        org.pangrova.protocol.catalog.MaterializationIntervalTaskContract.requireKeyedPlan(
                roles, signed.mode(), expected);
        var fingerprint=org.pangrova.protocol.catalog.MaterializationIntervalFingerprint.keyed(
                signed.mode(),evidence.target().uuid(),evidence.target().root(),
                evidence.before().snapshot(),evidence.target().snapshot(),
                hex(evidence.before().head()),hex(evidence.before().membershipSha256()),
                hex(evidence.target().head()),hex(evidence.target().membershipSha256()),
                expected.sha256Hex());
        if(!fingerprint.equals(java.util.HexFormat.of().formatHex(signed.interval().toByteArray()))
                ||fingerprint.equals(expected.sha256Hex()))throw denied();
    }

    private static String hex(com.google.protobuf.ByteString value) {
        return java.util.HexFormat.of().formatHex(value.toByteArray());
    }

    private static SecurityException denied() {
        return new SecurityException("Private materialization task differs from its original Native provider evidence");
    }
}
